//! Lark / Feishu Open API client — the platform-specific half of the
//! adapter (the Telegram adapter's `telegram.rs` analogue).
//!
//! Responsibilities:
//! - Mint and proactively refresh a `tenant_access_token` from
//!   `app_id` + `app_secret` (valid 7200s; we refresh well before).
//! - Send / reply messages (cards, text, images, files) via the IM v1 API,
//!   and put a reaction on a message and take it off.
//! - Download message resources (`file_key`) a sender sent.
//! - Upload images/files for native outbound delivery.
//! - Read who the bot is, a group's name and its members' names, who sent a
//!   message, and the permissions the tenant granted the app.
//!
//! Also defines the inbound event structs (`im.message.receive_v1`, and the
//! bot added to or removed from a group).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

/// Refresh the token this long before its stated expiry (default 7200s),
/// leaving a safety margin so an in-flight request never races expiry.
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_mins(30);
/// On a refresh failure, retry this soon rather than waiting a full cycle.
const TOKEN_RETRY_BACKOFF: Duration = Duration::from_secs(30);

/// Lark's answer to a call past its frequency limit, with HTTP 429 (or 400
/// from some older APIs), and `x-ogw-ratelimit-reset`, the seconds to wait
/// (Open Platform, api-call-guide/frequency-control).
const FREQUENCY_LIMIT: i64 = 99_991_400;
/// The send and reply APIs' own: "This operation triggers the frequency
/// limit" (5 messages a second to one user or group; im-v1/message/create).
const MESSAGE_FREQUENCY_LIMIT: i64 = 230_020;
/// Times a message is sent again when Lark says to slow down.
const SLOW_DOWN_TRIES: u32 = 4;
/// The longest wait for one try, whatever Lark asks: the chat waits, and
/// no other.
const SLOW_DOWN_FOR: Duration = Duration::from_secs(30);
/// Times a patient call is made in all when it fails on the way (no
/// answer, or HTTP 5xx), and the wait after the first.
const FAILED_TRIES: u32 = 3;
const FAILED_WAIT: Duration = Duration::from_millis(500);

/// Lark answered a call and refused it: its code and message.
#[derive(Debug)]
pub struct Refused {
    pub code: i64,
    pub msg: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Lark refused it: code={} msg={}", self.code, self.msg)
    }
}

impl std::error::Error for Refused {}

/// Lark refused the app's id or secret for a `tenant_access_token`: its code
/// and message.
#[derive(Debug)]
pub struct TokenRefused {
    pub code: i64,
    pub msg: String,
}

impl std::fmt::Display for TokenRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "tenant_access_token failed: code={} msg={}",
            self.code, self.msg
        )
    }
}

impl std::error::Error for TokenRefused {}

/// Lark said to slow down, and the call was not to wait: how long it asks.
#[derive(Debug)]
pub struct SlowDown(pub Duration);

impl std::fmt::Display for SlowDown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Lark asks to slow down for {} ms", self.0.as_millis())
    }
}

impl std::error::Error for SlowDown {}

/// A message sent: its id, and the chat it went to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sent {
    pub message_id: String,
    pub chat_id: String,
}

/// The largest resource downloaded: the gateway takes no larger file.
pub const MAX_DOWNLOAD_BYTES: usize = 25 * 1024 * 1024;

pub struct LarkClient {
    http: reqwest::Client,
    base_url: String,
    app_id: String,
    app_secret: String,
    /// The live `tenant_access_token`. Read per request; replaced by the
    /// background refresher (and by a one-shot retry on a 401).
    token: RwLock<String>,
}

/// What went wrong when a call failed on the way: no answer, or an HTTP 5xx
/// that is not a success.
fn on_the_way(answer: &Result<(reqwest::StatusCode, Option<u64>, String)>) -> Option<String> {
    match answer {
        Err(e) => Some(format!("{e:#}")),
        Ok((status, _, body)) => {
            let code = serde_json::from_str::<serde_json::Value>(body)
                .ok()
                .and_then(|v| v["code"].as_i64());
            (status.is_server_error() && code != Some(0)).then(|| {
                format!(
                    "HTTP {status}: {}",
                    body.chars().take(200).collect::<String>()
                )
            })
        }
    }
}

impl LarkClient {
    /// Build the client and fetch an initial token, so the daemon starts
    /// authenticated (and fails fast if the credentials are wrong). Returns
    /// the client and the initial token's validity (seconds) for the refresher.
    pub async fn new(
        base_url: String,
        app_id: String,
        app_secret: String,
    ) -> Result<(Arc<Self>, u64)> {
        let client = Self::unauthenticated(base_url, app_id, app_secret)?;
        let expire = client
            .refresh_token()
            .await
            .context("initial tenant_access_token")?;
        info!(expire_s = expire, "Lark tenant_access_token acquired");
        Ok((client, expire))
    }

    /// The client before it has a token.
    pub fn unauthenticated(
        base_url: String,
        app_id: String,
        app_secret: String,
    ) -> Result<Arc<Self>> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("building Lark HTTP client")?;
        Ok(Arc::new(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            app_id,
            app_secret,
            token: RwLock::new(String::new()),
        }))
    }

    /// The URL of the API path of `segments`, each percent-encoded, so an id
    /// Lark gave cannot reach another path.
    fn url_of(&self, segments: &[&str]) -> String {
        match url::Url::parse(&self.base_url) {
            Ok(mut url) => {
                if let Ok(mut path) = url.path_segments_mut() {
                    path.pop_if_empty().extend(segments);
                }
                url.to_string()
            }
            Err(_) => self.url(&format!("/{}", segments.join("/"))),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url)
    }

    /// Fetch a fresh `tenant_access_token` and store it. Returns the
    /// stated validity (seconds) so the refresher can schedule the next run.
    pub async fn refresh_token(&self) -> Result<u64> {
        #[derive(Deserialize)]
        struct TokenResp {
            code: i64,
            msg: String,
            #[serde(default)]
            tenant_access_token: String,
            #[serde(default)]
            expire: u64,
        }
        let resp: TokenResp = self
            .http
            .post(self.url("/open-apis/auth/v3/tenant_access_token/internal"))
            .json(&json!({ "app_id": self.app_id, "app_secret": self.app_secret }))
            .send()
            .await
            .context("POST tenant_access_token/internal")?
            .json()
            .await
            .context("decode tenant_access_token response")?;
        if resp.code != 0 || resp.tenant_access_token.is_empty() {
            return Err(TokenRefused {
                code: resp.code,
                msg: resp.msg,
            }
            .into());
        }
        *self.token.write().await = resp.tenant_access_token;
        Ok(resp.expire)
    }

    async fn bearer(&self) -> String {
        format!("Bearer {}", self.token.read().await)
    }

    /// Send a message to a recipient (`to`, Lark's `receive_id_type` and
    /// id) or, with `reply_to`, reply to that message; `content` is the
    /// serialized JSON Lark expects. When Lark says to slow down, it waits
    /// only when `patient`, else fails with [`SlowDown`].
    ///
    /// A thread (`to` of kind [`THREAD`]) takes no message sent to it: the
    /// message replies to the one `to` names, in the thread. When the message
    /// replied to is gone (recalled, or its thread is), the message goes to
    /// the recipient without it; for a thread, to its first message, else to
    /// its group, after a line saying why the first time.
    pub async fn post_message(
        &self,
        reply_to: Option<&str>,
        to: (&str, &str),
        msg_type: &str,
        content: &str,
        patient: bool,
    ) -> Result<Sent> {
        let thread = to.0 == THREAD;
        let Some(message_id) = reply_to.or_else(|| thread.then_some(to.1)) else {
            return self.post(None, to, msg_type, content, patient).await;
        };
        match self
            .post(Some(message_id), to, msg_type, content, patient)
            .await
        {
            Err(e) if gone(&e) => {
                debug!(error = %format!("{e:#}"), "lark: the message a reply answers is gone; sending it without");
            }
            other => return other,
        }
        if !thread {
            return self.post(None, to, msg_type, content, patient).await;
        }
        if message_id != to.1 {
            match self.post(Some(to.1), to, msg_type, content, patient).await {
                Err(e) if gone(&e) => {}
                other => return other,
            }
        }
        let Some((chat, first)) = crate::group::thread_gone(to.1) else {
            bail!("a thread whose first message is gone, of no group known");
        };
        let group = ("chat_id", chat.as_str());
        if first {
            let note = json!({ "text": THREAD_GONE }).to_string();
            if let Err(e) = self.post(None, group, "text", &note, patient).await {
                debug!(error = %format!("{e:#}"), "lark: could not say a thread is gone");
            }
        }
        self.post(None, group, msg_type, content, patient).await
    }

    /// [`Self::post_message`] without its fallbacks: a reply to `reply_to`
    /// (in the thread, for `to` a [`THREAD`]), else a message sent to `to`.
    async fn post(
        &self,
        reply_to: Option<&str>,
        to: (&str, &str),
        msg_type: &str,
        content: &str,
        patient: bool,
    ) -> Result<Sent> {
        let req = match reply_to {
            Some(message_id) => self
                .http
                .post(self.url_of(&["open-apis", "im", "v1", "messages", message_id, "reply"]))
                .json(&json!({
                    "msg_type": msg_type,
                    "content": content,
                    "reply_in_thread": to.0 == THREAD,
                    "uuid": message_uuid(),
                })),
            None => self
                .http
                .post(self.url("/open-apis/im/v1/messages"))
                .query(&[("receive_id_type", to.0)])
                .json(&json!({
                    "receive_id": to.1,
                    "msg_type": msg_type,
                    "content": content,
                    "uuid": message_uuid(),
                })),
        };
        self.send_message_req(req, patient).await
    }

    /// Put `card` (its JSON) in the place of card message `message_id`,
    /// which the bot sent: Lark takes 5 a second of one message. When Lark
    /// says to slow down, it waits only when `patient`, else fails with
    /// [`SlowDown`].
    pub async fn update_card(&self, message_id: &str, card: &str, patient: bool) -> Result<()> {
        let req = self
            .http
            .patch(self.url_of(&["open-apis", "im", "v1", "messages", message_id]))
            .json(&json!({ "content": card }));
        self.call(req, patient, patient).await.map(|_| ())
    }

    /// A card entity (`CardKit`) of card JSON `card`: its id, which a
    /// message sends it by ([`crate::card::entity`]) and which updates it.
    pub async fn create_card(&self, card: &serde_json::Value, patient: bool) -> Result<String> {
        let req = self
            .http
            .post(self.url("/open-apis/cardkit/v1/cards"))
            .json(&json!({ "type": "card_json", "data": card.to_string() }));
        let data = self.call(req, patient, patient).await?;
        data.get("card_id")
            .and_then(serde_json::Value::as_str)
            .map(String::from)
            .context("a card entity without its card_id")
    }

    /// Element `element` of card entity `card_id` made to show `content`:
    /// while the card's streaming mode is on, Lark writes it out from what
    /// it showed, and its limit of 10 changes a second of a card does not
    /// hold it up.
    pub async fn stream_text(
        &self,
        card_id: &str,
        element: &str,
        content: &str,
        patient: bool,
    ) -> Result<()> {
        let sequence = card_sequence();
        let req = self
            .http
            .put(self.url_of(&[
                "open-apis",
                "cardkit",
                "v1",
                "cards",
                card_id,
                "elements",
                element,
                "content",
            ]))
            .json(&json!({
                "content": content,
                "sequence": sequence,
                "uuid": format!("{card_id}-{sequence}"),
            }));
        self.call(req, patient, patient).await.map(|_| ())
    }

    /// Card entity `card_id`'s streaming mode turned off: it shows its text
    /// as it is, and may be made anew.
    pub async fn stop_streaming(&self, card_id: &str, patient: bool) -> Result<()> {
        let sequence = card_sequence();
        let settings = json!({ "config": { "streaming_mode": false } }).to_string();
        let req = self
            .http
            .patch(self.url_of(&["open-apis", "cardkit", "v1", "cards", card_id, "settings"]))
            .json(&json!({
                "settings": settings,
                "sequence": sequence,
                "uuid": format!("{card_id}-{sequence}"),
            }));
        self.call(req, patient, patient).await.map(|_| ())
    }

    /// Card entity `card_id` made card JSON `card`.
    pub async fn set_card(
        &self,
        card_id: &str,
        card: &serde_json::Value,
        patient: bool,
    ) -> Result<()> {
        let sequence = card_sequence();
        let req = self
            .http
            .put(self.url_of(&["open-apis", "cardkit", "v1", "cards", card_id]))
            .json(&json!({
                "card": { "type": "card_json", "data": card.to_string() },
                "sequence": sequence,
                "uuid": format!("{card_id}-{sequence}"),
            }));
        self.call(req, patient, patient).await.map(|_| ())
    }

    /// Take down message `message_id`, which the bot sent.
    pub async fn delete_message(&self, message_id: &str) -> Result<()> {
        let req = self
            .http
            .delete(self.url_of(&["open-apis", "im", "v1", "messages", message_id]));
        self.call(req, true, false).await.map(|_| ())
    }

    /// A send or reply request, as [`Self::call`]: the message sent.
    async fn send_message_req(&self, req: reqwest::RequestBuilder, patient: bool) -> Result<Sent> {
        #[derive(Deserialize)]
        struct SendData {
            message_id: String,
            #[serde(default)]
            chat_id: String,
        }
        let data = self.call(req, patient, patient).await?;
        let sent: SendData =
            serde_json::from_value(data).context("send response missing message_id")?;
        crate::group::note_ours(&sent.message_id);
        Ok(Sent {
            message_id: sent.message_id,
            chat_id: sent.chat_id,
        })
    }

    /// Make a call of the IM API: its `data`. The token is refreshed once
    /// when Lark says it expired; when Lark says to slow down
    /// ([`slowed_down`]), the call is made again after the wait it asks for,
    /// up to [`SLOW_DOWN_TRIES`] times, when `patient`, and else fails with
    /// [`SlowDown`]. With `again`, a call that fails on the way (no answer,
    /// or HTTP 5xx) is made again, up to [`FAILED_TRIES`] in all: a message
    /// sent again carries the same `uuid`, which Lark sends once. A refusal
    /// after a try made again is an error but not [`Refused`], unless the
    /// message replied to is gone: the first try may have been sent.
    async fn call(
        &self,
        req: reqwest::RequestBuilder,
        patient: bool,
        again: bool,
    ) -> Result<serde_json::Value> {
        #[derive(Deserialize)]
        struct SendResp {
            code: i64,
            #[serde(default)]
            msg: String,
            #[serde(default)]
            data: Option<serde_json::Value>,
        }
        let mut refreshed = false;
        let mut slowed = 0u32;
        let mut failed = 0u32;
        loop {
            let attempt = req
                .try_clone()
                .context("a send request that cannot be sent again")?;
            let answer = async {
                let resp = attempt
                    .header("Authorization", self.bearer().await)
                    .send()
                    .await
                    .context("calling Lark's IM API")?;
                let status = resp.status();
                let reset = resp
                    .headers()
                    .get("x-ogw-ratelimit-reset")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok());
                let body = resp.text().await.context("read send response")?;
                anyhow::Ok((status, reset, body))
            }
            .await;
            if again
                && failed + 1 < FAILED_TRIES
                && let Some(error) = on_the_way(&answer)
            {
                warn!(error, "a call of Lark failed on the way; making it again");
                tokio::time::sleep(FAILED_WAIT * 2u32.pow(failed)).await;
                failed += 1;
                continue;
            }
            let (status, reset, body) = answer?;
            let parsed: SendResp = match serde_json::from_str(&body) {
                Ok(p) => p,
                // A 429 may come without Lark's body.
                Err(_) if status == reqwest::StatusCode::TOO_MANY_REQUESTS => SendResp {
                    code: FREQUENCY_LIMIT,
                    msg: String::new(),
                    data: None,
                },
                Err(e) => {
                    return Err(e).with_context(|| format!("decode send response (HTTP {status})"));
                }
            };
            // Lark usually returns HTTP 200 with code 99991663 (token
            // expired) / 99991664 (token invalid) rather than a real 401.
            if !refreshed
                && (status == reqwest::StatusCode::UNAUTHORIZED
                    || matches!(parsed.code, 99_991_663 | 99_991_664))
            {
                warn!("Lark send got auth failure; refreshing token and retrying");
                self.refresh_token().await.context("token refresh on 401")?;
                refreshed = true;
                continue;
            }
            if let Some(wait) = slowed_down(status, parsed.code, reset, slowed) {
                if !patient {
                    return Err(SlowDown(wait).into());
                }
                warn!(
                    code = parsed.code,
                    wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                    "Lark asks to slow down; sending again after the wait"
                );
                tokio::time::sleep(wait).await;
                slowed += 1;
                continue;
            }
            // A try before may have been sent: a refusal now is not one
            // its caller may send again in another form. A reply to a
            // message that is gone was not, and goes to the chat.
            if parsed.code != 0 && failed > 0 && !GONE.contains(&parsed.code) {
                bail!(
                    "Lark refused a call made again (code={} msg={}); the first may have been sent",
                    parsed.code,
                    parsed.msg
                );
            }
            if parsed.code != 0 {
                return Err(Refused {
                    code: parsed.code,
                    msg: parsed.msg,
                }
                .into());
            }
            return Ok(parsed.data.unwrap_or(serde_json::Value::Null));
        }
    }

    /// The bot's `open_id` (`/bot/v3/info`, which needs no permission): how
    /// a mention of it names it.
    pub async fn bot_open_id(&self) -> Result<String> {
        #[derive(Deserialize)]
        struct Info {
            code: i64,
            #[serde(default)]
            msg: String,
            #[serde(default)]
            bot: Option<Bot>,
        }
        #[derive(Deserialize)]
        struct Bot {
            #[serde(default)]
            open_id: String,
        }
        let info: Info = self
            .http
            .get(self.url("/open-apis/bot/v3/info"))
            .header("Authorization", self.bearer().await)
            .send()
            .await
            .context("asking Lark who the bot is")?
            .json()
            .await
            .context("Lark's answer of who the bot is")?;
        match info.bot.map(|b| b.open_id).filter(|id| !id.is_empty()) {
            Some(open_id) if info.code == 0 => Ok(open_id),
            _ => bail!(
                "Lark did not say who the bot is: code={} msg={}",
                info.code,
                info.msg
            ),
        }
    }

    /// The name of group `chat_id` (`im:chat:readonly`), when it has one.
    pub async fn chat_name(&self, chat_id: &str) -> Result<Option<String>> {
        let req = self
            .http
            .get(self.url_of(&["open-apis", "im", "v1", "chats", chat_id]));
        let data = self.call(req, true, false).await?;
        Ok(data
            .get("name")
            .and_then(serde_json::Value::as_str)
            .filter(|n| !n.is_empty())
            .map(String::from))
    }

    /// The people in group `chat_id` (`im:chat:readonly`), by `open_id`, with
    /// their names: at most `pages` pages of 100.
    pub async fn chat_members(&self, chat_id: &str, pages: usize) -> Result<Vec<(String, String)>> {
        let mut members = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..pages {
            let mut query = vec![("member_id_type", "open_id"), ("page_size", "100")];
            if let Some(t) = &token {
                query.push(("page_token", t));
            }
            let req = self
                .http
                .get(self.url_of(&["open-apis", "im", "v1", "chats", chat_id, "members"]))
                .query(&query);
            let data = self.call(req, true, false).await?;
            for item in data
                .get("items")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
            {
                let id = item.get("member_id").and_then(serde_json::Value::as_str);
                let name = item.get("name").and_then(serde_json::Value::as_str);
                if let (Some(id), Some(name)) = (id, name) {
                    members.push((id.to_string(), name.to_string()));
                }
            }
            let more = data
                .get("has_more")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            token = data
                .get("page_token")
                .and_then(serde_json::Value::as_str)
                .map(String::from);
            if !more || token.is_none() {
                break;
            }
        }
        Ok(members)
    }

    /// Whether message `message_id` is one the bot sent: Lark names the app
    /// as its sender.
    pub async fn sent_by_bot(&self, message_id: &str) -> Result<bool> {
        let items = self.message(message_id).await?;
        Ok(items
            .iter()
            .find(|m| m.get("message_id").and_then(serde_json::Value::as_str) == Some(message_id))
            .or_else(|| items.first())
            .is_some_and(|m| self.is_mine(m)))
    }

    /// Message `message_id` as Lark gives it (`GET /im/v1/messages`), a
    /// card as its JSON: the message, then, for a forward of several, the
    /// messages in it, each naming the forward it is in
    /// (`upper_message_id`).
    pub async fn message(&self, message_id: &str) -> Result<Vec<serde_json::Value>> {
        let req = self
            .http
            .get(self.url_of(&["open-apis", "im", "v1", "messages", message_id]))
            .query(&[("card_msg_content_type", "user_card_content")]);
        let data = self.call(req, true, false).await?;
        Ok(data
            .get("items")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    /// Whether `message`, as [`Self::message`] gives it, is the bot's.
    pub fn is_mine(&self, message: &serde_json::Value) -> bool {
        let sender = |name: &str| {
            message
                .pointer(&format!("/sender/{name}"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
        };
        sender("sender_type") == "app" && sender("id") == self.app_id
    }

    /// The permissions the tenant granted the app (`/application/v6/scopes`,
    /// which needs none).
    pub async fn granted_scopes(&self) -> Result<Vec<String>> {
        let req = self.http.get(self.url("/open-apis/application/v6/scopes"));
        let data = self.call(req, true, false).await?;
        Ok(data
            .get("scopes")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter(|s| s.get("grant_status").and_then(serde_json::Value::as_i64) == Some(1))
            .filter_map(|s| s.get("scope_name").and_then(serde_json::Value::as_str))
            .map(String::from)
            .collect())
    }

    /// Put the reaction `emoji_type` (as `Typing`) on message
    /// `message_id`: its id, to take it off with.
    pub async fn add_reaction(&self, message_id: &str, emoji_type: &str) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            code: i64,
            #[serde(default)]
            msg: String,
            #[serde(default)]
            data: Option<Data>,
        }
        #[derive(Deserialize)]
        struct Data {
            reaction_id: String,
        }
        let parsed: Resp = self
            .http
            .post(self.url_of(&["open-apis", "im", "v1", "messages", message_id, "reactions"]))
            .header("Authorization", self.bearer().await)
            .json(&json!({ "reaction_type": { "emoji_type": emoji_type } }))
            .send()
            .await
            .context("POST message reaction")?
            .json()
            .await
            .context("decode reaction response")?;
        if parsed.code != 0 {
            return Err(Refused {
                code: parsed.code,
                msg: parsed.msg,
            }
            .into());
        }
        parsed
            .data
            .map(|d| d.reaction_id)
            .context("reaction response missing reaction_id")
    }

    /// Take the bot's reaction `reaction_id` off message `message_id`.
    pub async fn delete_reaction(&self, message_id: &str, reaction_id: &str) -> Result<()> {
        #[derive(Deserialize)]
        struct Resp {
            code: i64,
            #[serde(default)]
            msg: String,
        }
        let parsed: Resp = self
            .http
            .delete(self.url_of(&[
                "open-apis",
                "im",
                "v1",
                "messages",
                message_id,
                "reactions",
                reaction_id,
            ]))
            .header("Authorization", self.bearer().await)
            .send()
            .await
            .context("DELETE message reaction")?
            .json()
            .await
            .context("decode reaction response")?;
        if parsed.code != 0 {
            return Err(Refused {
                code: parsed.code,
                msg: parsed.msg,
            }
            .into());
        }
        Ok(())
    }

    /// Download a message resource (`file_key`) a sender sent, at most
    /// [`MAX_DOWNLOAD_BYTES`]. `kind` is `image` for an image, `file` for
    /// any other (a file, audio, video).
    pub async fn download_resource(
        &self,
        message_id: &str,
        file_key: &str,
        kind: &str,
    ) -> Result<Vec<u8>> {
        let mut resp = self
            .http
            .get(self.url_of(&[
                "open-apis",
                "im",
                "v1",
                "messages",
                message_id,
                "resources",
                file_key,
            ]))
            .query(&[("type", kind)])
            .header("Authorization", self.bearer().await)
            .send()
            .await
            .context("GET message resource")?;
        if !resp.status().is_success() {
            bail!("resource download HTTP {}", resp.status());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await.context("read resource bytes")? {
            bytes.extend_from_slice(&chunk);
            if bytes.len() > MAX_DOWNLOAD_BYTES {
                bail!(
                    "the file is larger than {} MB",
                    MAX_DOWNLOAD_BYTES / (1024 * 1024)
                );
            }
        }
        Ok(bytes)
    }

    /// Upload an image, returning its `image_key` for an outbound image
    /// message.
    pub async fn upload_image(&self, bytes: Vec<u8>) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            code: i64,
            msg: String,
            #[serde(default)]
            data: Option<ImageData>,
        }
        #[derive(Deserialize)]
        struct ImageData {
            image_key: String,
        }
        let form = reqwest::multipart::Form::new()
            .text("image_type", "message")
            .part(
                "image",
                reqwest::multipart::Part::bytes(bytes).file_name("image"),
            );
        let parsed: Resp = self
            .http
            .post(self.url("/open-apis/im/v1/images"))
            .header("Authorization", self.bearer().await)
            .multipart(form)
            .send()
            .await
            .context("POST im/v1/images")?
            .json()
            .await
            .context("decode image upload response")?;
        if parsed.code != 0 {
            bail!(
                "image upload failed: code={} msg={}",
                parsed.code,
                parsed.msg
            );
        }
        parsed
            .data
            .map(|d| d.image_key)
            .context("image upload missing image_key")
    }

    /// Upload a file as Lark's `file_type` (`opus`, `mp4`, `pdf`, `doc`,
    /// `xls`, `ppt`, or `stream` for any other), returning its `file_key`.
    pub async fn upload_file(
        &self,
        bytes: Vec<u8>,
        file_name: &str,
        file_type: &str,
        duration_ms: Option<u64>,
    ) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            code: i64,
            msg: String,
            #[serde(default)]
            data: Option<FileData>,
        }
        #[derive(Deserialize)]
        struct FileData {
            file_key: String,
        }
        let mut form = reqwest::multipart::Form::new()
            .text("file_type", file_type.to_string())
            .text("file_name", file_name.to_string());
        if let Some(ms) = duration_ms {
            form = form.text("duration", ms.to_string());
        }
        let form = form.part(
            "file",
            reqwest::multipart::Part::bytes(bytes).file_name(file_name.to_string()),
        );
        let parsed: Resp = self
            .http
            .post(self.url("/open-apis/im/v1/files"))
            .header("Authorization", self.bearer().await)
            .multipart(form)
            .send()
            .await
            .context("POST im/v1/files")?
            .json()
            .await
            .context("decode file upload response")?;
        if parsed.code != 0 {
            bail!(
                "file upload failed: code={} msg={}",
                parsed.code,
                parsed.msg
            );
        }
        parsed
            .data
            .map(|d| d.file_key)
            .context("file upload missing file_key")
    }
}

/// The `sequence` of a change of a card entity: Lark takes a card's
/// changes in the order of theirs, and refuses one not after the last.
fn card_sequence() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Spawn the proactive token refresher. Refreshes `TOKEN_REFRESH_MARGIN`
/// before each token's stated expiry; on failure retries soon. Runs for
/// the process lifetime. What fails, and its mending, go to `report`.
pub fn spawn_token_refresher(
    client: Arc<LarkClient>,
    initial_expire_s: u64,
    report: crate::managed::Report,
) {
    tokio::spawn(async move {
        let mut next = sleep_for(initial_expire_s);
        loop {
            tokio::time::sleep(next).await;
            match client.refresh_token().await {
                Ok(expire) => {
                    debug!(expire_s = expire, "refreshed Lark tenant_access_token");
                    report.token(None);
                    next = sleep_for(expire);
                }
                Err(e) => {
                    warn!(error = %e, "Lark token refresh failed; retrying soon");
                    report.token(Some(&e));
                    next = TOKEN_RETRY_BACKOFF;
                }
            }
        }
    });
}

/// A card entity cannot change while a press of it is answered: to wait
/// for, as for slowing down.
const CARD_PRESSED: i64 = 200_810;

/// How long to wait before sending again, when Lark said to slow down
/// (HTTP 429, one of its frequency-limit codes, or [`CARD_PRESSED`]) and
/// the message was sent again `tries` times so far: the seconds Lark asks
/// for, else 1, 2, 4, ...; `None` when it did not say so, or after
/// [`SLOW_DOWN_TRIES`].
fn slowed_down(
    status: reqwest::StatusCode,
    code: i64,
    reset_s: Option<u64>,
    tries: u32,
) -> Option<Duration> {
    let limited = status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || matches!(
            code,
            FREQUENCY_LIMIT | MESSAGE_FREQUENCY_LIMIT | CARD_PRESSED
        );
    if !limited || tries >= SLOW_DOWN_TRIES {
        return None;
    }
    let wait = reset_s.map_or_else(
        || Duration::from_secs(1u64 << tries.min(5)),
        |s| Duration::from_secs(s.max(1)),
    );
    Some(wait.min(SLOW_DOWN_FOR))
}

fn sleep_for(expire_s: u64) -> Duration {
    Duration::from_secs(expire_s)
        .checked_sub(TOKEN_REFRESH_MARGIN)
        .filter(|d| !d.is_zero())
        .unwrap_or(TOKEN_RETRY_BACKOFF)
}

/// The kind of recipient that is a thread (Lark's topic): what is sent to
/// it replies to a message in it.
pub const THREAD: &str = "thread";

/// Said in a group before what went to a thread of it that is gone.
const THREAD_GONE: &str = "(The thread this answers is gone, so the reply is here.)";

/// Lark's codes for a reply to a message that is gone: recalled, its thread
/// gone, about to delete itself (im-v1/message/reply), or not found.
const GONE: [i64; 4] = [230_011, 230_019, 230_111, 231_003];

/// A `uuid` for a message sent, unique to it, at most Lark's 50 characters:
/// a message sent again with it is sent once (within an hour).
fn message_uuid() -> String {
    static SENT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let n = SENT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("lanting-{at:x}-{n:x}")
}

/// Whether Lark refused a reply because the message it answers is gone.
fn gone(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refused>()
        .is_some_and(|r| GONE.contains(&r.code))
}

// ─────────────────────────── inbound event types ───────────────────────────

/// Decrypted event envelope (event schema 2.0). We only act on
/// `im.message.receive_v1`; other event types are accepted and ignored.
/// Unused wire fields (`schema`, `app_id`, `tenant_key`, …) are dropped at
/// deserialize — the full payload is preserved in `ChannelInbound.raw`.
#[derive(Debug, Deserialize)]
pub struct EventEnvelope {
    pub header: EventHeader,
    pub event: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct EventHeader {
    /// The same for each time Lark sends the event again.
    #[serde(default)]
    pub event_id: String,
    pub event_type: String,
    /// The app's Verification Token.
    #[serde(default)]
    pub token: String,
}

/// `im.message.receive_v1` `event` body.
#[derive(Debug, Deserialize)]
pub struct MessageReceiveEvent {
    pub sender: Sender,
    pub message: LarkMessage,
}

#[derive(Debug, Deserialize)]
pub struct Sender {
    pub sender_id: SenderId,
    /// `user`, or `app` or `bot` for a bot's message.
    #[serde(default)]
    pub sender_type: String,
}

/// Someone a message mentions: `key` is what stands for them in its text
/// (`@_user_1`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Mention {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub id: MentionId,
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MentionId {
    #[serde(default)]
    pub open_id: Option<String>,
}

/// `im.chat.member.bot.added_v1`, `im.chat.member.bot.deleted_v1` and
/// `im.chat.disbanded_v1`: the group the bot was added to or removed from,
/// or that was disbanded.
#[derive(Debug, Deserialize)]
pub struct ChatEvent {
    pub chat_id: String,
    #[serde(default)]
    pub name: Option<String>,
}

/// The sender's ids (lanting issue #262): `open_id` is the person in this
/// app only; `union_id` the same person in every app of the same
/// developer, which for an app made in a tenant (a custom app) is every
/// custom app of the tenant.
#[derive(Debug, Clone, Deserialize)]
pub struct SenderId {
    pub open_id: String,
    #[serde(default)]
    pub union_id: Option<String>,
}

/// `card.action.trigger` `event` body: a press on a card's button, or a
/// form sent.
#[derive(Debug, Deserialize)]
pub struct CardAction {
    pub operator: Operator,
    pub action: Action,
    #[serde(default)]
    pub context: ActionContext,
}

/// Who pressed: the same ids as a sender's.
#[derive(Debug, Deserialize)]
pub struct Operator {
    pub open_id: String,
    #[serde(default)]
    pub union_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Action {
    /// The `value` of the button's callback.
    #[serde(default)]
    pub value: serde_json::Value,
    /// A form's values, by each component's name.
    #[serde(default)]
    pub form_value: serde_json::Value,
}

#[derive(Debug, Default, Deserialize)]
pub struct ActionContext {
    #[serde(default)]
    pub open_message_id: String,
    #[serde(default)]
    pub open_chat_id: String,
}

/// `application.bot.menu_v6` `event` body: an item of the bot's menu,
/// set up on the Developer Console, chosen.
#[derive(Debug, Deserialize)]
pub struct MenuEvent {
    pub operator: MenuOperator,
    pub event_key: String,
}

#[derive(Debug, Deserialize)]
pub struct MenuOperator {
    pub operator_id: SenderId,
}

#[derive(Debug, Deserialize)]
pub struct LarkMessage {
    pub message_id: String,
    pub chat_id: String,
    pub chat_type: String,
    pub message_type: String,
    /// JSON-serialized string; shape depends on `message_type`.
    pub content: String,
    #[serde(default)]
    pub create_time: Option<String>,
    /// The message it replies to.
    #[serde(default)]
    pub parent_id: Option<String>,
    /// The first message of the thread it is in.
    #[serde(default)]
    pub root_id: Option<String>,
    /// The thread (topic) it is in.
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub mentions: Vec<Mention>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A send Lark fails with HTTP 502 is made again, with the same `uuid`;
    /// the `uuid`s Lark got, and whether the send went.
    async fn sent_after(failures: usize) -> (Vec<String>, bool) {
        use axum::http::StatusCode;
        use axum::response::IntoResponse;
        type Got = Arc<std::sync::Mutex<Vec<String>>>;
        let got: Got = Arc::default();
        let app = axum::Router::new()
            .route(
                "/open-apis/im/v1/messages",
                axum::routing::post(
                    move |axum::extract::State(got): axum::extract::State<Got>,
                          axum::Json(body): axum::Json<serde_json::Value>| async move {
                        let n = {
                            let mut got = got.lock().unwrap();
                            got.push(body["uuid"].as_str().unwrap_or_default().to_string());
                            got.len()
                        };
                        if n <= failures {
                            return (StatusCode::BAD_GATEWAY, "bad gateway").into_response();
                        }
                        axum::Json(json!({"code": 0, "msg": "", "data": {"message_id": "om_sent"}}))
                            .into_response()
                    },
                ),
            )
            .with_state(got.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let lark =
            LarkClient::unauthenticated(format!("http://{at}"), "a".into(), "s".into()).unwrap();
        let sent = lark
            .post_message(None, ("chat_id", "oc_1"), "text", r#"{"text":"hi"}"#, true)
            .await;
        let got = got.lock().unwrap().clone();
        (got, sent.is_ok_and(|s| s.message_id == "om_sent"))
    }

    #[tokio::test]
    async fn a_send_that_fails_on_the_way_is_made_again_with_its_uuid() {
        let (got, sent) = sent_after(2).await;
        assert!(sent);
        assert_eq!(got.len(), 3);
        assert!(!got[0].is_empty() && got.iter().all(|u| *u == got[0]));
        // Three in all.
        let (got, sent) = sent_after(3).await;
        assert!(!sent);
        assert_eq!(got.len(), 3);
    }

    #[test]
    fn the_ids_in_a_path_are_percent_encoded() {
        let lark =
            LarkClient::unauthenticated("https://open.feishu.cn/".into(), "a".into(), "s".into())
                .unwrap();
        assert_eq!(
            lark.url_of(&[
                "open-apis",
                "im",
                "v1",
                "messages",
                "om_1/../x?y#z",
                "resources",
                "f k"
            ]),
            "https://open.feishu.cn/open-apis/im/v1/messages/om_1%2F..%2Fx%3Fy%23z/resources/f%20k"
        );
    }

    #[test]
    fn a_reply_to_a_message_that_is_gone_is_told_apart() {
        let refused = |code: i64| {
            anyhow::Error::from(Refused {
                code,
                msg: String::new(),
            })
        };
        assert!(gone(&refused(230_011)) && gone(&refused(230_019)));
        assert!(!gone(&refused(230_099)), "a card Lark refuses is not");
        assert!(!gone(&anyhow::anyhow!("no answer")));
    }

    #[test]
    fn a_message_lark_asks_to_slow_down_for_is_sent_again_after_the_wait() {
        let ok = reqwest::StatusCode::OK;
        let many = reqwest::StatusCode::TOO_MANY_REQUESTS;
        let bad = reqwest::StatusCode::BAD_REQUEST;
        // The seconds Lark asks for, at most SLOW_DOWN_FOR.
        assert_eq!(
            slowed_down(many, FREQUENCY_LIMIT, Some(3), 0),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            slowed_down(many, FREQUENCY_LIMIT, Some(500), 0),
            Some(SLOW_DOWN_FOR)
        );
        assert_eq!(
            slowed_down(many, 0, Some(0), 0),
            Some(Duration::from_secs(1))
        );
        // The codes alone, as with an older API's HTTP 400; else 1, 2, 4 s.
        assert_eq!(
            slowed_down(bad, MESSAGE_FREQUENCY_LIMIT, None, 0),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            slowed_down(bad, FREQUENCY_LIMIT, None, 2),
            Some(Duration::from_secs(4))
        );
        // Not a limit, or tried enough.
        assert_eq!(slowed_down(ok, 0, None, 0), None);
        // A card entity being pressed is waited for.
        assert_eq!(
            slowed_down(ok, CARD_PRESSED, None, 0),
            Some(Duration::from_secs(1))
        );
        let (a, b) = (message_uuid(), message_uuid());
        assert!(a != b && a.len() <= 50 && b.len() <= 50);
        assert_eq!(slowed_down(bad, 230_013, Some(1), 0), None);
        assert_eq!(
            slowed_down(many, FREQUENCY_LIMIT, Some(1), SLOW_DOWN_TRIES),
            None
        );
    }
}
