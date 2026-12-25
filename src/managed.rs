//! Managed mode (lanting issue #519): the gateway runs the daemon for a chat
//! app it keeps, and gives it the app's settings and secrets over the
//! channel WebSocket in place of a config file.
//!
//! Started without `--config` and with `LANTING_MANAGED` set, the daemon
//! reads who it is from the environment the gateway writes
//! (`LANTING_CHANNEL_ID`, `LANTING_ACCOUNT_ID`, `LANTING_ADAPTER_TOKEN`) and
//! connects over the gateway's Unix socket, `LANTING_GATEWAY_SOCKET`, else to
//! `LANTING_GATEWAY` (where the gateway does not run the daemon), asking for
//! the settings (`managed=true`). Nothing of Lark's side starts before the
//! first `Settings`: `app_id` and `domain` (`lark` or `feishu`) of its
//! settings, `app_secret` of its secrets. Events come over the long
//! connection only. The last reply delivered is kept in `STATE_DIRECTORY`.
//!
//! The daemon tells the gateway how its side of Lark is doing with `Status`
//! (`connecting`, `connected`, `auth_failed`, `failed`), with the revision
//! of the settings it runs with; what it says holds no secret nor a token
//! got with one. A `Settings` of a greater revision that gives Lark's side
//! as it runs is taken in place; one that gives it otherwise ends the
//! daemon with [`RESTART_EXIT`], for systemd to start it again
//! (`Restart=always`), when the gateway sends it the new settings as its
//! session opens: the Lark client is shared by every chat's worker, the
//! token refresher and the long connection, and the replies delivered are
//! kept, so a new process resumes where this one stopped.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::gateway::Gateway;
use crate::lanting_ws::{Delivered, WsClient, WsConfig};
use crate::lark::{LarkClient, TokenRefused};
use crate::types::{ChannelFrame, ChannelSettings, ChannelState, ChannelStatus};
use crate::{Ended, Sides, Transport};

/// The exit status when the settings changed: systemd starts the daemon
/// again (`EX_TEMPFAIL`).
pub const RESTART_EXIT: u8 = 75;

/// The most characters of an error said in a `Status`.
const ERROR_CHARS: usize = 500;

/// Frames kept from before Lark's side started at most; past them, the
/// newest are left out.
const EARLY_FRAMES: usize = 1024;

/// How often waiting for the first `Settings` is said.
const SETTINGS_WAIT_SAID: Duration = Duration::from_mins(1);

/// The waits before Lark is asked for a token again: after a failure, from
/// the first up to the last, doubling; after Lark refused the app's id or
/// secret, the same, longer.
const FAILED_WAIT: (Duration, Duration) = (Duration::from_secs(5), Duration::from_mins(5));
const REFUSED_WAIT: (Duration, Duration) = (Duration::from_mins(5), Duration::from_mins(30));

/// Whether the gateway asks for managed mode: `LANTING_MANAGED` of `1` or
/// `true`, in any case. `0`, `false`, empty or unset is not; anything else
/// is an error.
pub fn requested() -> Result<bool> {
    requested_by(std::env::var_os("LANTING_MANAGED").as_deref())
}

fn requested_by(value: Option<&std::ffi::OsStr>) -> Result<bool> {
    let Some(value) = value else {
        return Ok(false);
    };
    match value.to_str().map(str::to_ascii_lowercase).as_deref() {
        Some("1" | "true") => Ok(true),
        Some("" | "0" | "false") => Ok(false),
        _ => bail!(
            "LANTING_MANAGED must be 1 or true (managed), or 0, false or empty; got {:?}",
            value.to_string_lossy()
        ),
    }
}

/// Who the daemon is and where the gateway is, from the environment.
#[derive(Clone)]
pub struct Env {
    pub channel_id: String,
    pub account_id: String,
    pub adapter_token: String,
    /// The gateway's Unix socket: connected to when set.
    pub socket: Option<PathBuf>,
    /// The gateway's WebSocket URL, when there is no socket.
    pub gateway: Option<String>,
}

// The token is not shown.
impl std::fmt::Debug for Env {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Env")
            .field("channel_id", &self.channel_id)
            .field("account_id", &self.account_id)
            .field("socket", &self.socket)
            .field("gateway", &self.gateway)
            .finish_non_exhaustive()
    }
}

impl Env {
    pub fn read() -> Result<Self> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let given = |name: &str| var(name).filter(|v| !v.is_empty());
        let needed = |name: &str| given(name).with_context(|| format!("{name} is not set"));
        let env = Self {
            channel_id: needed("LANTING_CHANNEL_ID")?,
            account_id: needed("LANTING_ACCOUNT_ID")?,
            adapter_token: needed("LANTING_ADAPTER_TOKEN")?,
            socket: given("LANTING_GATEWAY_SOCKET").map(PathBuf::from),
            gateway: given("LANTING_GATEWAY"),
        };
        if env.socket.is_none() && env.gateway.is_none() {
            bail!("neither LANTING_GATEWAY_SOCKET nor LANTING_GATEWAY is set");
        }
        for (label, value) in [
            ("LANTING_CHANNEL_ID", &env.channel_id),
            ("LANTING_ACCOUNT_ID", &env.account_id),
        ] {
            if value.contains('|') {
                bail!("{label} must not contain `|`; got {value:?}");
            }
        }
        Ok(env)
    }

    /// The URL the WebSocket upgrade names: over the socket, any host.
    fn ws_url(&self) -> String {
        match (&self.socket, &self.gateway) {
            (None, Some(gateway)) => gateway.clone(),
            _ => "ws://localhost".into(),
        }
    }
}

/// Lark's two hosts, by the chat app's `domain`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hosts {
    pub lark: String,
    pub feishu: String,
}

impl Default for Hosts {
    fn default() -> Self {
        Self {
            lark: "https://open.larksuite.com".into(),
            feishu: "https://open.feishu.cn".into(),
        }
    }
}

/// Lark's side as the settings give it.
#[derive(Clone, PartialEq, Eq)]
pub struct Platform {
    pub base_url: String,
    pub app_id: String,
    pub app_secret: String,
}

// The secret is not shown.
impl std::fmt::Debug for Platform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Platform")
            .field("base_url", &self.base_url)
            .field("app_id", &self.app_id)
            .finish_non_exhaustive()
    }
}

/// Lark's side as `settings` give it, or why they give none.
fn platform(settings: &ChannelSettings, hosts: &Hosts) -> Result<Platform, String> {
    let app_id = match settings.settings.get("app_id") {
        Some(Value::String(id)) if !id.trim().is_empty() => id.trim().to_string(),
        _ => return Err("the chat app has no app_id".into()),
    };
    let base_url = match settings.settings.get("domain") {
        None | Some(Value::Null) => hosts.lark.clone(),
        Some(Value::String(domain)) => match domain.as_str() {
            "" | "lark" => hosts.lark.clone(),
            "feishu" => hosts.feishu.clone(),
            other => return Err(format!("the domain {other:?} is neither lark nor feishu")),
        },
        Some(other) => return Err(format!("the domain {other} is neither lark nor feishu")),
    };
    let app_secret = match settings.secrets.get("app_secret") {
        Some(secret) if !secret.is_empty() => secret.clone(),
        _ => {
            return Err(match &settings.withheld {
                Some(why) => format!("the gateway withheld the app_secret: {why}"),
                None => "the chat app's app_secret is not set".into(),
            });
        }
    };
    Ok(Platform {
        base_url,
        app_id,
        app_secret,
    })
}

/// What became of a `Settings`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Taken {
    /// Lark's side runs as it did.
    Same,
    /// Lark's side is to run otherwise: the daemon is started again.
    Restart,
}

/// The settings the daemon runs with, and where its status goes.
pub struct Managed {
    revision: u64,
    applied: Result<Platform, String>,
    hosts: Hosts,
    report: Report,
}

impl Managed {
    fn new(first: &ChannelSettings, hosts: Hosts, report: Report) -> Self {
        Self {
            revision: first.revision,
            applied: platform(first, &hosts),
            hosts,
            report,
        }
    }

    /// Take `settings` the gateway sent. An older one, or one of the same
    /// revision that gives Lark's side as it runs, as a session opens again,
    /// changes nothing: the status is said again, to that session. A newer
    /// one that gives Lark's side as it runs is taken in place. Any other,
    /// of the same revision too (its secret withheld before, given now), is
    /// to be run with in a new process.
    pub fn take(&mut self, settings: &ChannelSettings) -> Taken {
        if settings.revision < self.revision {
            self.report.again();
            return Taken::Same;
        }
        let given = platform(settings, &self.hosts);
        if settings.revision == self.revision && given == self.applied {
            self.report.again();
            return Taken::Same;
        }
        if given == self.applied {
            info!(
                revision = settings.revision,
                "managed: the chat app's settings changed, not Lark's side of them"
            );
            self.revision = settings.revision;
            self.report.revision(settings.revision);
            return Taken::Same;
        }
        info!(
            revision = settings.revision,
            was = self.revision,
            "managed: the chat app's settings changed"
        );
        Taken::Restart
    }
}

/// Where the daemon's status goes: to the gateway in managed mode, nowhere
/// from a config file (the default).
#[derive(Clone, Default)]
pub struct Report(Option<Arc<Reporter>>);

struct Reporter {
    tx: mpsc::Sender<ChannelFrame>,
    account_id: String,
    /// What a status must not say: the app's secret, the adapter token.
    secrets: Vec<String>,
    shown: Mutex<Shown>,
}

/// What the status is made of.
struct Shown {
    revision: u64,
    /// What keeps Lark's side from starting or working, whatever the long
    /// connection does: the settings, or Lark's refusal of a token.
    held: Option<(ChannelState, String)>,
    /// The long connection.
    link: (ChannelState, Option<String>),
    /// The status last sent.
    sent: Option<ChannelStatus>,
}

impl Report {
    fn new(
        tx: mpsc::Sender<ChannelFrame>,
        account_id: &str,
        secrets: Vec<String>,
        revision: u64,
    ) -> Self {
        Self(Some(Arc::new(Reporter {
            tx,
            account_id: account_id.to_string(),
            secrets: secrets.into_iter().filter(|s| !s.is_empty()).collect(),
            shown: Mutex::new(Shown {
                revision,
                held: None,
                link: (ChannelState::Connecting, None),
                sent: None,
            }),
        })))
    }

    /// How the long connection is doing.
    pub fn link(&self, state: ChannelState, error: Option<&str>) {
        self.change(false, |shown| {
            shown.link = (state, error.map(str::to_string));
        });
    }

    /// How the last token asked for went: refused by Lark, it is
    /// `auth_failed`; failed otherwise, `failed`; `None`, it came.
    pub fn token(&self, error: Option<&anyhow::Error>) {
        self.change(false, |shown| {
            shown.held = error.map(|e| {
                let state = if e.downcast_ref::<TokenRefused>().is_some() {
                    ChannelState::AuthFailed
                } else {
                    ChannelState::Failed
                };
                (state, format!("{e:#}"))
            });
        });
    }

    /// The settings keep Lark's side from starting, for `why`.
    fn failed(&self, why: &str) {
        self.change(false, |shown| {
            shown.held = Some((ChannelState::Failed, why.to_string()));
        });
    }

    /// The daemon runs with the settings of `revision` now.
    fn revision(&self, revision: u64) {
        self.change(true, |shown| shown.revision = revision);
    }

    /// Say the status again, to a session that opened since.
    fn again(&self) {
        self.change(true, |_| {});
    }

    /// Change what the status is made of, and send it when it changed, or
    /// when `always`.
    fn change(&self, always: bool, how: impl FnOnce(&mut Shown)) {
        let Some(reporter) = &self.0 else {
            return;
        };
        let mut shown = reporter
            .shown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        how(&mut shown);
        let (state, error) = match (&shown.held, &shown.link) {
            (Some((state, error)), _) => (*state, Some(error.as_str())),
            (None, (state, error)) => (*state, error.as_deref()),
        };
        let status = ChannelStatus {
            account_id: reporter.account_id.clone(),
            state,
            error: match state {
                ChannelState::AuthFailed | ChannelState::Failed => {
                    error.map(|e| scrub(e, &reporter.secrets))
                }
                ChannelState::Connecting | ChannelState::Connected => None,
            },
            revision: Some(shown.revision),
        };
        if !always && shown.sent.as_ref() == Some(&status) {
            return;
        }
        match reporter.tx.try_send(ChannelFrame::Status(status.clone())) {
            Ok(()) => shown.sent = Some(status),
            Err(e) => warn!(error = %e, "managed: the status could not go to the gateway now"),
        }
    }
}

/// `text` as a status may say it: on one line, at most [`ERROR_CHARS`], each
/// of `secrets` and what looks like a token (a bearer token, a Lark access
/// token) in their place.
fn scrub(text: &str, secrets: &[String]) -> String {
    let mut text = text.to_string();
    for secret in secrets {
        text = text.replace(secret.as_str(), "[secret]");
    }
    let text = tokens_out(&text);
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    line.chars().take(ERROR_CHARS).collect()
}

/// `text` with `[token]` in the place of each word after `Bearer` and of
/// each that looks like a Lark access token: `t-`, `u-` or `a-` and 20 or
/// more letters and digits.
fn tokens_out(text: &str) -> String {
    let in_word = |c: char| c.is_ascii_alphanumeric() || "-_.~+/=".contains(c);
    let mut parts: Vec<(bool, &str)> = Vec::new();
    let mut start = 0;
    let mut word = None;
    for (i, c) in text.char_indices() {
        let w = in_word(c);
        if word != Some(w) {
            if i > start {
                parts.push((word == Some(true), &text[start..i]));
            }
            start = i;
            word = Some(w);
        }
    }
    if start < text.len() {
        parts.push((word == Some(true), &text[start..]));
    }
    let lark_token = |w: &str| {
        let b = w.as_bytes();
        b.len() >= 22
            && matches!(b[0], b't' | b'u' | b'a')
            && b[1] == b'-'
            && b[2..].iter().all(u8::is_ascii_alphanumeric)
    };
    let mut out = String::with_capacity(text.len());
    let mut bearer = false;
    for (is_word, part) in parts {
        if !is_word {
            out.push_str(part);
            continue;
        }
        if bearer || lark_token(part) {
            out.push_str("[token]");
        } else {
            out.push_str(part);
        }
        bearer = part.eq_ignore_ascii_case("bearer");
    }
    out
}

/// What the gateway sent before Lark's side started, kept for it in order:
/// its commands and the replies it replays. A reply being written is not
/// kept: its end comes as a reply.
#[derive(Default)]
struct Early {
    frames: Vec<ChannelFrame>,
    full: bool,
}

impl Early {
    fn keep(&mut self, frame: ChannelFrame) {
        if matches!(frame, ChannelFrame::Writing(_) | ChannelFrame::Pong) {
            return;
        }
        if self.frames.len() >= EARLY_FRAMES {
            if !std::mem::replace(&mut self.full, true) {
                warn!(
                    "managed: Lark's side has not started; leaving out the gateway's newest frames"
                );
            }
            return;
        }
        self.frames.push(frame);
    }

    /// The first `Settings`, keeping what comes before it; `None` when the
    /// daemon is stopping.
    async fn settings(&mut self, rx: &mut mpsc::Receiver<ChannelFrame>) -> Option<ChannelSettings> {
        let mut said = tokio::time::interval_at(
            tokio::time::Instant::now() + SETTINGS_WAIT_SAID,
            SETTINGS_WAIT_SAID,
        );
        loop {
            tokio::select! {
                frame = rx.recv() => match frame? {
                    ChannelFrame::Settings(settings) => return Some(settings),
                    frame => self.keep(frame),
                },
                _ = said.tick() => warn!(
                    "managed: no settings from the gateway yet: one older than managed mode \
                     sends none, nor one that refuses the upgrade (see the log above)"
                ),
            }
        }
    }

    /// Take what the gateway sends, for `wait` (without end when `None`):
    /// why the daemon is to end, or `None` once the wait is over.
    async fn watch(
        &mut self,
        rx: &mut mpsc::Receiver<ChannelFrame>,
        managed: &mut Managed,
        wait: Option<Duration>,
    ) -> Option<Ended> {
        let until = wait.map(|wait| tokio::time::Instant::now() + wait);
        loop {
            let frame = match until {
                Some(until) => match tokio::time::timeout_at(until, rx.recv()).await {
                    Ok(frame) => frame,
                    Err(_) => return None,
                },
                None => rx.recv().await,
            };
            match frame {
                None => return Some(Ended::Stopped),
                Some(ChannelFrame::Settings(settings)) => {
                    if managed.take(&settings) == Taken::Restart {
                        return Some(Ended::Settings(settings.revision));
                    }
                }
                Some(frame) => self.keep(frame),
            }
        }
    }
}

/// Run in managed mode, from the environment: the exit status.
pub async fn main(state: Option<PathBuf>) -> Result<ExitCode> {
    let env = Env::read().context("managed mode (LANTING_MANAGED is set)")?;
    match run(env, state, Hosts::default()).await? {
        Ended::Stopped => Ok(ExitCode::SUCCESS),
        Ended::Settings(revision) => {
            info!(
                revision,
                "managed: exiting, to be started again with the chat app's new settings"
            );
            Ok(ExitCode::from(RESTART_EXIT))
        }
    }
}

/// Run in managed mode as `env` says, Lark at `hosts`: why it ended.
async fn run(env: Env, state: Option<PathBuf>, hosts: Hosts) -> Result<Ended> {
    info!(
        gateway = %env.socket.as_ref().map_or_else(|| env.ws_url(), |s| s.display().to_string()),
        channel = %env.channel_id,
        account = %env.account_id,
        "lanting-channel-lark starting in managed mode"
    );
    let state = crate::state_path(state, None, &env.account_id);
    if state.is_none() {
        warn!(
            "managed: STATE_DIRECTORY is not set: the last reply delivered is not kept across \
             a restart"
        );
    }
    crate::group::keep_beside(state.as_deref());
    let delivered = Arc::new(Delivered::load(state, &env.account_id));
    let (gateway, ws) = connect(&env, &delivered)?;
    let WsClient {
        outbound_tx,
        mut inbound_rx,
    } = ws;

    // Nothing of Lark's side before the settings.
    let mut early = Early::default();
    let Some(first) = early.settings(&mut inbound_rx).await else {
        return Ok(Ended::Stopped);
    };
    info!(revision = first.revision, settings = ?first, "managed: the chat app's settings came");
    let mut secrets: Vec<String> = first.secrets.values().cloned().collect();
    secrets.push(env.adapter_token.clone());
    let report = Report::new(
        outbound_tx.clone(),
        &env.account_id,
        secrets,
        first.revision,
    );
    let mut managed = Managed::new(&first, hosts, report.clone());
    let platform = match managed.applied.clone() {
        Ok(platform) => platform,
        Err(why) => {
            warn!(why = %why, "managed: Lark's side cannot start; waiting for other settings");
            report.failed(&why);
            let ended = early.watch(&mut inbound_rx, &mut managed, None).await;
            return Ok(ended.unwrap_or(Ended::Stopped));
        }
    };
    let (lark, expire) =
        match first_token(&platform, &mut early, &mut inbound_rx, &mut managed).await {
            Ok(started) => started,
            Err(ended) => return Ok(ended),
        };
    crate::lark::spawn_token_refresher(lark.clone(), expire, report.clone());

    crate::run_sides(Sides {
        lark,
        gateway,
        delivered,
        ws: WsClient {
            outbound_tx,
            inbound_rx,
        },
        early: early.frames,
        account_id: env.account_id.clone(),
        verification_token: None,
        encrypt_key: None,
        transport: Transport::LongConnection(crate::longconn::LongConnConfig {
            base_url: platform.base_url.clone(),
            app_id: platform.app_id.clone(),
            app_secret: platform.app_secret.clone(),
            report,
        }),
        managed: Some(managed),
    })
    .await
}

/// The gateway's file paths and its WebSocket, over its socket when there
/// is one.
fn connect(env: &Env, delivered: &Arc<Delivered>) -> Result<(Gateway, WsClient)> {
    let gateway = match &env.socket {
        Some(socket) => {
            Gateway::over_socket(socket, &env.adapter_token, &env.channel_id, &env.account_id)
        }
        None => Gateway::new(
            &env.ws_url(),
            &env.adapter_token,
            &env.channel_id,
            &env.account_id,
        ),
    }
    .context("lanting gateway client init")?;
    let ws = WsClient::spawn(WsConfig {
        gateway_url: env.ws_url(),
        adapter_token: env.adapter_token.clone(),
        channel_id: env.channel_id.clone(),
        account_id: env.account_id.clone(),
        delivered: Arc::clone(delivered),
        socket: env.socket.clone(),
        managed: true,
    });
    Ok((gateway, ws))
}

/// A Lark client with its first token, as from a config file, and the
/// token's validity; asked for again while Lark refuses it or cannot be
/// reached, taking what the gateway sends meanwhile: why the daemon is to
/// end, when other settings come.
async fn first_token(
    platform: &Platform,
    early: &mut Early,
    rx: &mut mpsc::Receiver<ChannelFrame>,
    managed: &mut Managed,
) -> Result<(Arc<LarkClient>, u64), Ended> {
    let report = managed.report.clone();
    report.link(ChannelState::Connecting, None);
    let mut failed = 0u32;
    loop {
        let started = tokio::select! {
            started = LarkClient::new(
                platform.base_url.clone(),
                platform.app_id.clone(),
                platform.app_secret.clone(),
            ) => started,
            ended = early.watch(rx, managed, None) => {
                return Err(ended.unwrap_or(Ended::Stopped));
            }
        };
        match started {
            Ok(started) => {
                report.token(None);
                return Ok(started);
            }
            Err(e) => {
                report.token(Some(&e));
                let (first, last) = if e.downcast_ref::<TokenRefused>().is_some() {
                    REFUSED_WAIT
                } else {
                    FAILED_WAIT
                };
                let wait = first.saturating_mul(1 << failed.min(16)).min(last);
                failed = failed.saturating_add(1);
                warn!(
                    error = %format!("{e:#}"),
                    wait_s = wait.as_secs(),
                    "managed: no token from Lark; asking again"
                );
                if let Some(ended) = early.watch(rx, managed, Some(wait)).await {
                    return Err(ended);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::{BTreeMap, HashMap};

    const APP_SECRET: &str = "app-secret-0123456789";
    const ADAPTER_TOKEN: &str = "adapter-token-0123456789";
    const TENANT_TOKEN: &str = "t-g1044ghJRUIJJ5ELPPFHZ4ACWFQ6PSFBBCXZLW5";

    fn settings(revision: u64, app_id: &str, domain: &str) -> ChannelSettings {
        ChannelSettings {
            account_id: "sales".into(),
            revision,
            settings: json!({"app_id": app_id, "domain": domain})
                .as_object()
                .cloned()
                .unwrap(),
            secrets: BTreeMap::from([("app_secret".to_string(), APP_SECRET.to_string())]),
            withheld: None,
        }
    }

    #[test]
    fn the_environment_says_who_the_daemon_is_and_where_the_gateway_is() {
        let vars = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            Env::from_vars(move |name| map.get(name).cloned())
        };
        let base = [
            ("LANTING_CHANNEL_ID", "lark"),
            ("LANTING_ACCOUNT_ID", "sales"),
            ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
        ];
        let socket = [
            &base[..],
            &[("LANTING_GATEWAY_SOCKET", "/run/lanting/channel.sock")],
        ]
        .concat();
        let env = vars(&socket).unwrap();
        assert_eq!(env.socket, Some(PathBuf::from("/run/lanting/channel.sock")));
        assert_eq!(env.ws_url(), "ws://localhost");
        assert!(!format!("{env:?}").contains(ADAPTER_TOKEN));
        let tcp = [&base[..], &[("LANTING_GATEWAY", "ws://127.0.0.1:8100")]].concat();
        assert_eq!(vars(&tcp).unwrap().ws_url(), "ws://127.0.0.1:8100");
        // Over the socket, when both are given.
        let both = [&socket[..], &[("LANTING_GATEWAY", "ws://127.0.0.1:8100")]].concat();
        assert_eq!(vars(&both).unwrap().ws_url(), "ws://localhost");
        assert!(vars(&base).is_err(), "nowhere to connect to");
        assert!(vars(&socket[1..]).is_err(), "no channel");
        let piped = [&socket[..], &[("LANTING_ACCOUNT_ID", "a|b")]].concat();
        assert!(vars(&piped).is_err());
        let empty = [&socket[..], &[("LANTING_ADAPTER_TOKEN", "")]].concat();
        assert!(vars(&empty).is_err());
    }

    #[test]
    fn the_settings_give_lark_s_side_or_why_they_do_not() {
        let hosts = Hosts::default();
        let lark = platform(&settings(1, "cli_a1", "feishu"), &hosts).unwrap();
        assert_eq!(lark.base_url, "https://open.feishu.cn");
        assert_eq!(
            (lark.app_id.as_str(), lark.app_secret.as_str()),
            ("cli_a1", APP_SECRET)
        );
        assert!(!format!("{lark:?}").contains(APP_SECRET));
        let lark = platform(&settings(1, "cli_a1", "lark"), &hosts).unwrap();
        assert_eq!(lark.base_url, "https://open.larksuite.com");
        // No domain: Lark's.
        let mut none = settings(1, "cli_a1", "lark");
        none.settings.remove("domain");
        assert_eq!(platform(&none, &hosts).unwrap().base_url, hosts.lark);
        let why = platform(&settings(1, "cli_a1", "example"), &hosts).unwrap_err();
        assert!(why.contains("neither lark nor feishu"), "{why}");
        assert!(
            platform(&settings(1, " ", "lark"), &hosts)
                .unwrap_err()
                .contains("app_id")
        );
        let mut withheld = settings(1, "cli_a1", "lark");
        withheld.secrets.clear();
        assert!(platform(&withheld, &hosts).unwrap_err().contains("not set"));
        withheld.withheld = Some("the connection is neither loopback nor TLS".into());
        let why = platform(&withheld, &hosts).unwrap_err();
        assert!(
            why.contains("withheld") && why.contains("loopback"),
            "{why}"
        );
    }

    #[test]
    fn settings_and_status_are_the_gateway_s_frames() {
        let frame: ChannelFrame = serde_json::from_str(
            r#"{"kind": "settings", "account_id": "sales", "revision": 7,
                "settings": {"app_id": "cli_a1", "domain": "feishu"},
                "secrets": {"app_secret": "app-secret-0123456789"}}"#,
        )
        .unwrap();
        let ChannelFrame::Settings(got) = frame else {
            panic!("settings");
        };
        assert_eq!(got, settings(7, "cli_a1", "feishu"));
        assert!(!format!("{got:?}").contains(APP_SECRET), "{got:?}");
        let withheld: ChannelFrame = serde_json::from_str(
            r#"{"kind":"settings","account_id":"sales","revision":8,"withheld":"not TLS"}"#,
        )
        .unwrap();
        assert!(
            matches!(withheld, ChannelFrame::Settings(s) if s.secrets.is_empty() && s.withheld.is_some())
        );
        let status = ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::AuthFailed,
            error: Some("Lark refused the app's id or secret".into()),
            revision: Some(7),
        });
        assert_eq!(
            serde_json::to_string(&status).unwrap(),
            r#"{"kind":"status","account_id":"sales","state":"auth_failed","error":"Lark refused the app's id or secret","revision":7}"#
        );
        let connected = ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::Connected,
            error: None,
            revision: Some(7),
        });
        assert_eq!(
            serde_json::to_string(&connected).unwrap(),
            r#"{"kind":"status","account_id":"sales","state":"connected","revision":7}"#
        );
    }

    #[test]
    fn what_a_status_says_holds_no_secret_nor_token() {
        let secrets = vec![APP_SECRET.to_string(), ADAPTER_TOKEN.to_string()];
        let said = scrub(
            &format!(
                "refused {APP_SECRET} with Authorization: Bearer {TENANT_TOKEN}\nand {TENANT_TOKEN}, \
                 token {ADAPTER_TOKEN}; a-short and t-not_a_token stay"
            ),
            &secrets,
        );
        assert!(
            !said.contains(APP_SECRET) && !said.contains(ADAPTER_TOKEN),
            "{said}"
        );
        assert!(!said.contains("ghJRUIJJ5ELPPFHZ4"), "{said}");
        assert_eq!(
            said,
            "refused [secret] with Authorization: Bearer [token] and [token], token [secret]; \
             a-short and t-not_a_token stay"
        );
        let long = "x".repeat(2000);
        assert_eq!(scrub(&long, &[]).chars().count(), ERROR_CHARS);
    }

    /// The statuses sent on `rx` so far.
    fn sent(rx: &mut mpsc::Receiver<ChannelFrame>) -> Vec<ChannelStatus> {
        let mut statuses = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            if let ChannelFrame::Status(status) = frame {
                statuses.push(status);
            }
        }
        statuses
    }

    #[test]
    fn lanting_managed_is_1_or_true_and_not_0_false_empty_or_unset() {
        use std::ffi::OsStr;
        for on in ["1", "true", "TRUE", "True"] {
            assert!(requested_by(Some(OsStr::new(on))).unwrap(), "{on}");
        }
        for off in ["", "0", "false", "FALSE"] {
            assert!(!requested_by(Some(OsStr::new(off))).unwrap(), "{off:?}");
        }
        assert!(!requested_by(None).unwrap());
        for neither in ["yes", "on", "2", " 1", "true "] {
            assert!(
                requested_by(Some(OsStr::new(neither))).is_err(),
                "{neither:?}"
            );
        }
    }

    #[test]
    fn the_same_revision_with_the_secret_withheld_before_and_given_now_restarts() {
        let (tx, _rx) = mpsc::channel(16);
        let report = Report::new(tx, "sales", vec![], 3);
        let mut withheld = settings(3, "cli_a1", "feishu");
        withheld.secrets.clear();
        withheld.withheld = Some("the gateway has no LANTING_AGE_KEY".into());
        let mut managed = Managed::new(&withheld, Hosts::default(), report);
        // A session opened again, the secret still withheld.
        assert_eq!(managed.take(&withheld), Taken::Same);
        // The gateway, started again with its key, gives the secret at the
        // same revision.
        assert_eq!(
            managed.take(&settings(3, "cli_a1", "feishu")),
            Taken::Restart
        );
    }

    #[test]
    fn a_status_that_could_not_go_is_sent_once_it_can() {
        let (tx, mut rx) = mpsc::channel(1);
        let report = Report::new(tx, "sales", vec![], 7);
        let states = |rx: &mut mpsc::Receiver<ChannelFrame>| {
            sent(rx).into_iter().map(|s| s.state).collect::<Vec<_>>()
        };
        report.link(ChannelState::Connecting, None);
        // The queue is full: not sent.
        report.link(ChannelState::Connected, None);
        assert_eq!(states(&mut rx), [ChannelState::Connecting]);
        report.link(ChannelState::Connected, None);
        assert_eq!(states(&mut rx), [ChannelState::Connected]);
    }

    #[test]
    fn newer_settings_are_taken_in_place_when_lark_s_side_is_the_same_and_else_restart() {
        let (tx, mut rx) = mpsc::channel(16);
        let report = Report::new(tx, "sales", vec![APP_SECRET.into()], 7);
        let mut managed = Managed::new(
            &settings(7, "cli_a1", "feishu"),
            Hosts::default(),
            report.clone(),
        );
        report.link(ChannelState::Connected, None);
        report.link(ChannelState::Connected, None);
        let once = sent(&mut rx);
        assert_eq!(
            once.len(),
            1,
            "a status that says the same is not sent again"
        );
        assert_eq!(
            (once[0].state, once[0].revision),
            (ChannelState::Connected, Some(7))
        );
        // A session opened again: the same settings, the status again.
        assert_eq!(managed.take(&settings(7, "cli_a1", "feishu")), Taken::Same);
        assert_eq!(sent(&mut rx), once);
        // Newer, with Lark's side the same: taken in place.
        assert_eq!(managed.take(&settings(9, "cli_a1", "feishu")), Taken::Same);
        let again = sent(&mut rx);
        assert_eq!(again[0].revision, Some(9));
        // An older one changes nothing.
        assert_eq!(managed.take(&settings(8, "cli_b2", "lark")), Taken::Same);
        assert_eq!(sent(&mut rx)[0].revision, Some(9));
        // The same revision with Lark's side otherwise: a restart.
        assert_eq!(
            managed.take(&settings(9, "cli_b2", "feishu")),
            Taken::Restart
        );
        // Lark's side otherwise: a restart.
        assert_eq!(
            managed.take(&settings(10, "cli_b2", "feishu")),
            Taken::Restart
        );
        let mut secret = settings(10, "cli_a1", "feishu");
        secret.secrets.insert("app_secret".into(), "another".into());
        assert_eq!(managed.take(&secret), Taken::Restart);
        assert_eq!(
            managed.take(&settings(10, "cli_a1", "lark")),
            Taken::Restart
        );
        // A token refused holds, whatever the long connection says, until
        // one comes.
        let refused = anyhow::Error::from(TokenRefused {
            code: 10014,
            msg: format!("app secret invalid: {APP_SECRET}"),
        });
        report.token(Some(&refused));
        report.link(ChannelState::Connected, None);
        let statuses = sent(&mut rx);
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].state, ChannelState::AuthFailed);
        let error = statuses[0].error.clone().unwrap();
        assert!(
            error.contains("10014") && !error.contains(APP_SECRET),
            "{error}"
        );
        report.token(None);
        assert_eq!(sent(&mut rx)[0].state, ChannelState::Connected);
        // From a config file: nothing is sent.
        Report::default().link(ChannelState::Failed, Some("x"));
    }

    #[test]
    fn early_frames_keep_their_order_and_leave_out_replies_being_written() {
        let mut early = Early::default();
        early.keep(ChannelFrame::Pong);
        early.keep(ChannelFrame::Ping);
        early.keep(ChannelFrame::Writing(crate::types::ChannelWriting {
            account_id: "sales".into(),
            to: "lark:on_1".into(),
            in_reply_to: None,
            reply: "r1".into(),
            text: "He".into(),
            buttons: Vec::new(),
            waiting: false,
            alive: false,
        }));
        assert_eq!(early.frames.len(), 1);
        for _ in 0..EARLY_FRAMES {
            early.keep(ChannelFrame::Ping);
        }
        assert_eq!(early.frames.len(), EARLY_FRAMES);
        assert!(early.full);
    }

    /// A Lark that gives a token and refuses the long connection, its
    /// message holding the secret and the token; and the token requests it
    /// had.
    #[cfg(unix)]
    async fn lark() -> (Hosts, Arc<Mutex<Vec<Value>>>) {
        let asked: Arc<Mutex<Vec<Value>>> = Arc::default();
        let kept = Arc::clone(&asked);
        let app = axum::Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                    kept.lock().unwrap().push(body);
                    async move {
                        axum::Json(json!({"code": 0, "msg": "ok",
                            "tenant_access_token": TENANT_TOKEN, "expire": 7200}))
                    }
                }),
            )
            .route(
                "/callback/ws/endpoint",
                axum::routing::post(|| async {
                    axum::Json(json!({"code": 10003,
                        "msg": format!("invalid app {APP_SECRET} for {TENANT_TOKEN}")}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let host = format!("http://{at}");
        (
            Hosts {
                lark: format!("{host}/wrong-domain"),
                feishu: host,
            },
            asked,
        )
    }

    #[cfg(unix)]
    type Socket = tokio_tungstenite::WebSocketStream<tokio::net::UnixStream>;
    #[cfg(unix)]
    use tokio_tungstenite::tungstenite::handshake::server::{
        Callback, ErrorResponse, Request, Response,
    };

    /// What the upgrade named: its URI and adapter token.
    #[cfg(unix)]
    #[derive(Clone, Default)]
    struct Upgrade(Arc<Mutex<(String, String)>>);

    #[cfg(unix)]
    impl Callback for Upgrade {
        fn on_request(self, req: &Request, resp: Response) -> Result<Response, ErrorResponse> {
            let token = req
                .headers()
                .get("X-Adapter-Token")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            *self.0.lock().unwrap() = (req.uri().to_string(), token);
            Ok(resp)
        }
    }

    /// A gateway on a Unix socket, the daemon started in managed mode
    /// against it: the daemon's connection, the upgrade's URI and token, and
    /// the daemon.
    #[cfg(unix)]
    async fn managed_daemon(
        name: &str,
        hosts: Hosts,
    ) -> (
        Socket,
        (String, String),
        tokio::task::JoinHandle<Result<Ended>>,
    ) {
        let dir = std::env::temp_dir().join(format!("lanting-lark-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("channel.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let env = Env {
            channel_id: "lark".into(),
            account_id: "sales".into(),
            adapter_token: ADAPTER_TOKEN.into(),
            socket: Some(path),
            gateway: None,
        };
        let daemon = tokio::spawn(run(env, None, hosts));
        let (stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let upgrade = Upgrade::default();
        let ws = tokio_tungstenite::accept_hdr_async(stream, upgrade.clone())
            .await
            .unwrap();
        let upgrade = upgrade.0.lock().unwrap().clone();
        let _ = std::fs::remove_dir_all(&dir);
        (ws, upgrade, daemon)
    }

    #[cfg(unix)]
    async fn send(ws: &mut Socket, frame: &Value) {
        use futures_util::SinkExt as _;
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            frame.to_string().into(),
        ))
        .await
        .unwrap();
    }

    /// The next status the daemon sends, checking that what it sent holds
    /// neither secret nor token.
    #[cfg(unix)]
    async fn status(ws: &mut Socket) -> ChannelStatus {
        use futures_util::StreamExt as _;
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
                .await
                .expect("a status in time")
                .unwrap()
                .unwrap();
            let tokio_tungstenite::tungstenite::Message::Text(text) = msg else {
                continue;
            };
            let text = text.as_str().to_owned();
            for secret in [APP_SECRET, ADAPTER_TOKEN, TENANT_TOKEN] {
                assert!(!text.contains(secret), "{text}");
            }
            if let Ok(ChannelFrame::Status(status)) = serde_json::from_str(&text) {
                return status;
            }
        }
    }

    #[cfg(unix)]
    fn settings_frame(revision: u64, app_id: &str) -> Value {
        json!({"kind": "settings", "account_id": "sales", "revision": revision,
               "settings": {"app_id": app_id, "domain": "feishu"},
               "secrets": {"app_secret": APP_SECRET}})
    }

    #[cfg(unix)]
    fn commands() -> Value {
        json!({"kind": "commands", "account_id": "sales", "commands": [],
               "groups": true, "sender_aliases": true})
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lark_s_side_starts_with_the_settings_and_a_change_of_them_restarts_it() {
        let (hosts, asked) = lark().await;
        let (mut ws, (uri, token), daemon) = managed_daemon("managed", hosts).await;
        assert!(uri.starts_with("/api/v1/channel?"), "{uri}");
        for pair in ["channel=lark", "account=sales", "managed=true"] {
            assert!(uri.contains(pair), "{uri}");
        }
        assert_eq!(token, ADAPTER_TOKEN);

        // Nothing of Lark's side before the settings.
        send(&mut ws, &commands()).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            asked.lock().unwrap().is_empty(),
            "Lark asked before the settings"
        );
        send(&mut ws, &settings_frame(7, "cli_a1")).await;
        let connecting = status(&mut ws).await;
        assert_eq!(
            (connecting.state, connecting.revision),
            (ChannelState::Connecting, Some(7))
        );
        // Lark gives a token for the app of the settings, at its domain.
        let refused = status(&mut ws).await;
        assert_eq!(refused.state, ChannelState::AuthFailed, "{refused:?}");
        let error = refused.error.unwrap_or_default();
        assert!(
            error.contains("[secret]") && error.contains("[token]"),
            "{error}"
        );
        {
            let asked = asked.lock().unwrap();
            assert_eq!(
                asked.first().map(|b| b["app_id"].clone()),
                Some(json!("cli_a1"))
            );
            assert_eq!(asked[0]["app_secret"], json!(APP_SECRET));
        }

        // A session opened again: the same settings, the status said again.
        send(&mut ws, &settings_frame(7, "cli_a1")).await;
        let again = status(&mut ws).await;
        assert_eq!(
            (again.state, again.revision),
            (ChannelState::AuthFailed, Some(7))
        );
        // A newer revision of the same: taken in place.
        send(&mut ws, &settings_frame(8, "cli_a1")).await;
        assert_eq!(status(&mut ws).await.revision, Some(8));
        assert!(!daemon.is_finished());
        // Another app: the daemon ends, to be started again with it.
        send(&mut ws, &settings_frame(9, "cli_b2")).await;
        let ended = tokio::time::timeout(Duration::from_secs(10), daemon)
            .await
            .expect("the daemon ends")
            .unwrap()
            .unwrap();
        assert_eq!(ended, Ended::Settings(9));
        assert_eq!(asked.lock().unwrap().len(), 1, "Lark asked once");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn settings_without_the_secret_say_why_and_start_nothing() {
        let (hosts, asked) = lark().await;
        let (mut ws, _, daemon) = managed_daemon("withheld", hosts).await;
        send(&mut ws, &commands()).await;
        send(
            &mut ws,
            &json!({"kind": "settings", "account_id": "sales", "revision": 3,
                    "settings": {"app_id": "cli_a1", "domain": "feishu"},
                    "withheld": "the connection is neither loopback nor TLS"}),
        )
        .await;
        let failed = status(&mut ws).await;
        assert_eq!(
            (failed.state, failed.revision),
            (ChannelState::Failed, Some(3))
        );
        let error = failed.error.unwrap_or_default();
        assert!(
            error.contains("withheld") && error.contains("loopback"),
            "{error}"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            asked.lock().unwrap().is_empty(),
            "Lark asked without the secret"
        );
        // The secret given: started again with it.
        send(&mut ws, &settings_frame(4, "cli_a1")).await;
        let ended = tokio::time::timeout(Duration::from_secs(10), daemon)
            .await
            .expect("the daemon ends")
            .unwrap()
            .unwrap();
        assert_eq!(ended, Ended::Settings(4));
    }
}
