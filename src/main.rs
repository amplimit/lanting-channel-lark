//! `lanting-channel-lark` — bridges the Lark / Feishu IM API ↔ lanting's
//! `/api/v1/channel` WebSocket protocol (spec §3).
//!
//! Inbound (Lark → lanting) comes over Lark's long connection
//! ([`longconn`]), a WebSocket the daemon opens, or over a webhook HTTP
//! server ([`events`]); either way each event is taken once ([`events`]),
//! however often Lark sends it. Outbound (lanting → Lark) drains the gateway
//! WS ([`lanting_ws`]) and hands each reply to the worker of its chat, which
//! delivers that chat's replies in order through the IM send / reply API
//! ([`lark`]); the last reply delivered is kept, so a reconnect or a
//! restart resumes from it. A background task keeps the
//! `tenant_access_token` fresh.
//!
//! Private chats (`p2p`), and groups ([`group`]) for a gateway that takes
//! them. Inbound: text, rich text and locations as such; images, files,
//! voice messages and videos downloaded and given to the gateway
//! ([`gateway`]) as the message's attachments; a press on a card's button
//! and an item of the bot's menu as what the person typed.
//! Outbound: replies as cards ([`card`]) of the agent's Markdown, with the
//! gateway's buttons and questions; files fetched from the gateway and sent
//! as images or files, their captions after them; replies shown as they
//! are written ([`live`]), in a card updated in place with a Stop button;
//! a `Typing` reaction on each message while its reply is due.
//!
//! Started by the gateway, without `--config` and with `LANTING_MANAGED`
//! set, it runs in managed mode ([`managed`], lanting issue #519): the
//! gateway sends it the app's settings and secrets, and it tells the gateway
//! how its side of Lark is doing.

#![forbid(unsafe_code)]

mod card;
mod config;
mod events;
mod gateway;
mod group;
mod lanting_ws;
mod lark;
mod live;
mod longconn;
mod managed;
mod types;

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use clap::Parser;
use serde_json::{Value, json};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::{Config, Events};
use crate::events::Incoming;
use crate::gateway::Gateway;
use crate::lanting_ws::{WsClient, WsConfig};
use crate::lark::{LarkClient, Sent};
use crate::types::{ChannelFrame, ChannelMessageContent, ChannelOutbound};

/// Where the config file is when `--config` does not say.
const DEFAULT_CONFIG: &str = "/etc/lanting-channel-lark/config.toml";

#[derive(Debug, Parser)]
#[command(
    name = "lanting-channel-lark",
    about = "lanting channel adapter for Lark/Feishu (spec §3)",
    version
)]
struct Cli {
    /// Path to the daemon's TOML config file (see README); default
    /// `/etc/lanting-channel-lark/config.toml`. Without it, and with
    /// `LANTING_MANAGED=1` (or `true`), the daemon runs in managed mode: the
    /// gateway gives it its settings.
    #[arg(long, env = "LANTING_LARK_CONFIG")]
    config: Option<PathBuf>,
    /// Where the daemon keeps the last reply it delivered, to resume from
    /// after a restart. Defaults to `<account_id>.state.json` in systemd's
    /// `StateDirectory`, else next to the config file.
    #[arg(long, env = "LANTING_LARK_STATE")]
    state: Option<PathBuf>,
    /// Print what this build can do, as JSON (`{"managed":1}`: it runs in
    /// managed mode), and exit.
    #[arg(long)]
    capabilities: bool,
}

/// What this build can do, for `lanting channel install`.
fn capabilities() -> Value {
    json!({ "managed": 1 })
}

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let cli = Cli::parse();
    if cli.capabilities {
        println!("{}", capabilities());
        return Ok(ExitCode::SUCCESS);
    }
    init_tracing();
    let managed = managed::requested()?;
    match cli.config {
        None if managed => managed::main(cli.state).await,
        config => {
            if managed {
                warn!(
                    "LANTING_MANAGED is set, but so is a config file: running from the config file"
                );
            }
            let config = config.unwrap_or_else(|| PathBuf::from(DEFAULT_CONFIG));
            from_config(cli.state, &config).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// Run with the config file at `path`.
async fn from_config(state: Option<PathBuf>, path: &Path) -> Result<()> {
    let cfg =
        Config::load(path).with_context(|| format!("loading config from {}", path.display()))?;
    info!(
        config = %path.display(),
        gateway = %cfg.lanting_gateway,
        lark = %cfg.lark_base_url,
        channel = %cfg.channel_id,
        account = %cfg.account_id,
        events = ?cfg.events,
        why = cfg.events_why,
        "lanting-channel-lark starting"
    );

    let (lark, expire) = LarkClient::new(
        cfg.lark_base_url.clone(),
        cfg.app_id.clone(),
        cfg.app_secret.clone(),
    )
    .await
    .context("Lark client init")?;
    lark::spawn_token_refresher(lark.clone(), expire, managed::Report::default());

    say_unused(&cfg);
    let gateway = Gateway::new(
        &cfg.lanting_gateway,
        &cfg.adapter_token,
        &cfg.channel_id,
        &cfg.account_id,
    )
    .context("lanting gateway client init")?;

    let state = state_path(state, path.parent(), &cfg.account_id);
    group::keep_beside(state.as_deref());
    let delivered = Arc::new(lanting_ws::Delivered::load(state, &cfg.account_id));
    let ws = WsClient::spawn(WsConfig {
        gateway_url: cfg.lanting_gateway.clone(),
        adapter_token: cfg.adapter_token.clone(),
        channel_id: cfg.channel_id.clone(),
        account_id: cfg.account_id.clone(),
        delivered: Arc::clone(&delivered),
        socket: None,
        managed: false,
    });
    let transport = match cfg.events {
        Events::LongConnection => Transport::LongConnection(longconn::LongConnConfig {
            base_url: cfg.lark_base_url.clone(),
            app_id: cfg.app_id.clone(),
            app_secret: cfg.app_secret.clone(),
            report: managed::Report::default(),
        }),
        Events::Webhook => Transport::Webhook(cfg.webhook_listen.clone()),
    };
    run_sides(Sides {
        lark,
        gateway,
        delivered,
        ws,
        early: Vec::new(),
        account_id: cfg.account_id.clone(),
        verification_token: cfg.verification_token.clone(),
        encrypt_key: cfg.encrypt_key.clone(),
        transport,
        managed: None,
    })
    .await?;
    Ok(())
}

/// How Lark's events come.
enum Transport {
    /// Over Lark's long connection.
    LongConnection(longconn::LongConnConfig),
    /// To the webhook server, listening at this address.
    Webhook(String),
}

/// What the daemon's two sides take, once Lark's side can start.
struct Sides {
    lark: Arc<LarkClient>,
    gateway: Gateway,
    delivered: Arc<lanting_ws::Delivered>,
    ws: WsClient,
    /// What the gateway sent before Lark's side started: taken first.
    early: Vec<ChannelFrame>,
    account_id: String,
    verification_token: Option<String>,
    encrypt_key: Option<String>,
    transport: Transport,
    /// In managed mode: the settings run with, and where the status goes.
    managed: Option<managed::Managed>,
}

/// Why the daemon stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// Asked to, or one of its sides ended.
    Stopped,
    /// The gateway sent other settings, of this revision, than those it
    /// runs with: started again, it runs with them.
    Settings(u64),
}

/// Run both sides, Lark's events to the gateway and the gateway's replies to
/// Lark, until the daemon is to stop.
async fn run_sides(sides: Sides) -> Result<Ended> {
    let Sides {
        lark,
        gateway,
        delivered,
        ws,
        early,
        account_id,
        verification_token,
        encrypt_key,
        transport,
        managed,
    } = sides;
    let out = Out {
        lark: lark.clone(),
        gateway: gateway.clone(),
        working: events::Working::new(lark.clone()),
        cards: Arc::default(),
    };
    tokio::spawn(group::learn_bot(lark.clone()));
    tokio::spawn(group::keep_scopes(lark.clone()));
    let WsClient {
        outbound_tx,
        inbound_rx,
    } = ws;

    // Inbound: Lark's events, by the transport configured, become
    // ChannelFrame::Inbound.
    let incoming = Incoming {
        lark,
        gateway,
        delivered: Arc::clone(&delivered),
        working: out.working.clone(),
        cards: Arc::clone(&out.cards),
        people: Arc::default(),
        outbound_tx: outbound_tx.clone(),
        account_id,
        seq: Arc::new(AtomicU64::new(1)),
        seen: Arc::default(),
        chats: Arc::default(),
        verification_token,
        encrypt_key,
    };
    let inbound_task = match transport {
        Transport::LongConnection(cfg) => tokio::spawn(async move {
            longconn::run(cfg, incoming).await;
            Ok(())
        }),
        Transport::Webhook(listen) => {
            let listener = tokio::net::TcpListener::bind(&listen)
                .await
                .with_context(|| format!("binding webhook listener on {listen}"))?;
            info!(addr = %listen, "webhook server listening on POST /webhook");
            tokio::spawn(async move { axum::serve(listener, events::router(incoming)).await })
        }
    };

    // Outbound: lanting → Lark.
    let outbound_task = tokio::spawn(lanting_outbound_loop(
        out, inbound_rx, early, delivered, managed,
    ));

    let ended = tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("received Ctrl-C, shutting down");
            Ended::Stopped
        }
        r = inbound_task => {
            warn!(result = ?r, "Lark events stopped coming unexpectedly");
            Ended::Stopped
        }
        r = outbound_task => match r {
            Ok(Ok(Ended::Settings(revision))) => Ended::Settings(revision),
            r => {
                warn!(result = ?r, "lanting outbound loop exited unexpectedly");
                Ended::Stopped
            }
        },
    };
    drop(outbound_tx);
    // A thread first seen in the last moment before stopping is kept too.
    group::write_threads();
    Ok(ended)
}

/// Say the settings a config may still have that are no longer used: voice
/// messages go to the gateway, which transcribes them (lanting issue #164).
fn say_unused(cfg: &Config) {
    if cfg.openai_api_key.is_some() || cfg.whisper_base_url.is_some() || cfg.whisper_model.is_some()
    {
        warn!(
            "openai_api_key, whisper_base_url and whisper_model are no longer used: voice \
             messages go to the gateway, which transcribes them with [transcription] in its \
             config.toml"
        );
    }
}

/// Where the last reply delivered is kept, to resume from: `state`
/// (`--state`), else in systemd's `StateDirectory` (the first, when there
/// are several), else in `beside` (the config file's directory).
fn state_path(state: Option<PathBuf>, beside: Option<&Path>, account_id: &str) -> Option<PathBuf> {
    state.or_else(|| {
        let dir = std::env::var("STATE_DIRECTORY")
            .ok()
            .and_then(|dirs| dirs.split(':').next().map(PathBuf::from))
            .filter(|dir| !dir.as_os_str().is_empty())
            .or_else(|| beside.map(Path::to_path_buf))?;
        Some(lanting_ws::Delivered::file_in(&dir, account_id))
    })
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,lanting_channel_lark=debug"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();
}

/// What delivering a reply takes.
#[derive(Clone)]
struct Out {
    lark: Arc<LarkClient>,
    gateway: Gateway,
    working: events::Working,
    cards: Arc<Mutex<card::Cards>>,
}

/// lanting → Lark. Drain WS-received frames: each `Outbound` goes to the
/// worker of its chat ([`Chats`]), which delivers them in order. The
/// gateway's commands are said in the log, for the bot's menu, which Lark
/// lets be set up on the Developer Console only; they and whether the
/// gateway takes group messages are noted for those. Other frame kinds are
/// logged and ignored. The frames of `early` come first. In managed mode, a
/// newer `Settings` that is not what the daemon runs with ends it, to be
/// started again with them.
async fn lanting_outbound_loop(
    out: Out,
    mut inbound_rx: tokio::sync::mpsc::Receiver<ChannelFrame>,
    early: Vec<ChannelFrame>,
    delivered: Arc<lanting_ws::Delivered>,
    mut managed: Option<managed::Managed>,
) -> Result<Ended> {
    let chats = Chats::new(out, delivered);
    // The commands last said, so a reconnect does not say them again.
    let mut menu: Option<Vec<types::ChannelCommand>> = None;
    let mut early = early.into_iter();
    loop {
        let frame = if let Some(frame) = early.next() {
            frame
        } else if let Some(frame) = inbound_rx.recv().await {
            frame
        } else {
            break;
        };
        match frame {
            ChannelFrame::Outbound(o) => chats.outbound(o),
            ChannelFrame::Writing(w) => chats.writing(w),
            ChannelFrame::Commands(c) => {
                group::gateway_said(c.groups, c.commands.iter().map(|c| c.name.clone()));
                if menu.as_ref() != Some(&c.commands) {
                    let keys: Vec<&str> = c.commands.iter().map(|c| c.name.as_str()).collect();
                    info!(
                        commands = %keys.join(", "),
                        "the gateway's commands: on the Developer Console, give the bot's menu an \
                         item for each to offer, its event key the command's name"
                    );
                    menu = Some(c.commands);
                }
            }
            ChannelFrame::Pong => {}
            ChannelFrame::Inbound(_) => {
                warn!("dropping Inbound frame from gateway (wrong direction)");
            }
            ChannelFrame::Resume(_) => {
                warn!("dropping Resume frame from gateway (wrong direction)");
            }
            ChannelFrame::Ping => warn!("Ping from gateway not yet handled; ignoring"),
            ChannelFrame::Settings(settings) => {
                if let Some(managed) = managed.as_mut() {
                    if managed.take(&settings) == managed::Taken::Restart {
                        return Ok(Ended::Settings(settings.revision));
                    }
                } else {
                    warn!("dropping Settings frame: this daemon runs from its config file");
                }
            }
            ChannelFrame::Status(_) => {
                warn!("dropping Status frame from gateway (wrong direction)");
            }
        }
    }
    info!("lanting outbound channel closed; outbound loop exiting");
    Ok(Ended::Stopped)
}

/// A worker whose chat had nothing for this long ends; the next reply for
/// its chat starts another.
const CHAT_IDLE: Duration = Duration::from_secs(240);

/// Replies a chat's inbox holds at most, by number and by bytes. Past
/// them, as when Lark keeps a chat behind what an agent sends it, the
/// newest are left out (and marked handled), so one chat cannot take the
/// memory of a daemon that serves every one.
const CHAT_OUTBOUNDS: usize = 256;
const CHAT_OUTBOUND_BYTES: usize = 8 * 1024 * 1024;

/// What a chat's worker is to do next.
enum Job {
    Writing(types::ChannelWriting),
    Outbound(Box<ChannelOutbound>),
}

/// What waits for a chat's worker, numbered as it came: the replies, and,
/// of each reply being written, only its latest frame (numbered as the
/// first of its frames not taken yet, so it is taken in its place).
#[derive(Default)]
struct Pending {
    next: u64,
    outbounds: VecDeque<(u64, Box<ChannelOutbound>)>,
    /// By reply and its part: the frames of a call after a part are not
    /// taken in the place of those before it.
    writings: HashMap<(String, u64), (u64, types::ChannelWriting)>,
    /// The parts of each reply being written that wait.
    parts: HashMap<String, u64>,
    /// The bytes of `outbounds`, about.
    bytes: usize,
    /// Replies were left out since the backlog began: said once.
    full: bool,
}

/// A chat's frames on their way to its worker (lanting issue #325). The router
/// only adds to it, and never waits: replies wait in it up to
/// [`CHAT_OUTBOUNDS`] and [`CHAT_OUTBOUND_BYTES`], and frames of replies
/// being written take the place of their earlier ones.
#[derive(Default)]
struct Inbox {
    pending: Mutex<Pending>,
    added: tokio::sync::Notify,
}

impl Inbox {
    fn pending(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Add `o`; whether it was, which it is not past [`CHAT_OUTBOUNDS`] or
    /// [`CHAT_OUTBOUND_BYTES`].
    fn outbound(&self, o: ChannelOutbound) -> bool {
        {
            let mut pending = self.pending();
            let size = serde_json::to_vec(&o).map_or(0, |b| b.len());
            if pending.outbounds.len() >= CHAT_OUTBOUNDS
                || pending.bytes + size > CHAT_OUTBOUND_BYTES
            {
                if !std::mem::replace(&mut pending.full, true) {
                    warn!(
                        held = pending.outbounds.len(),
                        bytes = pending.bytes,
                        "lark: a chat holds as many replies as it may; leaving out the newest until it catches up"
                    );
                }
                return false;
            }
            pending.bytes += size;
            let n = pending.next;
            pending.next += 1;
            if let Some(reply) = &o.reply {
                if o.partial {
                    *pending.parts.entry(reply.clone()).or_default() += 1;
                } else {
                    pending.parts.remove(reply);
                }
            }
            pending.outbounds.push_back((n, Box::new(o)));
        }
        self.added.notify_one();
        true
    }

    fn writing(&self, w: types::ChannelWriting) {
        {
            let mut pending = self.pending();
            let n = pending.next;
            pending.next += 1;
            let key = (
                w.reply.clone(),
                pending.parts.get(&w.reply).copied().unwrap_or_default(),
            );
            match pending.writings.get_mut(&key) {
                // Its latest, in the place of the first not taken; one that
                // only says the reply is alive leaves text to show as it is.
                Some((_, held)) => {
                    if !w.alive || held.alive {
                        *held = w;
                    }
                }
                None => {
                    pending.writings.insert(key, (n, w));
                }
            }
        }
        self.added.notify_one();
    }

    /// What came first of what waits.
    fn take(&self) -> Option<Job> {
        let mut pending = self.pending();
        let writing = pending
            .writings
            .iter()
            .min_by_key(|(_, (n, _))| *n)
            .map(|(key, (n, _))| (key.clone(), *n));
        let outbound = pending.outbounds.front().map(|(n, _)| *n);
        match (writing, outbound) {
            (Some((key, w)), o) if o.is_none_or(|o| w < o) => {
                pending.writings.remove(&key).map(|(_, w)| Job::Writing(w))
            }
            (_, Some(_)) => {
                let (_, o) = pending.outbounds.pop_front()?;
                let size = serde_json::to_vec(&o).map_or(0, |b| b.len());
                pending.bytes = pending.bytes.saturating_sub(size);
                if pending.outbounds.is_empty() {
                    pending.bytes = 0;
                    pending.full = false;
                }
                Some(Job::Outbound(o))
            }
            _ => None,
        }
    }

    fn is_empty(&self) -> bool {
        let pending = self.pending();
        pending.outbounds.is_empty() && pending.writings.is_empty()
    }
}

/// The inboxes of the chats replies go to, by `to`, each with a worker.
type Inboxes = Arc<Mutex<HashMap<String, Arc<Inbox>>>>;

fn inboxes(all: &Inboxes) -> std::sync::MutexGuard<'_, HashMap<String, Arc<Inbox>>> {
    all.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Deliver what comes for chat `to`, in the order it comes (lanting issue
/// #325): replies, the replies being written and their ends, files and
/// notices. A wait Lark asks for holds up this chat only, and a failure in
/// one, a panic included, only that one. Each reply is marked delivered once
/// it is. It ends, its inbox let go with it, when its chat had nothing for
/// [`CHAT_IDLE`] and no reply is being written there.
async fn chat_worker(
    out: Out,
    to: String,
    inbox: Arc<Inbox>,
    all: Inboxes,
    delivered: Arc<lanting_ws::Delivered>,
) {
    use futures_util::FutureExt as _;
    let mut replies = live::Replies::default();
    let mut idle = tokio::time::interval(live::LIVE_IDLE_EVERY);
    let mut last = tokio::time::Instant::now();
    loop {
        let Some(job) = inbox.take() else {
            let due = replies.due();
            tokio::select! {
                biased;
                () = inbox.added.notified() => {}
                () = tokio::time::sleep_until(due.unwrap_or_else(tokio::time::Instant::now)), if due.is_some() => {
                    let updated = std::panic::AssertUnwindSafe(replies.update_due(&out.lark))
                        .catch_unwind()
                        .await;
                    if updated.is_err() {
                        tracing::error!("lark: updating a reply being written panicked");
                    }
                }
                _ = idle.tick() => {
                    let finished = std::panic::AssertUnwindSafe(replies.idle(&out.lark))
                        .catch_unwind()
                        .await;
                    if finished.is_err() {
                        tracing::error!("lark: finishing an idle reply panicked");
                    }
                    if !replies.any() && last.elapsed() >= CHAT_IDLE {
                        // With the router's lock: it adds to this inbox, or
                        // starts another worker, not both.
                        let mut map = inboxes(&all);
                        if inbox.is_empty() {
                            if map.get(&to).is_some_and(|i| Arc::ptr_eq(i, &inbox)) {
                                map.remove(&to);
                            }
                            return;
                        }
                    }
                }
            }
            continue;
        };
        match job {
            Job::Writing(w) => {
                let taken = std::panic::AssertUnwindSafe(replies.writing(&out.lark, w))
                    .catch_unwind()
                    .await;
                if taken.is_err() {
                    tracing::error!("lark: showing a reply being written panicked");
                }
            }
            Job::Outbound(o) => {
                let shown = std::panic::AssertUnwindSafe(replies.reply(&out.lark, &o))
                    .catch_unwind()
                    .await;
                // A part of a reply being written, or its end, takes the
                // place of what was shown; any other goes as it is, as does
                // one whose showing failed.
                if !matches!(shown, Ok(true)) {
                    let sent = std::panic::AssertUnwindSafe(deliver_outbound(&out, &o))
                        .catch_unwind()
                        .await;
                    match sent {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            warn!(error = %format!("{e:#}"), seq = o.seq, "Lark delivery failed; dropping");
                        }
                        Err(_) => tracing::error!(
                            seq = o.seq,
                            "lark: delivering a reply panicked; dropping it"
                        ),
                    }
                }
                delivered.mark(o.seq);
                answered(&out.working, &o);
            }
        }
        last = tokio::time::Instant::now();
    }
}

/// A gateway gave a reply an id (lanting issue #325): the ends of its turns
/// can be told from what answers nothing.
static REPLY_IDS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What reply `o` answers loses its Typing reaction. One that names the
/// message (`in_reply_to`) answers that one, as every reply in a group does.
/// The agent's in a private chat name none; the end of a turn (a reply with
/// an id) answers the oldest there, and one without an id (a scheduled
/// report, a notice) answers none, once the gateway gives ids; an older
/// gateway gives none, and then any reply answers the oldest. A part of a
/// reply has more to come.
fn answered(working: &events::Working, o: &ChannelOutbound) {
    if o.reply.is_some() {
        REPLY_IDS.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    if o.partial {
        return;
    }
    match (o.in_reply_to.as_deref(), &o.reply) {
        (Some(answers), _) => working.replied(&o.to, Some(answers)),
        (None, _) if group::in_group(&o.to) => {}
        (None, Some(_)) => working.replied(&o.to, None),
        (None, None) if !REPLY_IDS.load(std::sync::atomic::Ordering::Relaxed) => {
            working.replied(&o.to, None);
        }
        (None, None) => {}
    }
}

/// Where replies go: each chat's inbox, and its worker.
struct Chats {
    out: Out,
    delivered: Arc<lanting_ws::Delivered>,
    inboxes: Inboxes,
}

impl Chats {
    fn new(out: Out, delivered: Arc<lanting_ws::Delivered>) -> Self {
        Self {
            out,
            delivered,
            inboxes: Inboxes::default(),
        }
    }

    /// Hand `o` to its chat's worker, without waiting; one sent before a
    /// restart (the gateway replays from an earlier reply of a slower chat)
    /// is not delivered again.
    fn outbound(&self, o: ChannelOutbound) {
        if self.delivered.delivered_already(o.seq) {
            self.delivered.mark(o.seq);
            return;
        }
        self.delivered.handed(o.seq);
        let seq = o.seq;
        let mut map = inboxes(&self.inboxes);
        let inbox = map.entry(o.to.clone()).or_insert_with(|| {
            let inbox = Arc::new(Inbox::default());
            tokio::spawn(chat_worker(
                self.out.clone(),
                o.to.clone(),
                Arc::clone(&inbox),
                Arc::clone(&self.inboxes),
                Arc::clone(&self.delivered),
            ));
            inbox
        });
        let kept = inbox.outbound(o);
        drop(map);
        // Left out: it is not to be delivered after a restart either.
        if !kept {
            self.delivered.mark(seq);
        }
    }

    /// Hand `w` to its chat's worker, in the place of the reply's earlier
    /// frame it has not taken yet.
    fn writing(&self, w: types::ChannelWriting) {
        REPLY_IDS.store(true, std::sync::atomic::Ordering::Relaxed);
        self.out.working.being_written(&w.to);
        let mut map = inboxes(&self.inboxes);
        let inbox = map.entry(w.to.clone()).or_insert_with(|| {
            let inbox = Arc::new(Inbox::default());
            tokio::spawn(chat_worker(
                self.out.clone(),
                w.to.clone(),
                Arc::clone(&inbox),
                Arc::clone(&self.inboxes),
                Arc::clone(&self.delivered),
            ));
            inbox
        });
        inbox.writing(w);
    }
}

/// Who an outbound `to` names, as Lark's `receive_id_type` and id: a
/// sender's `union_id` (`on_`) or, from an older gateway or a reply kept
/// from before, its `open_id` (`ou_`); a chat (`oc_`); a thread (`omt_`),
/// as [`lark::THREAD`] and the message what goes to it replies to.
pub(crate) fn recipient(to: &str) -> Option<(&'static str, String)> {
    let id = to.strip_prefix(events::PREFIX)?;
    let kind = if id.starts_with("on_") {
        "union_id"
    } else if id.starts_with("ou_") {
        "open_id"
    } else if id.starts_with("oc_") {
        "chat_id"
    } else if id.starts_with("omt_") {
        return group::thread(id).map(|t| {
            if t.gone {
                ("chat_id", t.chat)
            } else {
                (lark::THREAD, t.anchor)
            }
        });
    } else {
        return None;
    };
    Some((kind, id.to_string()))
}

/// Where a reply's messages go: the first as a reply to the message it
/// answers, when that is a message (an item of the bot's menu is none), the
/// rest to its recipient.
struct Target<'a> {
    reply_to: Option<&'a str>,
    to: Option<(&'static str, String)>,
    /// The recipient as the gateway names it, which presses must come from.
    named: &'a str,
}

impl<'a> Target<'a> {
    fn of(o: &'a ChannelOutbound) -> Self {
        Self {
            reply_to: o.in_reply_to.as_deref().filter(|id| id.starts_with("om_")),
            to: recipient(&o.to),
            named: &o.to,
        }
    }

    /// Send one message, of `msg_type` and its `content` JSON.
    async fn send(&mut self, lark: &LarkClient, msg_type: &str, content: &Value) -> Result<Sent> {
        let content = content.to_string();
        let sent = match (self.reply_to, &self.to) {
            (Some(_), _) | (None, Some(_)) => {
                let to = self
                    .to
                    .as_ref()
                    .map_or(("", ""), |(k, id)| (*k, id.as_str()));
                lark.post_message(self.reply_to, to, msg_type, &content, true)
                    .await?
            }
            (None, None) => {
                bail!(
                    "outbound has no in_reply_to and a `to` naming no Lark user, chat or thread it knows; cannot route"
                )
            }
        };
        // The rest go to the recipient, when it can be named.
        if self.to.is_some() {
            self.reply_to = None;
        }
        Ok(sent)
    }
}

/// Whether Lark answered and refused a message, as for a card it does not
/// take: one sent again some other way does not come twice.
fn refused(e: &anyhow::Error) -> bool {
    e.downcast_ref::<lark::Refused>().is_some()
}

/// Deliver one reply: text as cards (with the gateway's buttons under the
/// last), a question of several answers as a card with a menu, and a file
/// fetched from the gateway and sent as an image or a file, its caption in
/// a card after it. Audio, locations and contacts go as text markers.
async fn deliver_outbound(out: &Out, o: &ChannelOutbound) -> Result<()> {
    let mut target = Target::of(o);
    let text = match &o.content {
        ChannelMessageContent::Text { text } => text.clone(),
        ChannelMessageContent::Image { url, caption } => {
            match out.gateway.fetch(url).await {
                Ok(bytes) => match send_file(out, &mut target, bytes, "image").await {
                    Ok(()) => caption.clone().unwrap_or_default(),
                    Err(e) => {
                        warn!(error = %format!("{e:#}"), "lark could not take an image");
                        "(An image could not be delivered.)".to_string()
                    }
                },
                // An address of the agent's own: the adapter fetches only the
                // gateway's files.
                Err(_) => match caption {
                    Some(c) => format!("[image: {url}]\n{c}"),
                    None => format!("[image: {url}]"),
                },
            }
        }
        ChannelMessageContent::File {
            url,
            filename,
            caption,
        } => match out.gateway.fetch(url).await {
            Ok(bytes) => match send_file(out, &mut target, bytes, filename).await {
                Ok(()) => caption.clone().unwrap_or_default(),
                Err(e) => {
                    warn!(filename, error = %format!("{e:#}"), "lark could not take a file");
                    format!("(A file, {filename}, could not be delivered.)")
                }
            },
            Err(e) => {
                warn!(filename, error = %format!("{e:#}"), "could not fetch a file the agent sent");
                format!("(A file, {filename}, could not be delivered.)")
            }
        },
        ChannelMessageContent::Audio {
            transcript,
            duration_seconds,
            ..
        } => match duration_seconds {
            Some(d) => format!("[voice, {d}s] {transcript}"),
            None => format!("[voice] {transcript}"),
        },
        ChannelMessageContent::Location {
            latitude,
            longitude,
            name,
            ..
        } => {
            let label = name.clone().unwrap_or_default();
            let coords = format!("{latitude:.6},{longitude:.6}");
            if label.is_empty() {
                format!("[location: {coords}]")
            } else {
                format!("[location: {coords} ({label})]")
            }
        }
        ChannelMessageContent::Contact {
            display_name,
            phone_number,
            ..
        } => match phone_number {
            Some(ph) => format!("[contact: {display_name} {ph}]"),
            None => format!("[contact: {display_name}]"),
        },
    };
    // A question of several answers: its text with a menu; its text alone,
    // which says how to answer by typing, when Lark refuses the card.
    if let Some(poll) = &o.poll {
        let markdown = if text.trim().is_empty() {
            poll.question.clone()
        } else {
            text.clone()
        };
        if markdown.chars().count() <= card::PART_CHARS
            && let Some(question) = card::question_card(&markdown, poll, target.named)
        {
            match target.send(&out.lark, "interactive", &question).await {
                Ok(sent) => {
                    note_card(out, &sent, &markdown);
                    return Ok(());
                }
                Err(e) if refused(&e) => {
                    warn!(error = %format!("{e:#}"), "lark refused a question's card; sending its text");
                }
                Err(e) => return Err(e),
            }
        }
    }
    // The end of a reply whose parts were all sent already says nothing
    // more (lanting issue #212): it only ends the turn.
    if text.trim().is_empty() && o.buttons.is_empty() {
        return Ok(());
    }
    send_text(out, &mut target, &text, &o.buttons).await
}

/// Send `markdown` as cards, as many as it takes, the buttons under the
/// last. A card Lark refuses goes as plain text, without buttons: the text
/// says how to answer by typing.
async fn send_text(
    out: &Out,
    target: &mut Target<'_>,
    markdown: &str,
    buttons: &[Vec<types::Button>],
) -> Result<()> {
    let mut parts = card::split(markdown);
    if parts.is_empty() {
        parts.push(String::new());
    }
    let last = parts.len() - 1;
    for (i, part) in parts.iter().enumerate() {
        let under = if i == last { buttons } else { &[] };
        let shown = card::text_card(part, under, target.named);
        match target.send(&out.lark, "interactive", &shown).await {
            Ok(sent) => {
                if !under.is_empty() {
                    note_card(out, &sent, part);
                }
            }
            Err(e) if refused(&e) => {
                warn!(error = %format!("{e:#}"), "lark refused a card; sending it as rich text");
                match target.send(&out.lark, "post", &card::post(part)).await {
                    Err(e) if refused(&e) => {
                        warn!(error = %format!("{e:#}"), "lark refused the rich text; sending its text as it is");
                        let plain = json!({ "text": card::plain(part) });
                        target.send(&out.lark, "text", &plain).await?;
                    }
                    other => {
                        other?;
                    }
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// A card with buttons or a question was sent: kept, to show it without
/// them once pressed.
fn note_card(out: &Out, sent: &Sent, markdown: &str) {
    out.cards
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .note(&sent.message_id, markdown);
}

/// The largest image Lark takes as one.
const IMAGE_MAX_BYTES: usize = 10 * 1024 * 1024;
/// The largest file Lark takes.
const FILE_MAX_BYTES: usize = 30 * 1024 * 1024;

/// Send `bytes`, a file the agent sent named `filename`: as an image Lark
/// shows when its bytes are one (PNG, JPEG, GIF, WebP, at most 10 MB), an
/// Ogg Opus as a voice message, an MP4 as a video, else, or when Lark
/// refuses it as one, as a file.
async fn send_file(
    out: &Out,
    target: &mut Target<'_>,
    bytes: Vec<u8>,
    filename: &str,
) -> Result<()> {
    if events::image_type(&bytes).is_some() && bytes.len() <= IMAGE_MAX_BYTES {
        let shown = match out.lark.upload_image(bytes.clone()).await {
            Ok(image_key) => {
                target
                    .send(&out.lark, "image", &json!({ "image_key": image_key }))
                    .await
            }
            Err(e) => Err(e),
        };
        match shown {
            Ok(_) => return Ok(()),
            Err(e) if refused(&e) || format!("{e:#}").contains("image upload failed") => {
                warn!(filename, error = %format!("{e:#}"), "lark refused an image; sending it as a file");
            }
            Err(e) => return Err(e),
        }
    }
    if bytes.len() > FILE_MAX_BYTES {
        bail!("the file is larger than Lark's 30 MB");
    }
    let name = if filename.contains('.') || events::image_type(&bytes).is_none() {
        filename.to_string()
    } else {
        format!(
            "{filename}.{}",
            events::image_type(&bytes).map_or("bin", |(e, _)| e)
        )
    };
    let mut kind = file_type(&name);
    let voice = opus_duration(&bytes);
    if voice.is_some() {
        kind = "opus";
    }
    // Lark sends a file it took as an MP4 only as a video (230055 as a
    // file), and one it took as Opus only as a voice message; one it does
    // not take as such goes as a file.
    if let Some(msg_type) = match kind {
        "mp4" => Some("media"),
        "opus" => Some("audio"),
        _ => None,
    } {
        let sent = match out
            .lark
            .upload_file(bytes.clone(), &name, kind, voice)
            .await
        {
            Ok(file_key) => {
                target
                    .send(&out.lark, msg_type, &json!({ "file_key": file_key }))
                    .await
            }
            Err(e) => Err(e),
        };
        match sent {
            Ok(_) => return Ok(()),
            Err(e) if refused(&e) || format!("{e:#}").contains("file upload failed") => {
                warn!(filename, msg_type, error = %format!("{e:#}"), "lark refused a video or a voice message; sending it as a file");
            }
            Err(e) => return Err(e),
        }
        kind = "stream";
    }
    let file_key = out
        .lark
        .upload_file(bytes, &name, kind, None)
        .await
        .context("upload file to Lark")?;
    target
        .send(&out.lark, "file", &json!({ "file_key": file_key }))
        .await?;
    Ok(())
}

/// How long the Ogg Opus audio `bytes` lasts, in milliseconds: none when
/// it is not Ogg Opus. Its last page's granule position, at 48 kHz, less
/// the samples its header says to skip; 0 when that is not known.
fn opus_duration(bytes: &[u8]) -> Option<u64> {
    let segments = usize::from(*bytes.get(26)?);
    let head = bytes.get(27 + segments..)?;
    if !bytes.starts_with(b"OggS") || !head.starts_with(b"OpusHead") {
        return None;
    }
    let skip = u64::from(u16::from_le_bytes([*head.get(10)?, *head.get(11)?]));
    // The last page: an `OggS` that starts a page ending where the bytes
    // do, not one in the audio.
    let last = (0..bytes.len().saturating_sub(26)).rev().find(|&at| {
        let segments = usize::from(bytes[at + 26]);
        bytes[at..].starts_with(b"OggS")
            && bytes[at + 4] == 0
            && bytes.get(at + 27..at + 27 + segments).is_some_and(|table| {
                at + 27 + segments + table.iter().map(|&s| usize::from(s)).sum::<usize>()
                    == bytes.len()
            })
    })?;
    let granule = bytes
        .get(last + 6..last + 14)
        .and_then(|g| <[u8; 8]>::try_from(g).ok())
        .map_or(u64::MAX, u64::from_le_bytes);
    Some(if granule == u64::MAX {
        0
    } else {
        granule.saturating_sub(skip) / 48
    })
}

/// Lark's `file_type` for a file named `name`. An Opus file that is not
/// Ogg Opus goes as any other: one taken as `opus` is sent only as a voice
/// message.
fn file_type(name: &str) -> &'static str {
    let extension = name
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match extension.as_str() {
        "mp4" => "mp4",
        "pdf" => "pdf",
        "doc" | "docx" => "doc",
        "xls" | "xlsx" => "xls",
        "ppt" | "pptx" => "ppt",
        _ => "stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An Ogg page: its granule position and one packet.
    fn ogg_page(granule: u64, packet: &[u8]) -> Vec<u8> {
        let mut page = b"OggS\0\0".to_vec();
        page.extend_from_slice(&granule.to_le_bytes());
        page.extend_from_slice(&[0; 12]);
        page.push(1);
        page.push(u8::try_from(packet.len()).unwrap_or(255));
        page.extend_from_slice(packet);
        page
    }

    #[test]
    fn ogg_opus_is_a_voice_message_of_its_length() {
        let mut head = b"OpusHead\x01\x01".to_vec();
        head.extend_from_slice(&312u16.to_le_bytes());
        head.extend_from_slice(&[0; 7]);
        let mut ogg = ogg_page(0, &head);
        ogg.extend(ogg_page(0, b"OpusTags"));
        ogg.extend(ogg_page(48_000 * 3 + 312, b"audio with OggS\0\0 in it"));
        assert_eq!(opus_duration(&ogg), Some(3000));
        let mut vorbis = ogg_page(0, b"\x01vorbis");
        vorbis.extend(ogg_page(48_000, b"audio"));
        assert_eq!(opus_duration(&vorbis), None);
        assert_eq!(opus_duration(b"OggS"), None);
        assert_eq!(
            opus_duration(b"not audio at all, but long enough to have a header"),
            None
        );
    }

    fn outbound(seq: u64, to: &str, text: &str) -> ChannelOutbound {
        ChannelOutbound {
            seq,
            account_id: "bot".into(),
            to: to.into(),
            in_reply_to: None,
            content: ChannelMessageContent::Text { text: text.into() },
            buttons: Vec::new(),
            poll: None,
            partial: false,
            reply: None,
        }
    }

    fn out() -> Out {
        // Lark is not there: each delivery fails.
        let lark = LarkClient::unauthenticated("http://127.0.0.1:9".into(), "a".into(), "s".into())
            .unwrap();
        Out {
            gateway: gateway::Gateway::new("ws://127.0.0.1:9", "t", "lark", "bot").unwrap(),
            working: events::Working::new(Arc::clone(&lark)),
            cards: Arc::default(),
            lark,
        }
    }

    #[test]
    fn a_reply_goes_to_the_id_its_to_names() {
        let to = |kind: &'static str, id: &str| Some((kind, id.to_string()));
        assert_eq!(recipient("lark:on_1"), to("union_id", "on_1"));
        assert_eq!(recipient("lark:ou_1"), to("open_id", "ou_1"));
        assert_eq!(recipient("lark:oc_1"), to("chat_id", "oc_1"));
        // A thread takes replies to its first message; one not seen, none.
        group::note_thread("omt_r1", "oc_1", "om_first");
        assert_eq!(recipient("lark:omt_r1"), to(lark::THREAD, "om_first"));
        assert_eq!(recipient("lark:omt_other"), None);
        // One whose first message is gone: its group.
        group::note_thread("omt_r2", "oc_2", "om_first2");
        let _ = group::thread_gone("om_first2");
        assert_eq!(recipient("lark:omt_r2"), to("chat_id", "oc_2"));
        assert_eq!(recipient("lark:x"), None);
        assert_eq!(recipient("tg:1"), None);
        // A reply to an item of the bot's menu, which is no message, goes
        // to the person.
        let mut o = outbound(1, "lark:on_1", "x");
        o.in_reply_to = Some("menu:ev_1".into());
        assert_eq!(Target::of(&o).reply_to, None);
        o.in_reply_to = Some("om_1".into());
        assert_eq!(Target::of(&o).reply_to, Some("om_1"));
    }

    #[test]
    fn the_build_says_it_runs_in_managed_mode() {
        assert_eq!(capabilities().to_string(), r#"{"managed":1}"#);
        let cli = Cli::try_parse_from(["lanting-channel-lark", "--capabilities"]).unwrap();
        assert!(cli.capabilities);
        let cli = Cli::try_parse_from(["lanting-channel-lark", "--config", "c.toml"]).unwrap();
        assert_eq!(cli.config, Some(PathBuf::from("c.toml")));
    }

    #[test]
    fn a_file_goes_as_lark_s_kind_of_it() {
        assert_eq!(file_type("report.PDF"), "pdf");
        assert_eq!(file_type("a.docx"), "doc");
        assert_eq!(file_type("sheet.xlsx"), "xls");
        assert_eq!(file_type("talk.opus"), "stream");
        assert_eq!(file_type("clip.MP4"), "mp4");
        assert_eq!(file_type("archive.tar.gz"), "stream");
        assert_eq!(file_type("noextension"), "stream");
    }

    #[test]
    fn a_chat_inbox_keeps_the_order_and_leaves_out_the_newest_past_its_cap() {
        let inbox = Inbox::default();
        for seq in 0..CHAT_OUTBOUNDS as u64 {
            assert!(inbox.outbound(outbound(seq, "lark:on_1", "x")));
        }
        assert!(!inbox.outbound(outbound(9999, "lark:on_1", "x")));
        let seq = |job: Option<Job>| match job {
            Some(Job::Outbound(o)) => Some(o.seq),
            _ => None,
        };
        assert_eq!(seq(inbox.take()), Some(0));
        assert_eq!(seq(inbox.take()), Some(1));
        while inbox.take().is_some() {}
        assert!(inbox.is_empty());
        assert!(!inbox.pending().full, "the backlog is over");
    }

    fn writing(reply: &str, text: &str, alive: bool) -> types::ChannelWriting {
        types::ChannelWriting {
            account_id: "bot".into(),
            to: "lark:on_1".into(),
            in_reply_to: None,
            reply: reply.into(),
            text: text.into(),
            buttons: Vec::new(),
            waiting: false,
            alive,
        }
    }

    #[test]
    fn a_chat_inbox_keeps_the_order_and_only_the_latest_text_of_a_call() {
        let inbox = Inbox::default();
        inbox.writing(writing("r1", "He", false));
        inbox.writing(writing("r1", "Hello", false));
        // One that only says it is alive leaves the text to show.
        inbox.writing(writing("r1", "", true));
        let mut part = outbound(1, "lark:on_1", "Hello there");
        part.reply = Some("r1".into());
        part.partial = true;
        assert!(inbox.outbound(part));
        // After the part, the next call's frames are its own.
        inbox.writing(writing("r1", "And", false));
        match inbox.take() {
            Some(Job::Writing(w)) => assert_eq!(w.text, "Hello"),
            _ => panic!("the latest text first"),
        }
        assert!(matches!(inbox.take(), Some(Job::Outbound(o)) if o.partial));
        match inbox.take() {
            Some(Job::Writing(w)) => assert_eq!(w.text, "And"),
            _ => panic!("the next call's text"),
        }
        assert!(inbox.take().is_none());
    }

    #[tokio::test]
    async fn a_reaction_comes_off_by_what_a_reply_answers() {
        let out = out();
        let working = &out.working;
        for m in ["om_1", "om_2"] {
            working.start("lark:on_1", m, m);
        }
        // A scheduled report, from a gateway that gives reply ids: none.
        let mut end = outbound(1, "lark:on_1", "x");
        end.reply = Some("r1".into());
        let mut part = end.clone();
        part.partial = true;
        answered(working, &part);
        answered(working, &outbound(2, "lark:on_1", "report"));
        assert_eq!(
            working.waiting("lark:on_1").len(),
            2,
            "a part and a report take none"
        );
        // The end of a turn: the oldest; a gateway notice: the one it names.
        answered(working, &end);
        assert_eq!(working.waiting("lark:on_1"), ["om_2"]);
        let mut notice = outbound(3, "lark:on_1", "Connected");
        notice.in_reply_to = Some("om_2".into());
        answered(working, &notice);
        assert_eq!(working.waiting("lark:on_1"), Vec::<String>::new());
    }

    #[tokio::test]
    async fn replies_are_marked_delivered_in_their_chat_s_order() {
        let d = std::env::temp_dir().join(format!("lanting-lark-workers-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let path = lanting_ws::Delivered::file_in(&d, "bot");
        let delivered = Arc::new(lanting_ws::Delivered::load(Some(path.clone()), "bot"));
        let chats = Chats::new(out(), Arc::clone(&delivered));
        for (seq, to) in [(1, "lark:on_1"), (2, "lark:on_2"), (3, "lark:on_1")] {
            delivered.got(seq);
            chats.outbound(outbound(seq, to, "hi"));
        }
        assert_eq!(inboxes(&chats.inboxes).len(), 2, "a worker per chat");
        for _ in 0..200 {
            if lanting_ws::Delivered::load(Some(path.clone()), "bot").since() == Some(3) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            lanting_ws::Delivered::load(Some(path.clone()), "bot").since(),
            Some(3)
        );
        // A reply replayed after a restart that was delivered is not again.
        let again = lanting_ws::Delivered::load(Some(path), "bot");
        assert!(!again.delivered_already(4));
        let _ = std::fs::remove_dir_all(&d);
    }
}
