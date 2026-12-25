# lanting-channel-lark

Lanting was called Havn up to its release 0.3.8, and this repository was `havn-channel-lark`. This release works with Lanting 0.4.0 and later; the gateway versions this README names before 0.4.0 are Havn's.

A [Lanting](https://github.com/amplimit/lanting) channel adapter for **Lark / Feishu**. It bridges the Lark IM API and Lanting's `/api/v1/channel` WebSocket protocol (spec §3), so a Lanting agent can chat with users over a Lark bot. Runs as a small daemon outside Lanting's trust zone — Lanting never sees your Lark credentials.

Sibling of [lanting-channel-telegram](https://github.com/amplimit/lanting-channel-telegram); shares the same lanting-side wire types and WS client.

## How it works

```
Lark user ──long connection (or webhook)──▶ lanting-channel-lark ──WS /api/v1/channel──▶ lanting gateway ──▶ agent
Lark user ◀──IM send/reply──────────────── lanting-channel-lark ◀──WS outbound──────── lanting gateway ◀──┘
```

- **Inbound** comes over Lark's **long connection** (`events = "long_connection"`, the default for a config that does not set up a webhook): the daemon opens a WebSocket to Lark (Feishu's 长连接, the event subscription Lark's own SDKs use) and gets the app's events on it, so it needs no public address, domain or certificate. It asks `<lark_base_url>/callback/ws/endpoint` for a fresh address each time it connects, pings as often as Lark asks (every 2 minutes unless Lark says otherwise), answers each event at once, and connects again whenever the connection drops or goes quiet for two pings: the first time after a random wait of up to 30 seconds (or what Lark says), then every 2 minutes (or what Lark says), without end; while Lark refuses the app (a wrong id or secret), the wait doubles each time, up to 30 minutes; a handshake not answered within 45 seconds is given up and tried again the same way. Lark gives each event to one of the clients connected for the app, so run one daemon for an app: two would each get some of its events. An event Lark cuts in parts is put together, up to 64 parts and 4 MB; a larger one is dropped. With `events = "webhook"`, Lark sends the events as HTTP requests instead: the daemon serves `POST /webhook` on `webhook_listen` (default `0.0.0.0:8090`), which you point Lark's "Request URL" at. A config without `events` that sets `verification_token` or `webhook_listen`, as every config of this adapter did before the long connection, stays on the webhook; the log says which way events come, and why. The webhook answers Lark's `url_verification` challenge and refuses events whose Verification Token does not match. With an Encrypt Key, a request that carries Lark's signature (`X-Lark-Signature`) is checked before anything else is read of it and refused when the signature does not match or its timestamp is more than 5 minutes from the daemon's clock, so a request seen on the way cannot be sent again later; an event without a signature is refused. Either way an encrypted event is decrypted with `encrypt_key`.
- **Each event once.** Lark sends an event again when it got no answer in time; the daemon remembers the last 4096 events (`event_id`) and messages (`message_id`) it took and drops one it took before, so a retry makes no second turn. They are remembered while the daemon runs: an event Lark sends again across a restart of the daemon is taken again. A chat's messages go to the gateway in the order they came, one at a time (64 may wait; past that, Lark is answered that a new one was not taken, and sends it again later, when it can come after messages sent after it; Lark sends an event again only a few times, so one whose chat still has no room by then is lost, with a warning in the log), so a voice message being transcribed is not overtaken by the text after it. What goes to the gateway with each message is Lark's event without its Verification Token and tenant key.
- **Outbound** drains the gateway WS and calls Lark's IM send/reply API. A background task keeps the `tenant_access_token` fresh (Lark tokens expire every 2h). An empty end of a reply sends nothing. When Lark says to slow down (HTTP 429, or its codes 99991400 and 230020: Lark takes 5 messages a second to one user or group), the message is sent again after the seconds Lark asks for (`x-ogw-ratelimit-reset`, else 1, 2, 4 and 8 seconds), at most 30 seconds a time and 4 times; the wait holds up that chat only. A send, a reply or a card's update that fails on the way (no answer, or HTTP 5xx) is made again twice, after half a second and after a second, with the same `uuid`, which Lark sends once; those made while a reply is still being written are not. When Lark refuses one made again, the message is not sent again in another form (a card as text, a video as a file), as the first may have been sent.
- **Replies missed while disconnected.** When the daemon reconnects to the gateway, after the gateway or the daemon restarted or the connection dropped, it gets the replies sent meanwhile that the gateway kept (the last 5 minutes), in order, before any new one. It keeps the last reply it delivered in `<account_id>.state.json` in the unit's `StateDirectory` (or next to the config file, or at `--state`), so a restart resumes too. Each chat's replies are delivered in order, by a worker of the chat's own, so a chat Lark is slow to take holds up no other; a restart resumes from the earliest reply not delivered yet, and does not deliver again those after it that were. A reply is delivered twice only if the daemon stops between sending it and keeping it.

Lark (`https://open.larksuite.com`) and Feishu (`https://open.feishu.cn`) speak the same API, the long connection included; `lark_base_url` picks one.

## Sender ids

A sender is `lark:<union_id>`: the same person in every app of the same developer, which for apps made in your tenant (custom apps) is every custom app of the tenant. So a Lark account connected to a Lanting account through one of your bots is that Lanting user on all of them (see [Connecting a chat account](https://github.com/amplimit/lanting#connecting-a-chat-account)), and `allow_from` and `admins` take `lark:on_...` ids. A message from someone Lark gives no `union_id` for goes by their `open_id` (`lark:ou_...`), which is per app.

Each message also names the sender's `open_id`, the id this adapter gave before. A gateway of 0.2.17 or later notes it, for the account, as an id the sender went by, and keeps what it had under it: the `open_id`'s admission counts for the `union_id` both ways, so their chats from before, scheduled tasks and replies on their way still reach them, and an `open_id` in `allow_from` or `admins` still matches (the gateway's log says to replace it). Only the connection to a Lanting account moves to the `union_id`, once the bot the message came through knows the `open_id`; then their chats from before are listed under **in chat apps** with the new ones. Their next message starts a new chat. See [Connecting a chat account](https://github.com/amplimit/lanting#connecting-a-chat-account).

The daemon waits for the gateway's first frame on each connection, which says whether it takes these ids. With an older gateway, senders go by their `open_id` as before, and links are per app. Once a gateway took them, the state file says so (`"aliases": true`), and the daemon gives `union_id`s from then on, even to an older gateway, as a connection that moved is under the `union_id`. Going back:

- **To an adapter that gives `open_id`s** (this one with `"aliases": true` taken out of the state file while it is stopped, or one before it): the gateway finds their admissions and chats under the `open_id`s, where they were, but a connection that moved is under the `union_id`: connect again (**chat apps** > **connect**).
- **To a gateway before 0.2.17**: it cannot open the database 0.2.17 migrated, so it means the backup taken before the update (`lanting restore`), which has no `union_id`s. Give `open_id`s again as above first, or the senders come to it as people it does not know.

## Setup

### 1. Lark Developer Console

1. Create a **custom app**; note the **App ID** and **App Secret**.
2. **Permissions**: grant `im:message.p2p_msg:readonly` (private messages to the bot), `im:message` (download the images and files people send, and read a message replied to or forwarded, among others), `im:message:send_as_bot` (send messages), `im:resource` (upload images and files) and `im:message.reactions:write_only` (the `Typing` reaction; `im:message` covers it too). `im:message` also lets the bot update its cards and take them down. For replies shown as they are written, also grant `cardkit:card:write` (make and update card entities); without it, a reply being written is not shown, its end goes as rich text, and the log says to grant it. For groups (see "Groups" below), also grant `im:message.group_at_msg:readonly` (messages that mention the bot), `im:chat:readonly` (the names of a group and of its members) and, for every message of a group, `im:message.group_msg`. Add a bot to the app.
3. **Events & Callbacks**:
   - Subscribe to the events **`im.message.receive_v1`** and **`application.bot.menu_v6`** (the bot's menu). For groups, also subscribe to **`im.chat.member.bot.added_v1`**, **`im.chat.member.bot.deleted_v1`** and **`im.chat.disbanded_v1`**. Subscribe as well to the callback **`card.action.trigger`** (presses on the bot's cards), on the **Callback Configuration** tab (回调配置), not among the events, where it brings no presses: by the long connection, or at the same Request URL, as the events.
   - **Long connection** (the default): choose **Receive events through persistent connection** (使用长连接接收事件). Lark checks that a client is connected when you save it, so start the daemon first (step 3).
   - **Webhook** (`events = "webhook"`): set **Request URL** to `https://<your-public-host>/webhook` (reverse-proxy it to this daemon's `webhook_listen`), and copy the **Verification Token** and (recommended) set and copy an **Encrypt Key**. The URL must be reachable from Lark's servers: put it behind your reverse proxy / TLS, the same way you front the Lanting gateway. Lark checks the URL when you save it, so start the daemon with the token and the key first (step 3).
4. **The bot's menu** (optional): under the bot's features, add menu items that send an event, each with a command's name as its event key (`new`, `stop`, `retry`, `model`, ...; the daemon's log lists the gateway's when it connects). Choosing one sends that command, as `/new` typed. Lark has no API for a bot's menu, so it is set up here.
5. Create a version of the app and publish it for your tenant (the tenant's administrator approves it). Permissions, events and callbacks changed later take effect once a new version is published.

### 2. Lanting side

In Lanting's `config.toml` (`~/.config/lanting/config.toml` of the user the gateway runs as, or `$LANTING_CONFIG`):

```toml
[[channels.lark.accounts]]
id = "acme-lark-bot"
adapter_token_ref = "secret:channel:lark:acme-lark-bot"

[[bindings]]
channel = "lark"
account_id = "acme-lark-bot"
agent_id = "<your-agent-uuid>"
```

Store the adapter token in Lanting's credential store (it's compared at WS upgrade):

```bash
lanting credential add channel:lark <a-long-random-string> --name acme-lark-bot
```

Editing `[[channels]]` / `[[bindings]]` is **restart-class** — run `lanting gateway restart` to apply (spec §8.4).

Who the bot answers is set on the account as for any channel (`dm_policy`, `allow_from`, invite codes; see [Channel Adapters](https://github.com/amplimit/lanting#channel-adapters) in the Lanting README). Letting a Lark account talk to the bot does not tell Lanting whose it is: the gateway answers it as someone other than the agent's owner. For the account you use yourself, open the agent's settings page in the dashboard, **chat apps** > **connect**, and send the bot `/start` and the code it shows (`/start <code>`; a bare code is passed on to the agent when the bot already answers you); the bot replies "Connected to Lanting account <name>." Until then the bot treats you as someone else: the agent's shell, file and memory tools wait for your approval in the dashboard's web chat, nothing you say there changes its memory, and the admin commands (`/model`, ...) need your id in `admins`, and even then the calls that wait for the owner (shell, files, memory, MCP) are approved only from the web chat.

### 3. This daemon

```bash
VERSION=0.3.0
asset="lanting-channel-lark-$(uname -m)-unknown-linux-musl.tar.gz"
base="https://github.com/amplimit/lanting-channel-lark/releases/download/v$VERSION"
curl -fL -O "$base/$asset" -O "$base/$asset.sha256"
sha256sum -c "$asset.sha256"
tar -xzf "$asset"
sudo install -m 755 lanting-channel-lark /usr/local/bin/
cp config.example.toml config.toml   # then fill it in
lanting-channel-lark --config ./config.toml
```

Or build it from source: `cargo build --release --locked`, then run `target/release/lanting-channel-lark`.

The `adapter_token` in `config.toml` must equal the random string you gave `lanting credential add`.

Under systemd, give it a `StateDirectory`, where it keeps the last reply delivered:

```ini
# /etc/systemd/system/lanting-channel-lark.service
[Unit]
Description=Lanting channel adapter for Lark / Feishu
After=network.target lanting.service
Wants=lanting.service

[Service]
ExecStart=/usr/local/bin/lanting-channel-lark --config /etc/lanting-channel-lark/config.toml
Restart=always
RestartSec=5
User=lanting-lark
# Where it keeps the last reply delivered, to resume after a restart.
StateDirectory=lanting-channel-lark
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

## Managed mode

A gateway that keeps chat apps itself (Lanting issue [#519](https://github.com/amplimit/lanting/issues/519); see [Chat apps kept by the gateway](https://github.com/amplimit/lanting/blob/main/docs/en/channels.md#chat-apps-from-the-dashboard)) runs this daemon for each of its Lark chat apps, as `lanting-channel-lark@<id>.service`, and gives it the app's settings and secret: there is no config file, and steps 2 and 3 above are not needed. The operator installs the daemon with `sudo lanting channel install lark` and connects the chat app on the gateway; the Developer Console is set up as in step 1, with **Receive events through persistent connection**: in managed mode events come over the long connection only, and there is no webhook (nor Verification Token or Encrypt Key).

- **When.** Started without `--config` (nor `LANTING_LARK_CONFIG`) and with `LANTING_MANAGED=1` (or `true`, in any case; `0`, `false` or empty is not managed, and any other value stops the daemon at start). With a config file it runs from the file, as before, and says that `LANTING_MANAGED` is not taken.
- **Who it is, and where the gateway is**, from the environment the gateway writes: `LANTING_CHANNEL_ID`, `LANTING_ACCOUNT_ID`, `LANTING_ADAPTER_TOKEN`, and `LANTING_GATEWAY_SOCKET`, the gateway's Unix socket, which it connects to (its files go to the gateway over it too); `LANTING_GATEWAY`, the gateway's WebSocket URL, only when no socket is given. It asks for the settings on the upgrade (`managed=true`).
- **Nothing of Lark before the settings.** The daemon asks Lark for nothing until the gateway's first `settings`: `app_id` and `domain` (`lark`, `https://open.larksuite.com`, the default; or `feishu`, `https://open.feishu.cn`) of its settings, `app_secret` of its secrets. Then it gets a `tenant_access_token` and opens the long connection, as from a config file. While the app has no `app_id` or `app_secret`, or the gateway withheld the secret (it sends it only to the instance it runs, over its socket, else only over loopback or TLS), the daemon says so and waits for other settings. While Lark refuses the token, or cannot be reached, it asks again, every 5 seconds doubling up to 5 minutes, or every 5 minutes doubling up to 30 when Lark refused the app's id or secret.
- **What it tells the gateway** (`status`, with the revision of the settings it runs with): `connecting` while it gets the token and opens the long connection, and when it opens it again; `connected` once it is open; `auth_failed` when Lark refuses the app (its id or secret for a token, or the long connection: a wrong id or secret, the long connection not chosen, too many connections); `failed` for anything else (a setting or the secret missing or withheld, Lark not reachable). A token Lark refuses later, as the daemon keeps it fresh, is `auth_failed` until one comes. What goes wrong is said on one line, at most 500 characters, with the app's secret and the adapter token as `[secret]`, and a bearer token or what looks like a Lark access token as `[token]`; the gateway shows it on the chat app's page. It says its status again to each session as it opens.
- **Settings changed.** A `settings` of a greater revision with the same `app_id`, domain and `app_secret` is taken as it runs. One that changes them ends the daemon with exit status 75, and systemd (`Restart=always`) starts it again, when the gateway sends it the new settings as its session opens: Lark's client is shared by every chat's worker, the token's refresher and the long connection, and the replies delivered are kept, so the new process resumes from them. Run it under something that starts it again when it exits.
- **State.** The last reply delivered is kept in `<account_id>.state.json` in `STATE_DIRECTORY`, which the template unit sets (or at `--state`); without either it is not kept across a restart, and the log says so.
- **Where the gateway runs none** (it does not run as root, or not as the unit `lanting`), run the daemon yourself in managed mode with the environment above, `LANTING_GATEWAY` in place of `LANTING_GATEWAY_SOCKET`, and the adapter token the gateway shows with `POST /settings/chat-apps/lark/<id>/token?show_token=true`, on the gateway's host or behind a proxy that terminates TLS: the gateway does not send the secret otherwise.
- **The release says it can.** `lanting-channel-lark --capabilities` prints `{"managed":1}`, which `lanting channel install` reads. The release archives are signed with minisign (`<archive>.minisig`), which it checks.

## What it does

- **Private chats** (1:1, `p2p`) with the bot, and **groups** and their threads (see "Groups" below).
- **Text and rich text** (`post`, as Markdown with its links, code blocks and emoji; the images, videos and files in it, at most 10, as files), and **locations**, passed to the agent as such.
- **What a message replies to.** A message to the bot that replies to another goes to the agent after a line saying whose that message is (the bot's, the sender's own, or a group member's, by name) and what it says (at most 500 characters, quoted, as the sender's and not to be trusted). The message is asked of Lark (`im:message`); one Lark does not give is left out. In a thread, the thread's first message, which every message in it answers, is not named.
- **Forwarded chats** (`merge_forward`): the messages in one are asked of Lark and go to the agent oldest first, at most 50 of at most 2000 characters each, each with who wrote it (the bot, a member of the group by name, else "person 1", "person 2" in the order they first wrote), quoted; an image or a file in it is named, not fetched, and a forward in it is a line saying so.
- **Other messages** go as a line saying what they are: a card with its text (a card someone forwards), a group's or a person's card, an event, a video meeting, a task, a poll with its options, a folder, a red packet; one Lark adds later is named by its kind.
- **Files both ways.** An image, a file, a voice message or a video someone sends is downloaded from Lark (at most 25 MB) and saved in the agent's inbox by the gateway, which also reads the text of a PDF, Word document or spreadsheet, and transcribes a voice message (`voice.ogg`) when `[transcription]` is set in its config.toml (see [Voice messages](https://github.com/amplimit/lanting#voice-messages) in the Lanting README); the agent gets the message with its file, a voice message with a line saying how long it is. A file that cannot be passed on is named in the message, with what went wrong, so the agent can say so. A sticker, which Lark lets no bot download, is a line saying so. A file the agent sends is fetched from the gateway and posted as an image when its bytes are one Lark shows (PNG, JPEG, GIF or WebP, at most 10 MB; one Lark refuses goes as a file), an MP4 as a video, an Ogg Opus as a voice message of its length (one Lark does not take as such goes as a file), else as a file (Lark's `pdf`, `doc`, `xls` or `ppt` by its extension, else `stream`; at most 30 MB); its caption follows it as a card. An image at an address of the agent's own goes as `[image: <url>]`: the daemon fetches only the gateway's files.
- **Replies as cards.** The agent's Markdown is sent as a Lark card (JSON 2.0, `markdown`), which shows headings, bold, italic, strikethrough, links, inline code, code blocks with their language, lists, quotes and tables. Outside code, a `<` is written as `&#60;`, so tags such as `<at id=all>` show as written and mention no one, and an image becomes a link (a card shows only images uploaded to Lark). A long reply goes in several cards of at most 4000 characters (under Lark's 30 KB a message) and 4 tables (a card shows no more), cut at paragraph, line or word breaks or before a table, a code block cut in two closed and opened again. A card Lark refuses goes as rich text (`post`) in one `md` element, which Lark still shows as Markdown, and one Lark refuses as that as plain text, each with a zero-width space after each `<`.
- **Replies as they are written**, from a gateway of 0.2.15 or later. When the agent's reply has its first text, the daemon sends one card with it and a **Stop** button under it (until then the `Typing` reaction shows that a reply is coming, and a typed `/stop` works), and writes it out as the model writes, at most once a second (Lark takes 1000 changes of cards a minute of an app): the card is a card entity (Lark's CardKit) with its streaming mode on, whose text Lark writes out from what it showed, and its streaming ends with the reply. When its buttons change (the end, or a part that moves the button to the next card) its streaming is turned off and the card is made anew; Lark ends a card's streaming 10 minutes from its start, and the card is made anew each time after that (Lark takes 10 changes a second of a card); a reply longer than one card (4000 characters) goes on in the next, and the button moves to the last. The text the model writes before it uses a tool stays as a card of its own, keeping the button while the tool runs, and the reply goes on in a card below it. The finished reply takes the place of what was shown, and the button goes; what cannot be put in its cards (one recalled, Lark kept refusing) is sent in new cards (and then what was shown is made to show nothing, or to say that the reply goes on below when Lark refuses a card that shows nothing). An update Lark refuses for another reason than slowing down is tried again only once the text changes, or at the end. When Lark asks the bot to slow down, an update waits for the next one, and the finished reply waits as Lark asks (in its chat only). **Stop** does what `/stop` does, for the same people, and the text written so far stays, followed by `(stopped)`; the button stays until the reply ends, as the gateway decides who may stop it, and a person's presses within 5 seconds count once. One pressed after its reply ended stops nothing and says so. While the agent thinks, runs a tool or waits for an approval, the gateway says every minute that the reply is still being written; a reply that hears nothing for 3 minutes (the agent or the gateway went away) keeps what it showed and loses its button, and nothing was shown for one that never had text. The daemon does not recall its cards, as a bot's recall can show in the chat; a card no longer needed (a long reply whose text came out shorter) is updated to show nothing (or to say that the reply ends above, when Lark refuses that), and recalled only when that fails. A reply that ends with buttons or a question, or with a file, goes as such: what was shown of its call keeps its text and loses its button, and an end that says nothing more leaves what was shown; after a part that is one, the reply goes on below it. A card being written when the daemon stopped stays as it was. With an older gateway, replies come once written, as before.
- **Buttons.** Buttons the gateway puts under a message (such as **Approve** and **Deny** on a step waiting for approval, or the options of the agent's `ask_choice`) are buttons under its card, on the last of a long reply. A press goes to the gateway as if the person who pressed it had typed the button's command, with the same checks; it is answered at once, with the card shown again without its buttons, so it is pressed once. Only the person the card was sent to may press it: someone else, as in a forwarded copy, is told it is not theirs. A card sent to a group may be pressed by anyone in that group, and only there (see "Groups"). A press is taken on a card the daemon sent and remembers (the last 256), or in the person's private chat with the bot: a copy forwarded into a group and pressed there is not, so the agent's reply, which goes to the person in their private chat, never lands in a group. A card sent before a restart keeps its buttons, and its press is taken once the person's messages showed their chat; a second press is told it was answered. When the person's chat has as many messages waiting as it may (64), a press is told to try again, and the card keeps its buttons.
- **Questions of several answers** (the agent's `ask_choice` with several to choose) are a card with the question, a menu that takes several (at most 50 options; more go as text) and a **Send** button: sent, the choice goes to the gateway as the person's answer, as a press does; sent with none chosen, the person is asked to choose one.
- **The bot's menu.** An item of the menu set up on the Developer Console (see Setup) goes to the gateway as its command, typed by the person who chose it, in turn with their messages (once one showed their private chat; Lark names no chat for a menu item); the answer goes to them, in their private chat.
- **A `Typing` reaction** on each message from when it arrives until its reply is sent (a part of a reply with more to come leaves it on), and on a card pressed until the answer to the press. A reply that names the message it answers (the gateway's own answers, such as to a code) takes it off that message, and one that answers a message without a reaction (an item of the menu) takes none off. The agent's replies in a private chat name no message, so the end of each turn (a reply the gateway gave an id) takes it off the oldest message waiting there, and a message that ends no turn (a scheduled report, a notice) takes none; with an older gateway, which gives no ids, any reply takes the oldest. One that gets no reply loses it after 5 minutes. With a gateway that shows replies as they are written, a message whose conversation hears nothing being written for about a minute loses it sooner (within 2 minutes): no reply of the agent's is coming, as for `/new`, which the agent's runtime answers without naming the message. A typed `/stop` gets none, as it gets no reply of its own.
- **Long connection or webhook**, each event taken once, replies resumed after a reconnect or restart: see "How it works".

## Groups

Add the bot to a group, and let the group use it on the gateway. Use the account's `group_policy` in the gateway's config.toml (`off` by default), `allow_groups`, or the agent's settings page (see [Group chats](https://github.com/amplimit/lanting#group-chats) in the Lanting README). A group is `lark:` and its chat id (`lark:oc_...`); the daemon's log names it when the bot is added to a group.

Group messages go on only to a gateway that says it takes them: an older one would take them for private messages. Until the gateway says so (the first moment after the daemon connects), they are dropped.

Each group message goes to the gateway with the group, its name and the sender's name. Both names need `im:chat:readonly`; without it, neither is given, and the log says so once. A group Lark gives them not for another reason (the members of an external group) goes without them for 10 minutes, and the others keep theirs. The message also says whether it is to the bot:

- it mentions the bot (`@Acme`),
- it replies to one of the bot's messages,
- or it is one of the gateway's commands (`/new`).

The gateway answers only those, as a reply to the message it answers.

**What reaches the bot.** It depends on the app's permissions:

- **`im:message.group_at_msg:readonly`**: Lark gives the bot only the messages that mention it, so a reply to it or a command needs a mention too (`@Acme /new`).
- **`im:message.group_msg`** (a sensitive permission, which the tenant's administrator approves with the version that asks for it): the bot gets every message. (`im:message.group_bot_msg:readonly` gives only other bots' messages, which are not passed on.) Replies and commands need no mention, and the gateway keeps the other messages as context for the next message to the bot (the last 30).

The daemon asks Lark which permissions the tenant granted when it starts, when the bot is added to a group, and every half hour; what Lark says decides. Until Lark answers, a message that mentions neither the bot nor everyone shows that the bot gets every message, and only mentions are said to reach the bot. Each group message says what is known: whether the bot sees every message, and which messages to it reach it. With a gateway of 0.2.17 or later, the group's welcome names only what works, and the owner who lets the group in is told when only mentions reach the bot.

**Text.** The bot's mention is taken out of the text. Other mentions are written as `@` and the name, and a mention of everyone as `@all`. Nothing the bot sends mentions anyone: a `<at ...>` the agent writes shows as written (see "Replies as cards").

**Messages not to the bot** go on as their text, or as a line saying what they were (`[an image]`, `[a file: report.pdf]`; a rich text's files after its text). Their files are not fetched.

**Files.** Lark sends an image or a file as a message of its own, which cannot mention the bot (an image in a rich text that mentions the bot is to it). One sent in reply to one of the bot's messages is to the bot. It goes to the gateway for the group, which lets the group in instead of the sender.

**Threads.** A message in a thread (a topic of a topic group, or a thread of replies in a group) is in a conversation of its own (`lark:omt_...`), with its own chats, and the reply goes in the thread. Lark sends nothing to a thread itself, so what goes there replies to the thread's first message. The daemon keeps that message for the last 4096 threads it saw a message in, beside the state file (`<state>.threads`); a thread it never saw a message in cannot be sent to. When that first message was recalled (or the thread is gone), what goes to the thread goes to its group instead, after a line saying why, the first time. A mention in the group itself is answered in the group, as a reply to it, not in a thread.

**Replies shown as they are written** go to the group or the thread too, as a reply to the message they answer, with their **Stop** button.

**Cards and buttons in a group** may be pressed by anyone in that group, and only there: one pressed in another chat is not theirs. A press goes on as that person's message in the card's conversation, and the gateway decides what they may do:

- a Stop does what `/stop` does there;
- a step waiting for approval is asked of the agent's owner in their private chat, never in the group.

**The `Typing` reaction** shows on each message to the bot until the reply that answers it (every reply in a group names the message it answers), or for 5 minutes. With a gateway that shows replies as they are written, it comes off sooner when nothing is written in that conversation, as in a group that is turned away and not answered (see "A `Typing` reaction" above). A message not to the bot gets none.

**Bots' messages** (another bot's, the bot's own) are not passed on.

**The bot added or removed.** The daemon notes the bot being added to a group, with the group's name, and being removed from one, or the group being disbanded. When the bot leaves, the daemon forgets the group's threads.

**Voice messages are transcribed by the gateway now**, with `[transcription]` in its config.toml (see [Voice messages](https://github.com/amplimit/lanting#voice-messages)): the adapter's `openai_api_key`, `whisper_base_url` and `whisper_model` are ignored. A config that still has them loads, and the log says so; move the key to the gateway's `[transcription]`.

## License

Apache-2.0. Copyright 2025-2026 Amplimit.
