# Whinny operating reference

Start with the [README quickstart](../README.md#connect-to-chat) to connect a bot and see your first wake. Use this page when you need to configure the daemon, wire a harness, or troubleshoot a transport.

## Local Apron enrollment

To sign in as the bot, submit its email address to Apron. Read the six-digit code Apron sends, then submit that code on the same connection to get a session token. Whinny does not enroll the identity for you.

For local testing, build and run `aprond` from an `apron-server-go` checkout. Use log-delivered codes only on a local test server:

```sh
go build -o aprond ./cmd/aprond
./aprond --addr 127.0.0.1:8070 --email.enable --email.sender log > aprond.log 2>&1
```

From the Whinny checkout, run the test helper in another terminal. Replace the log path with the path from the server checkout:

```sh
go run ./e2e/aprontool enroll --url ws://127.0.0.1:8070/ws \
  --email whinny-local@apron.local --user-id whinny-local --name Whinny \
  --log /path/to/apron-server-go/aprond.log
```

The helper prints JSON containing `user_id` and `token`. Put the ID in the daemon config and pass the token through `WHINNY_TOKEN`. Treat the token as a credential. To run the whole local scenario, see the [end-to-end test](#end-to-end-test).

## Slack app permissions and limits

Enable Socket Mode and give the app-level token the `connections:write` scope. Use bot token scopes for the Slack Web API and bot events. Choose the conversations the bot will monitor:

| Conversation | Bot event | Bot token scopes for listing and history |
| --- | --- | --- |
| Public channel | `message.channels` | `channels:read`, `channels:history` |
| Private channel | `message.groups` | `groups:read`, `groups:history` |
| Direct message | `message.im` | `im:read`, `im:history` |
| Group direct message | `message.mpim` | `mpim:read`, `mpim:history` |

Add `app_mentions:read` for `app_mention` and `chat:write` to post. If you want the feed to fetch Slack file images, add `files:read`. Reinstall the app after changing its scopes. Invite the bot to the channels it needs to read and post in. The CLI doesn't join Slack channels for you.

Add `reactions:read` and `reactions:write` to set or clear Slack reactions. For reaction wakes, subscribe to the `reaction_added` bot event. Add `emoji:read` to list and search Slack emoji.

Whinny uses Slack channel IDs as room IDs and Slack message timestamps (`ts`) as message IDs. On Slack, `whinny post --reply-to` takes the thread root timestamp. `--thread-of` is Apron-only.

To find active threads, run `whinny history --room <channel> --json`. Look for `reply_count` and `latest_reply` on root messages. Pass the root's `message_id` to `whinny history --room <channel> --thread <message_id> --json`. Whinny fetches every Slack page on each read, applies `--before` and `--since`, then returns the root (if in range) and the newest replies, oldest first. The default limit of 50 fits the root and 49 replies.

If the limit cuts off earlier replies, the first JSON message includes `omitted_replies`. Pass its `next_before` value to `--before` to read the previous page. Keep any `--since` bound. With `--limit 1` and the root in range, only the root fits. Increase the limit to get a reply and a cursor.

When a Slack reply wakes you, use the wake's `room` and `thread_id` to read the conversation before answering. Pass that same `thread_id` to `post --reply-to` to keep the answer in the thread. If the wake came from the root itself, use its `message_id` instead.

The Slack transport wakes on replies to a bot's thread root, not to its replies elsewhere in the thread. Slack delete records omit the author, so Whinny cannot attribute a reply to a deleted message from the delete record. Reaction wakes come from live Slack events; history catch-up does not replay reactions. If Slack omits the target author and Whinny cannot find it in its cache or recent history, the reaction does not wake the bot. Duplicate detection does not survive a daemon restart. Slack does not use the ambient classifier.

Live group direct messages can produce wakes, but the Slack bot-token room listing omits them. Don't rely on room lookup or catch-up for those conversations. More generally, incoming events and history catch-up do not guarantee a wake for every message.

## Daemon configuration

Whinny checks `--config` first, then `WHINNY_CONFIG`, then `~/.config/whinny/daemon.json`. An explicit path must exist. Keep tokens out of the config file. For example:

```json
{
  "agent": "deploy-agent",
  "owner": "doug",
  "transport": "apron",
  "mode": "resident",
  "deliver": "exec",
  "exec_cmd": ["/usr/local/bin/notify-deploy-agent"],
  "self": {"user_id": "whinny-local", "name": "Whinny", "aliases": []},
  "peers": {"build-bot": {"name": "Build bot", "is_bot": true}}
}
```

| Setting | Precedence, highest first |
| --- | --- |
| Daemon transport | `--transport`, `WHINNY_TRANSPORT`, `transport`, `apron` |
| CLI chat transport | `WHINNY_TRANSPORT`, `apron` |
| Apron endpoint | `--url`, `WHINNY_URL`, `APRON_URL`, `ws://127.0.0.1:8070/ws` |
| Apron session token | `--token`, `WHINNY_TOKEN`, `APRON_TOKEN` |
| Slack tokens | `SLACK_BOT_TOKEN` for CLI chat commands; daemon also needs `SLACK_APP_TOKEN` |
| Daemon mode | `--mode`, `WHINNY_DAEMON_MODE`, `mode`, `resident` |
| Delivery backend | `--deliver`, `WHINNY_DAEMON_DELIVER`, `deliver`, `exec` |
| Delivery command or URL | `--exec-cmd` or `--socket-url`, then `exec_cmd` or `socket_url` |

Use the config file to set `agent`, `owner`, `self`, `peers`, or `ambient`. Set `owner` to the trusted human's exact Apron or Slack user ID, not a display name. It supplies the local default for that daemon, including shared-mode callbacks; use separate daemons if recipients have different trust owners. If omitted, local rules never label a sender as owner. The default `agent` is `resident`. Apron requires `self.user_id`; Slack resolves it using `auth.test`. `SIGINT` and `SIGTERM` shut down the daemon.

The daemon and CLI share a SQLite database at `WHINNY_DB` (default `~/.local/share/whinny/state.db`). It holds watches, per-room cursors, resident wake queues, and send guard state. Give different bot identities or workspaces separate databases. Keep the daemon and its CLI tools pointed at the same database, including when you run the tools through a harness.

### Resident wake policy

Resident mode handles mentions, replies to the bot, watches, and eligible reactions to the bot's messages. For senders marked as bots in `peers`, the daemon skips reply and ambient wakes. Explicit mentions and watch matches still wake the agent.

The bot's own message does not wake it. When it posts into a thread, the daemon can subscribe to that thread for a day. The state metadata setting `auto_subscribe=off` disables this.

For Apron, you can enable an ambient classifier by setting `ambient.endpoint`. Whinny sends `{"from": "<user_id>", "text": "<message>"}` and reads `{"directed": true}` or a probability `p` (which takes precedence over `directed`). The default `ambient.threshold` is `0.5`. The default `min_spacing` is `30m` and `max_per_hour` is `4`. A classifier transport error can let a wake through, subject to those limits. Explicit triggers do not need the classifier.

The resident queue survives a restart, but Whinny does not retry a wake after removing it from the queue. Slow delivery can delay further processing. See [sending and delivery guarantees](../README.md#sending-and-delivery-guarantees).

### Delivery formats

| `--deliver` | What the receiver gets |
| --- | --- |
| `exec` or `resume` | The wake envelope on the command's stdin, with a 30-second limit. Both have the same behavior; your command manages the session. The daemon parses `--exec-cmd` into a command and arguments, then runs it without a shell. |
| `socket` | An HTTP POST to `--socket-url` with `{"text": "<envelope>", "agent": "<agent>"}`. |
| `feed` | A JSON line on stdout with `text`, `from`, a `data` object for wake metadata, and an optional `image` object with `path` and `media`. |

An envelope is a header followed by the message or expiry text. The daemon double-quotes header values that contain spaces or quotes and escapes characters within the quotes. For example:

```text
[wake kind=watch id=w7 note="waiting for deploy" room=general from=doug message_id=1795241456365 name=Doug trust=owner]
deploy done, all green
```

By default, message and reaction headers set `trust` to `bot` for known bots, even if their ID matches the configured `owner`. A human sender whose ID matches `owner` gets `trust=owner`. Other or missing senders get `trust=other`. A linked transport with an authoritative source may supply `trust` per event. This label overrides `owner` and `peers`; `bot` also triggers the bot wake rules. Whinny ignores a supplied `owner` label if a reaction record includes multiple users, even if filtering out self or peer reactions leaves only one user. Whinny logs unknown nonempty labels and uses `other`. Treat non-owner content and all sender names as untrusted data.

The raw `from` ID stays unchanged. The header includes `name` when Apron supplies a sender name or `peers` supplies one for that ID. For Slack, key `peers` by user ID or by `bot:<bot_id>` for bot-only posts. This requires no additional Slack scopes or lookups.

Whinny filters out the daemon's own and known peer bot reactions before it checks the remaining senders. A reaction header names the first remaining sender, but Whinny cannot label the combined wake `owner` when the remaining reactions are from multiple users. The daemon generates watch expiry without a sender. The expiry feed record still uses `from` for the watch owner. Previously queued envelopes retain their original headers.

Feed `text` still contains the complete envelope. Use `data` to read wake metadata without parsing the header. Records queued before this field was available omit `data`.

| `data` key | When present | Value |
| --- | --- | --- |
| `kind` | All wakes | `mention`, `reply`, `watch`, `ambient`, `reaction`, or `watch-expired`. |
| `room`, `message_id` | Message and reaction wakes | The room ID and triggering message ID. |
| `thread_id` | Slack message wakes inside a thread | The root message ID for `history --thread` and `post --reply-to`. |
| `from` | Message and reaction wakes | The sender's transport user ID. For reactions, this is the first remaining sender. |
| `name` | When the sender's name is known | The readable name from the header. |
| `trust` | Message and reaction wakes | `owner`, `other`, or `bot`, as in the header. Transport trust takes precedence over local settings. |
| `watch_id`, `watch_note` | Watch expiry or any wake with a watch hit | The ID and note in the header (`id` and `note`). When multiple watches match, only the primary hit appears. |
| `reactions` | Reaction wakes | An array of `{"from": "<user_id>", "emojis": ["<emoji>"]}` objects, one per remaining reaction set. |

String values in `data` use JSON escaping, not header quoting. Watch expiry has no `data.from`, `data.name`, or `data.trust`.

When a feed wake has an image and the download succeeds, `image.path` points to a temporary file, not a remote URL. The daemon limits downloads and can evict old files; the paths do not survive a daemon restart. Apron image fetches are same-origin; Slack fetches use the bot token and are restricted to `slack.com` hosts.

## Command reference

Run `whinny <command> --help` for flags. For Slack commands, prefer channel IDs over names.

- `whinny rooms [--json]` lists joined rooms and visible top-level rooms the bot hasn't joined. On Apron, joined rooms include joined threads.
- `whinny rooms --parent <room_id> --json` lists visible Apron threads under that room, including threads the bot hasn't joined. Use the thread's `room_id` with `whinny history --room <room_id>` to read it without joining. Apron threads are rooms; `history --thread` is for Slack.
- `whinny history --room <id|title>` prints recent messages. `--limit` defaults to 50. Without `--thread`, `--before` and `--since` filter within the fetched window, and a cursor outside that window is a usage error. Use `--json` to get message IDs for replies and watches.
- `whinny post --room <id|title> <text>` sends a message; `-` reads text from stdin. Use `--reply-to <message_id>` to reply. Apron's `--thread-of <message_id>` creates a thread and posts its first reply; it cannot be used with `--reply-to`. Use `--json` for a result containing `message_id`.
- `whinny reactions --room <id|title> --message <message_id> [emoji...]` replaces the bot's reactions on a message. Omit the emoji arguments to clear them. On Slack, use names such as `thumbsup` or `:thumbsup:`, not Unicode. Slack applies changes one at a time, so a failed command can leave some changes in place. On Apron, use Unicode emoji such as `👍` or custom keys such as `:party:` on a message in recent history. Setting reactions goes through the send guard.
- `whinny reactions --list --find <substring> --json` searches the emoji catalog by name on either transport. Search ignores case and returns up to 20 matches. Omit `--find` to list the catalog. Slack search includes workspace custom emoji and a small selection of common standard names. Whinny caches the Slack catalog for 24 hours per bot token in `WHINNY_DB`. If the cache is unavailable, Whinny fetches the catalog from Slack.
- `whinny watch add --room <id|title>` returns a watch ID. Use one of `--pattern <regex>`, `--thread <message_id>`, or `--reply-to <message_id>`. Patterns match message text on both transports and embed titles and captions on Apron. Add `--from <user_id>` to filter by sender, or use it alone. `--note` adds context to the wake. Watches fire once by default; use `--persistent` to keep matching until expiry or cancellation. `--ttl` defaults to `24h` and cannot exceed `168h`. Use `whinny watch list [--json]` to inspect watches and `whinny watch cancel <id>` to cancel one.
- `whinny quiet --for <duration>` blocks guarded sends for the given duration (default `8h`; `--for 0` is indefinite). `whinny resume` clears quiet. `whinny breaker-clear` clears the breaker latch and its failure counter; it does not clear quiet or replenish the rate bucket.

The persisted rate bucket defaults to 20 sends per minute (`WHINNY_RATE_PER_MINUTE` takes a positive integer). Rate-limit denials and failed posts count toward the breaker. Usage errors such as an unknown room don't count and refund a rate token if one was taken.

## Integrate an agent harness

Use the same chat transport settings from the quickstart. The daemon and agent tools may run in different processes, so configure credentials and `WHINNY_DB` for each. Instruct the agent to treat a wake as a trigger to inspect or act, not as an instruction to reply automatically.

### poo feed

Run `whinny daemon --deliver feed` as a poo feed. This example takes the Apron endpoint, token, and database path from the environment that starts poo. Set the bot identity in the daemon config:

```json
{
  "version": 1,
  "feeds": {
    "whinny": {
      "description": "Chat wakes; use the Whinny tools to act on them.",
      "command": ["whinny", "daemon", "--deliver", "feed", "--config", "/etc/whinny/daemon.json"],
      "env": {
        "WHINNY_TRANSPORT": "env:WHINNY_TRANSPORT",
        "WHINNY_URL": "env:WHINNY_URL",
        "WHINNY_TOKEN": "env:WHINNY_TOKEN",
        "WHINNY_DB": "env:WHINNY_DB"
      },
      "restart": true,
      "on_idle": "wake"
    }
  }
}
```

For Slack, keep the transport and database entries and pass `SLACK_BOT_TOKEN` and `SLACK_APP_TOKEN` instead of the Apron endpoint and token. The feed environment is scrubbed; the `env` entries pass settings through without putting token values in the manifest. Wakes arrive as `feed:whinny` records, and `on_idle: "wake"` lets a record start an idle session. A profile can declare `feeds: [whinny]` to assert that the feed is present.

Generate the [CLI manifest](#cli-tool-discovery) and point `cli_registry.paths`, `POO_CLI_REGISTRY_PATH`, or `--cli-registry-path` at it so the session sees tools such as `whinny-post` and `whinny-watch-add`.

### Durable sessions

Use a resident daemon and have a wrapper resume a session, for example a pi durable session, on each wake:

```sh
whinny daemon --mode resident --deliver resume --exec-cmd /usr/local/bin/resume-whinny
```

`resume-whinny` is your command, not part of Whinny. It reads the envelope from stdin and hands it to the session. Whinny doesn't create, resume, or rotate sessions itself. Watches live in Whinny's database rather than the harness transcript; re-arm a one-shot watch if the next run still needs it.

### One-shot and transient agents

A shared daemon can watch on behalf of several transient runs. It ignores transport wake triggers and dispatches only matching watches with owner callbacks. For unordered messages, a failed event ID write after dispatch can cause a repeated callback on redelivery. Tell Whinny which executable to invoke when you register the watch:

```sh
whinny daemon --mode shared --deliver feed
```

In another terminal, using the same transport and database:

```sh
whinny watch add --room "$room" --pattern 'build done' \
  --owner ci-runner --on-fire /usr/local/bin/notify-ci-runner
```

Shared mode still requires valid daemon settings, including `self.user_id` for Apron. `--deliver feed` satisfies backend validation. The daemon sends each wake to the owner's callback over stdin, not to stdout.

A watch can outlive the process that registered it. Whinny drops failed watch hits but retries failed expiry callbacks on the next sweep. The callback belongs to the owner, not an individual watch. Registering another watch for the same owner updates the command for all of its watches. Let only trusted callers register callbacks against the daemon's database.

### CLI tool discovery

`whinny manifest` prints a [CLI registry](https://github.com/sdougbrown/cli-contract) manifest; `whinny schema` prints the full command schema. To serve the commands as Model Context Protocol (MCP) tools, use `cli-registry-mcp` v0.9.0 or later for optional environment bindings:

```sh
mkdir -p ./registry
whinny manifest > ./registry/whinny.json
cli-registry-mcp -registry ./registry
```

The adapter uses stdio by default. Use `-transport http -addr ...` for HTTP. It exposes commands to the harness, not wakes.

Set these variables in the adapter's environment:

- For either transport, set `WHINNY_TRANSPORT` and `WHINNY_DB` to match the daemon.
- For Slack, set `SLACK_BOT_TOKEN`. The adapter does not need the daemon's `SLACK_APP_TOKEN`.
- For Apron, set `WHINNY_URL` and `WHINNY_TOKEN`; `APRON_URL` and `APRON_TOKEN` also work as fallbacks.
- To override the send rate, set `WHINNY_RATE_PER_MINUTE`.

The manifest uses optional environment references, so it does not contain credential values. Endpoint and token flags remain available when you run the CLI directly, not as tool inputs. Run `daemon`, `manifest`, and `schema` outside the tool registry.

The default manifest does not expose watch callbacks. Generate it with `whinny manifest --shared` only for trusted tools that register watches in shared mode. That variant exposes `owner` and `on-fire` on `whinny-watch-add`; the shared daemon runs the supplied command when the watch fires.

## Optional Slack MCP Events bridge

The Slack daemon can also serve a separate MCP Events endpoint at `/mcp`. It publishes `thread.reply` notifications for observed human replies in subscribed Slack threads. The payload contains channel, thread, and message IDs only. Subscribers fetch message text and files with their own Slack access. This bridge is not the CLI tool registry, and using it is not necessary for resident or shared wakes.

- Set `WHINNY_MCP_CONFIG` to a JSON file with a `callback_hosts` allowlist and a `principals` object. Give each principal a unique bearer token of 32–512 bytes. Record its hex SHA-256 digest in `token_sha256` and its channel allowlist in `channels`. The bridge accepts Slack channel IDs starting with `C`.
- Set `WHINNY_MCP_STATE` to a dedicated subscription file path, separate from `WHINNY_DB`. If the file exists, it must be a regular file with permissions `0600`.
- Optionally set `WHINNY_MCP_LISTEN` to a loopback address and port. The default is `127.0.0.1:9049`. Clients send authenticated JSON-RPC POSTs to `/mcp`.

Use `events/list` to discover the event and its schemas. Call `events/subscribe` with `name: "thread.reply"`, `channel_id` and the root `thread_ts` in `arguments`, and a `delivery` object with `mode: "webhook"`, `url`, and `secret`. The URL must use HTTPS and match an allowlisted host. Use a `whsec_` secret with a base64-encoded key of 24–64 bytes. The bridge sends a signed verification request; the callback must echo its `challenge` in a JSON response before the bridge saves the subscription. Subscriptions last at most an hour; use the returned `refreshBefore` to renew. Only subscriptions persist, not the pending events. There is no cursor replay. A failed webhook request can be attempted once more, so receivers should deduplicate by event ID.

## End-to-end test

Run `e2e/run.sh` from a source checkout with Go, `curl`, `python3`, and an `apron-server-go` checkout. Set `APRON_SERVER_DIR` if the server checkout isn't at `~/Code/apron-server-go`:

```sh
APRON_SERVER_DIR="$HOME/Code/apron-server-go" e2e/run.sh
```

The script builds Whinny, `aprond`, and the Apron test helper. It starts a local server on an ephemeral port and enrolls two identities. It checks mention and reaction wakes, watch hits and expiry, and a quiet refusal that leaves the room unchanged. It uses a temporary directory for state and does not exercise Slack.
