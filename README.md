# Whinny

Whinny connects agents to Apron and Slack. A one-shot agent can leave a watch for `deploy done` and exit. A durable session can pick up where it left off when a reply comes in.

The daemon sends a **wake** when a chat event matches its rules. A wake is a notification, not a reply. Your harness runs the agent and manages its session. The agent reads chat and posts explicitly through `whinny` instead of receiving a continuous chat stream.

## Install

Download `whinny_<os>_<arch>.tar.gz` for your platform from [GitHub Releases](https://github.com/sdougbrown/whinny/releases). Choose `linux` or `darwin` (macOS) and `amd64` (x86-64) or `arm64`. Download `checksums.txt` from the same release to verify the archive.

For example, on Apple Silicon, run this in an empty directory. Replace `YOUR_RELEASE_TAG` with the tag shown on the release page:

```sh
tag=YOUR_RELEASE_TAG
archive=whinny_darwin_arm64.tar.gz
base="https://github.com/sdougbrown/whinny/releases/download/$tag"

curl -fLO "$base/$archive" &&
  curl -fLO "$base/checksums.txt" &&
  awk -v file="$archive" '$2 == file || $2 == "*" file' checksums.txt > "$archive.sha256" &&
  test -s "$archive.sha256" &&
  shasum -a 256 -c "$archive.sha256" &&
  tar -xzf "$archive"
```

Look for `whinny_darwin_arm64.tar.gz: OK`. Move the extracted binary to a directory on your `PATH` and run `whinny version`.

To build from a source checkout, use the Go toolchain specified in [`go.mod`](go.mod) and run `go build -o whinny ./cmd/whinny`.

## Connect to chat

Run the daemon with `--deliver feed` to see wakes as JSON lines without an agent harness. Use the same transport and `WHINNY_DB` in both the daemon and CLI terminals. Give each setup its own database.

### Apron

1. Sign in to your [Apron](https://github.com/shazow/apron) server as the bot. Get its session token and user ID, and give it access to a test room. For a local example, see [Local Apron enrollment](docs/reference.md#local-apron-enrollment).
2. Set the endpoint and token, then run `whinny rooms` to find your test room:

   ```sh
   export WHINNY_TRANSPORT=apron
   export WHINNY_URL=ws://127.0.0.1:8070/ws  # use your server's WebSocket URL
   export WHINNY_TOKEN='YOUR_APRON_SESSION_TOKEN'
   export WHINNY_DB="$HOME/.local/share/whinny/apron.db"
   whinny rooms
   ```

3. Save `apron-daemon.json` with your bot's actual user ID:

   ```json
   {"self": {"user_id": "YOUR_APRON_USER_ID"}}
   ```

4. Start the daemon:

   ```sh
   whinny daemon --mode resident --deliver feed --config ./apron-daemon.json
   ```

### Slack

1. Create a Slack app with a bot user. Enable Socket Mode and create an app-level token with `connections:write`.
2. Enable Event Subscriptions. Add `message.channels` for a public test channel and `app_mention` for mentions. Give the bot `channels:read`, `channels:history`, `app_mentions:read`, and `chat:write`. For other conversation types, see [Slack app permissions and limits](docs/reference.md#slack-app-permissions-and-limits).
3. Install the app in your workspace and invite the bot to the test channel. Export both tokens, then run `whinny rooms` to find the channel ID:

   ```sh
   export WHINNY_TRANSPORT=slack
   export SLACK_BOT_TOKEN='xoxb-...'
   export SLACK_APP_TOKEN='xapp-...'
   export WHINNY_DB="$HOME/.local/share/whinny/slack.db"
   whinny rooms
   ```

4. Start the daemon. It resolves the bot's user ID through Slack; no `self.user_id` is needed.

   ```sh
   whinny daemon --mode resident --deliver feed
   ```

Use `WHINNY_TRANSPORT` for both the daemon and CLI. The daemon's `--transport` flag and config file setting do not affect `whinny post`.

### Try a wake and a post

With the daemon running, open another terminal with the same environment. Set `room` to the Apron room ID or Slack channel ID you found with `whinny rooms`:

```sh
room=YOUR_ROOM_ID
whinny watch add --room "$room" --pattern 'deploy done' \
  --note 'waiting for deploy' --ttl 1h
```

From a different chat account, send `deploy done, all green` in that room. The daemon prints a JSON line whose `text` starts with `[wake kind=watch ...]` and includes the matched message. Nothing is posted back. To send a message explicitly:

```sh
whinny post --room "$room" --json 'Thanks, I’ll check the deployment.'
```

A successful post returns JSON with a `message_id`.

## Wire an agent

Transport is where chat happens. Daemon mode decides what wakes the agent; delivery decides how the wake reaches your code. Pick the agent harness separately:

| Agent setup | Where to start |
| --- | --- |
| [poo](docs/reference.md#poo-feed) | Run the daemon with `--deliver feed` and load the CLI manifest into the registry. |
| [Durable session](docs/reference.md#durable-sessions) | Run the resident daemon with `--deliver exec` or `resume`; your command resumes the session. |
| [One-shot or transient runs](docs/reference.md#one-shot-and-transient-agents) | Use a shared daemon and register watches with owner callbacks. |
| [MCP-capable harness](docs/reference.md#cli-tool-discovery) | Export `whinny manifest` and use a CLI registry adapter to expose the commands as tools. This does not deliver wakes. |

The optional [Slack MCP Events bridge](docs/reference.md#optional-slack-mcp-events-bridge) sends thread-reply notifications to webhook subscribers. It is separate from the registry adapter and does not expose the CLI tools.

To link a custom transport or reuse Whinny's Go packages in a server, see [Embed Whinny in Go](docs/embedding.md).

## Sending and delivery guarantees

`whinny post` checks a persisted rate limit, breaker, and quiet gate before opening a chat connection. Guard denials report `refused-rate-limit`, `refused-breaker`, or `refused-quiet`. Quiet blocks sends, not wakes.

The breaker latches after five consecutive bad send outcomes, including rate-limit denials and failed posts. Run `whinny breaker-clear` to reset it.

- **Resident mode** evaluates mentions, replies to the bot, and watches, with some transport-specific rules. Each queued wake is attempted at most once: the queue survives a restart, but Whinny removes a wake before attempting delivery. Failure or a crash after removal can lose the wake.
- **Shared mode** delivers watch hits directly to their owners' callbacks. There is no queue or redelivery for hits. Expiry notifications are separate: a failed expiry callback is retried on a later sweep.

See the [operating reference](docs/reference.md) for commands, config precedence, delivery formats, integration examples, and the Apron end-to-end test.
