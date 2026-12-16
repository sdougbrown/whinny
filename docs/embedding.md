# Embed Whinny in Go

When your application needs a custom chat transport, you can link it into a Whinny CLI and daemon. When you already have a server, you can instead reuse the built-in Slack transport, wake policy, and send guards without adopting the CLI or daemon.

The Go library is experimental and may change without a deprecation period.

## Compose a CLI and daemon

Set `transport.LinkEvent.Trust` only when the transport has an authoritative source for sender trust. For each message or reaction, `transport.TrustOwner`, `transport.TrustOther`, or `transport.TrustBot` overrides the `owner` and `peers` settings for the wake label. Whinny ignores a supplied `owner` label if a reaction record includes multiple users, even if filtering out self or peer reactions leaves only one user. `TrustBot` also applies bot wake rules without requiring `FromBot`. Leave `Trust` empty for local derivation. Unknown values are logged and treated as `other`.

Provide a `transport.Provider` for each linked transport. Its `Open` function returns a `transport.Transport`; `Resolve` can turn environment variables and flags into transport settings. Set `ToolEnv` to the environment variable names needed by CLI tools, not daemon-only credentials. The built-in Slack provider, for example, lists `SLACK_BOT_TOKEN` but not the daemon's `SLACK_APP_TOKEN`.

```go
app, err := whinny.New(whinny.Config{
    DefaultTransport: "slack",
    Transports: map[string]transport.Provider{
        "slack": slack.New(),
        "custom": myProvider,
    },
})
if err != nil {
    return err
}
return app.RunDaemon(ctx, map[string]string{"mode": "resident", "deliver": "feed"}, os.Stdout)
```

Here `myProvider` is your `transport.Provider`; import `whinny`, `transport`, and `transport/slack` from `github.com/sdougbrown/whinny`. `New` validates the linked providers without connecting. Omit `DefaultTransport` if you link one provider. If you link several, choose one explicitly. For the CLI, pass arguments and streams to `app.Run(args, stdin, stdout, stderr)` and check the exit code. `RunDaemon` accepts long flag names without `--` and returns an error.

The manifest exposes the union of tool environment variables declared by linked providers. Existing defaults and `manifest --shared` behavior are unchanged: `--shared` exposes watch callback registration for trusted shared-mode callers. Do not put daemon-only credentials in `ToolEnv`.

For at-least-once inbound delivery, set `transport.LinkEvent.Handled` on live and replayed events. Acknowledge upstream only on `Handled(nil)`: the daemon stored the resident wake or decided none was needed. On error, retry before sending later events in that room. The room cursor deduplicates redelivery; a failed cursor write can cause duplicates but does not invalidate a stored wake. Shared mode has no durable queue: `Handled(nil)` means all matching callbacks were dispatched, not that they succeeded.

## Supply wake decisions and follow conversations

On a `transport.KindMessage` event, set `LinkEvent.Wake` to `mention`, `reply`, `watch`, or `ambient` when your transport has already decided to wake the resident agent. Whinny queues one wake of that kind and consumes matching one-shot watches. It logs unknown kinds and treats them as empty. The agent's own messages never wake it.

Set `WatchOnly` for messages from followed conversations. Without a valid `Wake`, only matching watches can wake the resident agent. Both paths skip reply-author lookup. Use `wake.EvaluateWatches` for the same watch matching outside the daemon. Shared mode ignores the wake trigger: with either field set, it dispatches only matching watches whose owners have callbacks. Leave both fields unset to keep local evaluation, including the mention short-circuit.

Set `Unordered` when messages can arrive out of order. Supply an `EventID` unique across rooms and stable across retries. A missing ID yields `Handled(transport.ErrInvalidEvent)`. Whinny bypasses the room cursor and keeps IDs for seven days. In resident mode, it commits the ID, wake and watch changes together. Retry on error. Shared mode records the ID after dispatch. A failed ID write is logged and redelivery can repeat a callback.

Implement `transport.TailObserver` on the link to receive the full set of active conversations. `SetTails(ctx, tails)` replaces the previous set, even when empty. Each `transport.Tail` names a `RoomID` and either `Room: true` for a pattern watch or a `ThreadID` for a thread, subscription or edge watch. Whinny reports at startup, checks after watch changes and polls every five seconds for external changes. Return nil to confirm the replacement or an error to retry. Honor context cancellation: the daemon waits for the reporter on shutdown.

Implement `transport.ThreadPolicy` to customize automatic follows. `OwnThreadWatch()` returns `persistent`, `ttlSeconds` and `onRoot`. Set `persistent` to keep watching after a match and `onRoot` to follow top-level posts as well as replies. Posting again refreshes the follow. A nonpositive TTL means one day. The maximum is `transport.MaxWatchTTLSeconds` (seven days). Without the interface, only replies start one-shot follows. Turning off `auto_subscribe` disables both paths.

## Reuse the pieces in a server

Use `transport/slack.New()` to obtain the built-in provider, resolve its inputs, and open a transport. Your server owns connection lifecycle and event handling. Call `wake.Evaluate` with the message, identity, watches, and any optional history, classifier, gate, and clock inputs your policy needs. Use the decision to deliver the wake and remove the watches listed in `RemoveWatchIDs`. Evaluation does not send a reply.

For guarded sends, open persistent state with `store.Open` and call `guard.Send` around the send operation. Keep state separate per persona if each persona needs its own rate limit, quiet gate, and breaker. `guard.Send` returns a denial or error; your server must handle both and close the store when finished. See the [operating reference](reference.md) for wake delivery and guard behavior.
