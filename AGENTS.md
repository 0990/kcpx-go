# AGENTS.md

## Scope

This repository implements a wrapper named `kcpx` on top of `github.com/0990/kcp-go`.

The public goals are:

- explicit handshake
- explicit disconnect / FIN
- heartbeat
- reconnect / endpoint migration

## Current Layout

- `options.go`: public configuration defaults and normalization
- `protocol.go`: control packet format and encode/decode helpers
- `packetconn.go`: packet bridge used by the wrapped KCP session
- `client_transport.go`: client-side UDP transport and socket swapping
- `conn.go`: exported `Conn` implementation and reconnect/heartbeat logic
- `listener.go`: exported `Listener` implementation and accept path
- `dial.go`: client handshake and connection bootstrap
- `kcpx_test.go`: integration tests
## Dependency Policy

- The module depends directly on `github.com/0990/kcp-go`.
- That fork contains the `readloop.go` change required by reconnect / endpoint migration.
- Do not switch back to upstream `xtaci/kcp-go` unless the same behavior exists there.

## Implementation Rules

- Keep the exported API small and consistent with `net.Listener` / `net.Conn`.
- Preserve backward compatibility for `Listen`, `Dial`, `AcceptKCP`, and `Conn.Close`.
- Prefer adding protocol behavior in the wrapper layer first.
- If a reconnect-related change needs `kcp-go` internals, patch the `github.com/0990/kcp-go` fork instead of touching the global module cache.
- Keep control packets backward-compatible within this repository unless a protocol bump is explicitly planned.

## Testing

- Run `go test ./...` after changes.
- Add or update integration tests when changing handshake, heartbeat, reconnect, or close behavior.
- Reconnect changes should be validated with an end-to-end test that sends data after migration.

## Editing Notes

- Use `apply_patch` for manual edits.
- Keep new code ASCII unless existing files already use Unicode for a reason.
- Do not revert unrelated user changes.
- Avoid destructive git operations.

## Suggested Next Step

- If you change the control protocol, update `README.md` and `kcpx_test.go` in the same change.
