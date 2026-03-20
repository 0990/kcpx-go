# kcpx-go(AI GENERATE CODE)
`kcpx-go` is a thin wrapper around `github.com/xtaci/kcp-go/v5` that adds an explicit control plane on top of KCP:

- handshake
- disconnect / FIN
- heartbeat
- reconnect / endpoint migration

The goal is to expose a small API surface similar to `net.Listener` / `net.Conn` while preserving the underlying KCP transport.

## Status

This repository currently uses a local `replace` for `github.com/xtaci/kcp-go/v5`:

```go
replace github.com/xtaci/kcp-go/v5 => ./third_party/kcp-go
```

That local copy is based on `v5.6.71` and contains a minimal patch needed for server-side endpoint migration during reconnect.

## Install

Use the module from this repository directly:

```go
import "github.com/0990/kcpx-go"
```

## Quick Start

### Server

```go
package main

import (
	"log"
	"time"

	"github.com/0990/kcpx-go"
)

func main() {
	opts := kcpx.DefaultOptions()
	opts.HeartbeatInterval = 5 * time.Second
	opts.HeartbeatTimeout = 15 * time.Second

	l, err := kcpx.ListenWithOptions("0.0.0.0:4000", opts)
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()

	for {
		conn, err := l.AcceptKCP()
		if err != nil {
			log.Fatal(err)
		}

		go func(c *kcpx.Conn) {
			defer c.Close()
			buf := make([]byte, 1024)
			for {
				n, err := c.Read(buf)
				if err != nil {
					return
				}
				_, _ = c.Write(buf[:n])
			}
		}(conn)
	}
}
```

### Client

```go
package main

import (
	"log"

	"github.com/0990/kcpx-go"
)

func main() {
	conn, err := kcpx.Dial("127.0.0.1:4000")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	_, _ = conn.Write([]byte("hello"))
}
```

## API

- `kcpx.Listen(addr string) (*kcpx.Listener, error)`
- `kcpx.ListenWithOptions(addr string, opts kcpx.Options) (*kcpx.Listener, error)`
- `kcpx.ServeConn(conn net.PacketConn, opts kcpx.Options) (*kcpx.Listener, error)`
- `kcpx.Dial(addr string) (*kcpx.Conn, error)`
- `kcpx.DialWithOptions(addr string, opts kcpx.Options) (*kcpx.Conn, error)`
- `(*kcpx.Listener).AcceptKCP() (*kcpx.Conn, error)`
- `(*kcpx.Conn).Reconnect() error`

`Conn` also implements the standard `net.Conn` methods used by KCP sessions:

- `Read`
- `Write`
- `Close`
- `SetDeadline`
- `SetReadDeadline`
- `SetWriteDeadline`

## Options

`kcpx.DefaultOptions()` returns a usable default configuration.

Important fields:

- `HandshakeTimeout`
- `HandshakeRetryInterval`
- `HeartbeatInterval`
- `HeartbeatTimeout`
- `ReconnectRetryInterval`
- `ReconnectMaxRetries`
- `EnableAutoReconnect`
- `BlockCrypt`
- `DataShards`
- `ParityShards`

## Behavior

- `Listen` accepts connections only after the handshake completes.
- `Conn.Close()` sends a FIN control packet before closing locally.
- Heartbeat traffic is sent automatically on idle connections.
- `Conn.Reconnect()` re-dials the underlying UDP socket and preserves the logical KCP session.

## Test

```bash
go test ./...
```

## Notes

- The reconnect path depends on the local `third_party/kcp-go` patch.
- If you replace that fork with the upstream module only, reconnect semantics will degrade to a new transport path and server-side endpoint migration will stop working.
