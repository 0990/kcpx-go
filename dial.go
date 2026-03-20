package kcpx

import (
	"errors"
	"net"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

func Dial(raddr string) (*Conn, error) {
	return DialWithOptions(raddr, DefaultOptions())
}

func DialWithOptions(raddr string, opts Options) (*Conn, error) {
	opts = normalizeOptions(opts)

	remote, err := resolveUDPAddr(raddr)
	if err != nil {
		return nil, err
	}

	network := "udp4"
	if remote.IP.To4() == nil {
		network = "udp"
	}

	rawConn, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, err
	}

	transport := newClientTransport(rawConn, remote)
	conn, err := dialWithTransport(remote, opts, transport)
	if err != nil {
		_ = transport.Close()
		transport.waitClosed()
		return nil, err
	}
	return conn, nil
}

func dialWithTransport(remote net.Addr, opts Options, transport *clientTransport) (*Conn, error) {
	conv, err := randomUint32()
	if err != nil {
		return nil, err
	}
	clientNonce, err := randomUint64()
	if err != nil {
		return nil, err
	}

	send := func(pkt controlPacket) error {
		_, err := transport.WriteTo(pkt.marshalBinary(), remote)
		return err
	}

	state := controlPacket{
		Command:     controlSYN,
		Conv:        conv,
		ClientNonce: clientNonce,
	}
	if err := send(state); err != nil {
		return nil, err
	}

	timeout := time.NewTimer(opts.HandshakeTimeout)
	defer timeout.Stop()

	ticker := time.NewTicker(opts.HandshakeRetryInterval)
	defer ticker.Stop()

	retries := 0
	bufferedData := make([][]byte, 0, 4)

	for {
		select {
		case event := <-transport.nextEvent():
			if event.err != nil {
				return nil, event.err
			}
			if event.control != nil {
				pkt := *event.control
				switch state.Command {
				case controlSYN:
					if pkt.Command != controlSYN || pkt.Conv != conv || pkt.ClientNonce != clientNonce {
						continue
					}
					state = controlPacket{
						Command:     controlSYNACK,
						Conv:        conv,
						ClientNonce: clientNonce,
						ServerNonce: pkt.ServerNonce,
					}
					retries = 0
					if err := send(state); err != nil {
						return nil, err
					}
				case controlSYNACK:
					if pkt.Command != controlSYNACK || pkt.Conv != conv || pkt.ClientNonce != clientNonce || pkt.ServerNonce != state.ServerNonce {
						continue
					}

					pc := newSessionPacketConn(transport, remote)
					session, err := kcp.NewConn4(conv, remote, opts.BlockCrypt, opts.DataShards, opts.ParityShards, false, pc)
					if err != nil {
						return nil, err
					}

					for _, packet := range bufferedData {
						pc.enqueue(remote, packet)
					}

					return newConn(session, pc, transport, remote, clientNonce, state.ServerNonce, opts, true, transport, nil, func() error {
						err := transport.Close()
						transport.waitClosed()
						if errors.Is(err, net.ErrClosed) {
							return nil
						}
						return err
					}), nil
				}
				continue
			}

			if len(event.data) > 0 {
				bufferedData = append(bufferedData, event.data)
			}
		case <-ticker.C:
			retries++
			if retries > opts.HandshakeMaxRetries {
				return nil, errors.New("kcpx: handshake timeout")
			}
			if err := send(state); err != nil {
				return nil, err
			}
		case <-timeout.C:
			return nil, errors.New("kcpx: handshake timeout")
		}
	}
}
