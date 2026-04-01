package kcpx

import (
	"errors"
	"net"
	"sync"
	"time"
)

type inboundPacket struct {
	data []byte
	addr net.Addr
}

type sessionPacketConn struct {
	parent net.PacketConn
	remote net.Addr

	packets chan inboundPacket
	closed  chan struct{}

	mu           sync.Mutex
	closeOnce    sync.Once
	readDeadline time.Time
	readErr      error
}

func newSessionPacketConn(parent net.PacketConn, remote net.Addr) *sessionPacketConn {
	return &sessionPacketConn{
		parent:  parent,
		remote:  remote,
		packets: make(chan inboundPacket, defaultPacketQueueSize),
		closed:  make(chan struct{}),
	}
}

func (pc *sessionPacketConn) enqueue(addr net.Addr, data []byte) bool {
	select {
	case <-pc.closed:
		return false
	default:
	}

	pkt := inboundPacket{addr: addr, data: clonePacket(data)}
	select {
	case pc.packets <- pkt:
		return true
	case <-pc.closed:
		return false
	default:
		return false
	}
}

func (pc *sessionPacketConn) fail(err error) {
	if err == nil {
		err = net.ErrClosed
	}

	pc.mu.Lock()
	if pc.readErr == nil {
		pc.readErr = err
	}
	pc.mu.Unlock()

	pc.closeOnce.Do(func() {
		close(pc.closed)
	})
}

func (pc *sessionPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		pc.mu.Lock()
		deadline := pc.readDeadline
		pc.mu.Unlock()

		var timer <-chan time.Time
		var t *time.Timer
		if !deadline.IsZero() {
			wait := time.Until(deadline)
			if wait <= 0 {
				return 0, nil, errors.New("i/o timeout")
			}
			t = time.NewTimer(wait)
			timer = t.C
		}

		select {
		case pkt := <-pc.packets:
			if t != nil {
				t.Stop()
			}
			pc.mu.Lock()
			remote := pc.remote
			pc.mu.Unlock()
			if remote == nil {
				remote = pkt.addr
			}
			n := copy(b, pkt.data)
			return n, remote, nil
		case <-pc.closed:
			if t != nil {
				t.Stop()
			}
			pc.mu.Lock()
			err := pc.readErr
			pc.mu.Unlock()
			if err == nil {
				err = net.ErrClosed
			}
			return 0, nil, err
		case <-timer:
			return 0, nil, errors.New("i/o timeout")
		}
	}
}

func (pc *sessionPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	pc.mu.Lock()
	parent := pc.parent
	remote := pc.remote
	pc.mu.Unlock()
	if parent == nil {
		return 0, net.ErrClosed
	}
	if remote == nil {
		remote = addr
	}
	return parent.WriteTo(b, remote)
}

func (pc *sessionPacketConn) Close() error {
	pc.fail(net.ErrClosed)
	return nil
}

func (pc *sessionPacketConn) LocalAddr() net.Addr {
	pc.mu.Lock()
	parent := pc.parent
	pc.mu.Unlock()
	if parent == nil {
		return nil
	}
	return parent.LocalAddr()
}

func (pc *sessionPacketConn) SetDeadline(t time.Time) error {
	pc.mu.Lock()
	pc.readDeadline = t
	pc.mu.Unlock()
	return nil
}

func (pc *sessionPacketConn) SetReadDeadline(t time.Time) error {
	pc.mu.Lock()
	pc.readDeadline = t
	pc.mu.Unlock()
	return nil
}

func (pc *sessionPacketConn) SetWriteDeadline(t time.Time) error {
	_ = t
	return nil
}

func (pc *sessionPacketConn) SetDSCP(dscp int) error {
	pc.mu.Lock()
	parent := pc.parent
	pc.mu.Unlock()
	return applySocketDSCP(parent, dscp)
}

func (pc *sessionPacketConn) SetReadBuffer(bytes int) error {
	pc.mu.Lock()
	parent := pc.parent
	pc.mu.Unlock()
	return applySocketReadBuffer(parent, bytes)
}

func (pc *sessionPacketConn) SetWriteBuffer(bytes int) error {
	pc.mu.Lock()
	parent := pc.parent
	pc.mu.Unlock()
	return applySocketWriteBuffer(parent, bytes)
}

func (pc *sessionPacketConn) setRemote(addr net.Addr) {
	pc.mu.Lock()
	pc.remote = addr
	pc.mu.Unlock()
}

func (pc *sessionPacketConn) setParent(parent net.PacketConn) {
	pc.mu.Lock()
	pc.parent = parent
	pc.mu.Unlock()
}

func (pc *sessionPacketConn) CurrentRemoteAddr() net.Addr {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.remote
}
