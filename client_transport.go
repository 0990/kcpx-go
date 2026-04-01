package kcpx

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var errReconnectInProgress = errors.New("kcpx: reconnect in progress")

type clientEvent struct {
	control *controlPacket
	data    []byte
	err     error
}

type clientTransport struct {
	remote net.Addr

	mu        sync.RWMutex
	conn      net.PacketConn
	gen       uint64
	closed    bool
	readDead  time.Time
	writeDead time.Time

	events chan clientEvent

	sessionMu sync.RWMutex
	session   *sessionPacketConn
	onPacket  func()

	dscpConfigured     bool
	dscp               int
	readBufConfigured  bool
	readBuf            int
	writeBufConfigured bool
	writeBuf           int

	closeOnce sync.Once
	done      chan struct{}
}

func newClientTransport(conn net.PacketConn, remote net.Addr) *clientTransport {
	t := &clientTransport{
		remote: remote,
		conn:   conn,
		events: make(chan clientEvent, defaultPacketQueueSize),
		done:   make(chan struct{}),
	}
	t.startReader(conn, 1)
	t.gen = 1
	return t
}

func (t *clientTransport) attachSession(pc *sessionPacketConn, onPacket func()) {
	t.sessionMu.Lock()
	t.session = pc
	t.onPacket = onPacket
	t.sessionMu.Unlock()
}

func (t *clientTransport) startReader(conn net.PacketConn, gen uint64) {
	go func() {
		buf := make([]byte, 64*1024)
		for {
			n, addr, err := conn.ReadFrom(buf)
			if err != nil {
				if !t.isCurrent(conn, gen) {
					return
				}
				select {
				case t.events <- clientEvent{err: err}:
				default:
				}
				return
			}

			if !t.isCurrent(conn, gen) {
				return
			}
			if addr.String() != t.remote.String() {
				continue
			}

			packet := clonePacket(buf[:n])
			t.sessionMu.RLock()
			session := t.session
			onPacket := t.onPacket
			t.sessionMu.RUnlock()

			if ctrl, ok := parseControlPacket(packet); ok {
				if onPacket != nil {
					onPacket()
				}
				select {
				case t.events <- clientEvent{control: &ctrl}:
				default:
				}
				continue
			}

			if session != nil {
				if onPacket != nil {
					onPacket()
				}
				session.enqueue(addr, packet)
				continue
			}

			select {
			case t.events <- clientEvent{data: packet}:
			default:
			}
		}
	}()
}

func (t *clientTransport) isCurrent(conn net.PacketConn, gen uint64) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return !t.closed && t.conn == conn && t.gen == gen
}

func (t *clientTransport) currentConn() net.PacketConn {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.conn
}

func (t *clientTransport) swapConn(conn net.PacketConn) error {
	t.mu.RLock()
	old := t.conn
	readDead := t.readDead
	writeDead := t.writeDead
	closed := t.closed
	dscpConfigured := t.dscpConfigured
	dscp := t.dscp
	readBufConfigured := t.readBufConfigured
	readBuf := t.readBuf
	writeBufConfigured := t.writeBufConfigured
	writeBuf := t.writeBuf
	t.mu.RUnlock()

	if closed {
		_ = conn.Close()
		return net.ErrClosed
	}

	if !readDead.IsZero() {
		if err := conn.SetReadDeadline(readDead); err != nil {
			_ = conn.Close()
			return err
		}
	}
	if !writeDead.IsZero() {
		if err := conn.SetWriteDeadline(writeDead); err != nil {
			_ = conn.Close()
			return err
		}
	}
	if dscpConfigured {
		if err := applySocketDSCP(conn, dscp); err != nil {
			_ = conn.Close()
			return err
		}
	}
	if readBufConfigured {
		if err := applySocketReadBuffer(conn, readBuf); err != nil {
			_ = conn.Close()
			return err
		}
	}
	if writeBufConfigured {
		if err := applySocketWriteBuffer(conn, writeBuf); err != nil {
			_ = conn.Close()
			return err
		}
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = conn.Close()
		return net.ErrClosed
	}
	old = t.conn
	t.conn = conn
	t.gen++
	gen := t.gen
	t.mu.Unlock()

	t.startReader(conn, gen)
	if old != nil {
		_ = old.Close()
	}
	return nil
}

func (t *clientTransport) ReadFrom([]byte) (int, net.Addr, error) {
	return 0, nil, net.ErrClosed
}

func (t *clientTransport) WriteTo(b []byte, _ net.Addr) (int, error) {
	t.mu.RLock()
	conn := t.conn
	writeDead := t.writeDead
	closed := t.closed
	t.mu.RUnlock()

	if closed || conn == nil {
		return 0, net.ErrClosed
	}
	if !writeDead.IsZero() {
		_ = conn.SetWriteDeadline(writeDead)
	}
	return conn.WriteTo(b, t.remote)
}

func (t *clientTransport) Close() error {
	var err error
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		conn := t.conn
		t.conn = nil
		t.mu.Unlock()
		if conn != nil {
			err = conn.Close()
		}
		close(t.done)
	})
	return err
}

func (t *clientTransport) LocalAddr() net.Addr {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.conn == nil {
		return nil
	}
	return t.conn.LocalAddr()
}

func (t *clientTransport) SetDeadline(deadline time.Time) error {
	t.mu.Lock()
	t.readDead = deadline
	t.writeDead = deadline
	conn := t.conn
	t.mu.Unlock()
	if conn == nil {
		return net.ErrClosed
	}
	_ = conn.SetReadDeadline(deadline)
	_ = conn.SetWriteDeadline(deadline)
	return nil
}

func (t *clientTransport) SetReadDeadline(deadline time.Time) error {
	t.mu.Lock()
	t.readDead = deadline
	conn := t.conn
	t.mu.Unlock()
	if conn == nil {
		return net.ErrClosed
	}
	return conn.SetReadDeadline(deadline)
}

func (t *clientTransport) SetWriteDeadline(deadline time.Time) error {
	t.mu.Lock()
	t.writeDead = deadline
	conn := t.conn
	t.mu.Unlock()
	if conn == nil {
		return net.ErrClosed
	}
	return conn.SetWriteDeadline(deadline)
}

func (t *clientTransport) SetDSCP(dscp int) error {
	t.mu.RLock()
	conn := t.conn
	closed := t.closed
	t.mu.RUnlock()
	if closed || conn == nil {
		return net.ErrClosed
	}
	if err := applySocketDSCP(conn, dscp); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.conn == nil {
		return net.ErrClosed
	}
	t.dscpConfigured = true
	t.dscp = dscp
	return nil
}

func (t *clientTransport) SetReadBuffer(bytes int) error {
	t.mu.RLock()
	conn := t.conn
	closed := t.closed
	t.mu.RUnlock()
	if closed || conn == nil {
		return net.ErrClosed
	}
	if err := applySocketReadBuffer(conn, bytes); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.conn == nil {
		return net.ErrClosed
	}
	t.readBufConfigured = true
	t.readBuf = bytes
	return nil
}

func (t *clientTransport) SetWriteBuffer(bytes int) error {
	t.mu.RLock()
	conn := t.conn
	closed := t.closed
	t.mu.RUnlock()
	if closed || conn == nil {
		return net.ErrClosed
	}
	if err := applySocketWriteBuffer(conn, bytes); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.conn == nil {
		return net.ErrClosed
	}
	t.writeBufConfigured = true
	t.writeBuf = bytes
	return nil
}

func (t *clientTransport) nextEvent() <-chan clientEvent {
	return t.events
}

func (t *clientTransport) waitClosed() {
	<-t.done
}

func (t *clientTransport) generation() uint64 {
	return atomic.LoadUint64(&t.gen)
}
