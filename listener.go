package kcpx

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

type pendingHandshake struct {
	conv        uint32
	clientNonce uint64
	serverNonce uint64
	createdAt   time.Time
}

// Listener accepts KCPX sessions over a shared UDP socket.
type Listener struct {
	conn    net.PacketConn
	ownConn bool
	opts    Options

	acceptCh  chan *Conn
	die       chan struct{}
	readErrCh chan struct{}

	mu         sync.RWMutex
	sessions   map[string]*Conn
	identities map[string]*Conn
	pending    map[string]pendingHandshake
	readErrMu  sync.RWMutex
	readErr    error
	readOnce   sync.Once
	closeOnce  sync.Once

	readDeadlineMu sync.Mutex
	readDeadline   time.Time
}

func Listen(laddr string) (*Listener, error) {
	return ListenWithOptions(laddr, DefaultOptions())
}

func ListenWithOptions(laddr string, opts Options) (*Listener, error) {
	udpAddr, err := resolveUDPAddr(laddr)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}

	return serveConn(conn, opts, true)
}

func ServeConn(conn net.PacketConn, opts Options) (*Listener, error) {
	return serveConn(conn, opts, false)
}

func serveConn(conn net.PacketConn, opts Options, ownConn bool) (*Listener, error) {
	l := &Listener{
		conn:       conn,
		ownConn:    ownConn,
		opts:       normalizeOptions(opts),
		acceptCh:   make(chan *Conn, defaultAcceptBacklog),
		die:        make(chan struct{}),
		readErrCh:  make(chan struct{}),
		sessions:   make(map[string]*Conn),
		identities: make(map[string]*Conn),
		pending:    make(map[string]pendingHandshake),
	}

	go l.readLoop()
	return l, nil
}

func (l *Listener) readLoop() {
	buf := make([]byte, 64*1024)
	for {
		n, addr, err := l.conn.ReadFrom(buf)
		if err != nil {
			select {
			case <-l.die:
				return
			default:
			}

			l.readOnce.Do(func() {
				l.readErrMu.Lock()
				l.readErr = err
				l.readErrMu.Unlock()
				close(l.readErrCh)
			})

			l.mu.RLock()
			for _, conn := range l.sessions {
				conn.pc.fail(err)
			}
			l.mu.RUnlock()
			return
		}

		packet := clonePacket(buf[:n])
		if ctrl, ok := parseControlPacket(packet); ok {
			l.handleControl(addr, ctrl)
			continue
		}
		l.handleData(addr, packet)
	}
}

func (l *Listener) handleControl(addr net.Addr, pkt controlPacket) {
	key := addr.String()

	switch pkt.Command {
	case controlSYN:
		l.handleSYN(key, addr, pkt)
	case controlSYNACK:
		l.handleSYNACK(key, addr, pkt)
	case controlRESYN:
		l.handleRESYN(key, addr, pkt)
	case controlHEARTBEAT:
		l.handleHeartbeat(key, addr, pkt)
	case controlHEARTBEATACK:
		l.handleHeartbeatAck(key, pkt)
	case controlFIN:
		l.mu.RLock()
		conn := l.sessions[key]
		l.mu.RUnlock()
		if conn != nil && conn.Conv() == pkt.Conv {
			conn.markAlive()
			_ = conn.close(false)
		}
	}
}

func (l *Listener) handleSYN(key string, addr net.Addr, pkt controlPacket) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if existing := l.sessions[key]; existing != nil {
		if existing.Conv() == pkt.Conv {
			existing.markAlive()
			_, _ = l.conn.WriteTo(controlPacket{
				Command:     controlSYNACK,
				Conv:        pkt.Conv,
				ClientNonce: existing.clientNonce,
				ServerNonce: existing.serverNonce,
			}.marshalBinary(), addr)
		}
		return
	}

	if pending, ok := l.pending[key]; ok {
		if time.Since(pending.createdAt) > l.opts.HandshakeTimeout {
			delete(l.pending, key)
		} else if pending.conv == pkt.Conv && pending.clientNonce == pkt.ClientNonce {
			_, _ = l.conn.WriteTo(controlPacket{
				Command:     controlSYN,
				Conv:        pending.conv,
				ClientNonce: pending.clientNonce,
				ServerNonce: pending.serverNonce,
			}.marshalBinary(), addr)
			return
		}
	}

	serverNonce, err := randomUint64()
	if err != nil {
		return
	}

	l.pending[key] = pendingHandshake{
		conv:        pkt.Conv,
		clientNonce: pkt.ClientNonce,
		serverNonce: serverNonce,
		createdAt:   time.Now(),
	}

	_, _ = l.conn.WriteTo(controlPacket{
		Command:     controlSYN,
		Conv:        pkt.Conv,
		ClientNonce: pkt.ClientNonce,
		ServerNonce: serverNonce,
	}.marshalBinary(), addr)
}

func (l *Listener) handleSYNACK(key string, addr net.Addr, pkt controlPacket) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if existing := l.sessions[key]; existing != nil {
		if existing.Conv() == pkt.Conv {
			existing.markAlive()
			_, _ = l.conn.WriteTo(controlPacket{
				Command:     controlSYNACK,
				Conv:        pkt.Conv,
				ClientNonce: existing.clientNonce,
				ServerNonce: existing.serverNonce,
			}.marshalBinary(), addr)
		}
		return
	}

	pending, ok := l.pending[key]
	if !ok {
		return
	}
	if time.Since(pending.createdAt) > l.opts.HandshakeTimeout {
		delete(l.pending, key)
		return
	}
	if pending.conv != pkt.Conv || pending.clientNonce != pkt.ClientNonce || pending.serverNonce != pkt.ServerNonce {
		return
	}

	pc := newSessionPacketConn(l.conn, addr)
	session, err := kcp.NewConn4(pkt.Conv, addr, l.opts.BlockCrypt, l.opts.DataShards, l.opts.ParityShards, false, pc)
	if err != nil {
		delete(l.pending, key)
		return
	}

	var conn *Conn
	conn = newConn(session, pc, l.conn, addr, pkt.ClientNonce, pkt.ServerNonce, l.opts, false, nil, func() {
		l.mu.Lock()
		delete(l.sessions, key)
		delete(l.identities, conn.identityKey())
		delete(l.pending, key)
		l.mu.Unlock()
	}, nil)
	l.sessions[key] = conn
	l.identities[conn.identityKey()] = conn
	delete(l.pending, key)

	_, _ = l.conn.WriteTo(controlPacket{
		Command:     controlSYNACK,
		Conv:        pkt.Conv,
		ClientNonce: pkt.ClientNonce,
		ServerNonce: pkt.ServerNonce,
	}.marshalBinary(), addr)

	select {
	case l.acceptCh <- conn:
	default:
		_ = conn.close(false)
	}
}

func (l *Listener) handleData(addr net.Addr, data []byte) {
	l.mu.RLock()
	conn := l.sessions[addr.String()]
	l.mu.RUnlock()
	if conn == nil {
		return
	}
	conn.markAlive()
	conn.pc.enqueue(addr, data)
}

func (l *Listener) handleHeartbeat(key string, addr net.Addr, pkt controlPacket) {
	l.mu.RLock()
	conn := l.sessions[key]
	l.mu.RUnlock()
	if conn == nil || conn.Conv() != pkt.Conv {
		return
	}
	conn.markAlive()
	_, _ = l.conn.WriteTo(controlPacket{
		Command:     controlHEARTBEATACK,
		Conv:        conn.Conv(),
		ClientNonce: conn.clientNonce,
		ServerNonce: conn.serverNonce,
	}.marshalBinary(), addr)
}

func (l *Listener) handleHeartbeatAck(key string, pkt controlPacket) {
	l.mu.RLock()
	conn := l.sessions[key]
	l.mu.RUnlock()
	if conn == nil || conn.Conv() != pkt.Conv {
		return
	}
	conn.markAlive()
}

func (l *Listener) handleRESYN(key string, addr net.Addr, pkt controlPacket) {
	id := sessionIdentityKey(pkt.Conv, pkt.ClientNonce, pkt.ServerNonce)

	l.mu.Lock()
	defer l.mu.Unlock()

	if conn := l.sessions[key]; conn != nil {
		if conn.identityKey() == id {
			conn.markAlive()
			_, _ = l.conn.WriteTo(controlPacket{
				Command:     controlRESYNACK,
				Conv:        conn.Conv(),
				ClientNonce: conn.clientNonce,
				ServerNonce: conn.serverNonce,
			}.marshalBinary(), addr)
		}
		return
	}

	conn := l.identities[id]
	if conn == nil {
		return
	}

	oldRemote := conn.RemoteAddr()
	if oldRemote != nil {
		delete(l.sessions, oldRemote.String())
	}
	conn.migrateRemote(addr)
	conn.markAlive()
	l.sessions[key] = conn

	_, _ = l.conn.WriteTo(controlPacket{
		Command:     controlRESYNACK,
		Conv:        conn.Conv(),
		ClientNonce: conn.clientNonce,
		ServerNonce: conn.serverNonce,
	}.marshalBinary(), addr)
}

func (l *Listener) Accept() (net.Conn, error) {
	return l.AcceptKCP()
}

func (l *Listener) AcceptKCP() (*Conn, error) {
	l.readDeadlineMu.Lock()
	deadline := l.readDeadline
	l.readDeadlineMu.Unlock()

	var timer <-chan time.Time
	var t *time.Timer
	if !deadline.IsZero() {
		wait := time.Until(deadline)
		if wait <= 0 {
			return nil, errors.New("i/o timeout")
		}
		t = time.NewTimer(wait)
		timer = t.C
		defer t.Stop()
	}

	for {
		select {
		case conn := <-l.acceptCh:
			if conn == nil {
				return nil, io.ErrClosedPipe
			}
			return conn, nil
		case <-timer:
			return nil, errors.New("i/o timeout")
		case <-l.readErrCh:
			l.readErrMu.RLock()
			err := l.readErr
			l.readErrMu.RUnlock()
			if err == nil {
				err = net.ErrClosed
			}
			return nil, err
		case <-l.die:
			return nil, io.ErrClosedPipe
		}
	}
}

func (l *Listener) Close() error {
	var retErr error
	l.closeOnce.Do(func() {
		close(l.die)

		l.mu.RLock()
		conns := make([]*Conn, 0, len(l.sessions))
		for _, conn := range l.sessions {
			conns = append(conns, conn)
		}
		l.mu.RUnlock()

		for _, conn := range conns {
			_ = conn.close(true)
		}

		_ = l.conn.SetReadDeadline(time.Now())
		if l.ownConn {
			retErr = l.conn.Close()
		}
	})
	return retErr
}

func (l *Listener) Addr() net.Addr {
	return l.conn.LocalAddr()
}

func (l *Listener) SetDeadline(t time.Time) error {
	return l.SetReadDeadline(t)
}

func (l *Listener) SetReadDeadline(t time.Time) error {
	l.readDeadlineMu.Lock()
	l.readDeadline = t
	l.readDeadlineMu.Unlock()
	return nil
}

func (l *Listener) SetWriteDeadline(time.Time) error {
	return errors.New("kcpx: invalid operation")
}
