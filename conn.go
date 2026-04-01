package kcpx

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	kcp "github.com/0990/kcp-go"
)

var errInvalidOperation = errors.New("kcpx: invalid operation")

// Conn is a KCP session with explicit handshake, reconnect and FIN flows.
type Conn struct {
	session *kcp.UDPSession
	pc      *sessionPacketConn
	rawConn net.PacketConn

	opts        Options
	isClient    bool
	transport   *clientTransport
	conv        uint32
	clientNonce uint64
	serverNonce uint64

	remoteMu sync.RWMutex
	remote   net.Addr

	removeFromOwner func()
	closeTransport  func() error

	closeOnce sync.Once
	closed    chan struct{}

	activityMu sync.RWMutex
	lastSeen   time.Time
	lastSend   time.Time

	reconnectMu sync.Mutex
	controlMu   sync.Mutex
	reconnectCh chan clientEvent
}

func newConn(session *kcp.UDPSession, pc *sessionPacketConn, rawConn net.PacketConn, remote net.Addr, clientNonce, serverNonce uint64, opts Options, isClient bool, transport *clientTransport, removeFromOwner func(), closeTransport func() error) *Conn {
	now := time.Now()
	c := &Conn{
		session:         session,
		pc:              pc,
		rawConn:         rawConn,
		opts:            opts,
		isClient:        isClient,
		transport:       transport,
		conv:            session.GetConv(),
		clientNonce:     clientNonce,
		serverNonce:     serverNonce,
		remote:          remote,
		removeFromOwner: removeFromOwner,
		closeTransport:  closeTransport,
		closed:          make(chan struct{}),
		lastSeen:        now,
		lastSend:        now,
	}

	if transport != nil {
		transport.attachSession(pc, c.markAlive)
		go c.runClientControlLoop()
	}
	go c.runHeartbeatLoop()
	return c
}

// Session returns the wrapped kcp-go session for advanced tuning.
func (c *Conn) Session() *kcp.UDPSession {
	return c.session
}

// Conv returns the negotiated KCP conversation id.
func (c *Conn) Conv() uint32 {
	return c.conv
}

func (c *Conn) Read(b []byte) (int, error) {
	n, err := c.session.Read(b)
	if err == nil && n > 0 {
		c.markAlive()
	}
	return n, err
}

func (c *Conn) Write(b []byte) (int, error) {
	n, err := c.session.Write(b)
	if err == nil && n > 0 {
		c.markSent()
	}
	return n, err
}

func (c *Conn) LocalAddr() net.Addr {
	return c.session.LocalAddr()
}

func (c *Conn) RemoteAddr() net.Addr {
	c.remoteMu.RLock()
	defer c.remoteMu.RUnlock()
	return c.remote
}

func (c *Conn) SetDeadline(t time.Time) error {
	return c.session.SetDeadline(t)
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.session.SetReadDeadline(t)
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.session.SetWriteDeadline(t)
}

// Reconnect migrates the client connection to a new UDP socket while preserving the KCP conv.
func (c *Conn) Reconnect() error {
	if !c.isClient || c.transport == nil {
		return errInvalidOperation
	}
	select {
	case <-c.closed:
		return net.ErrClosed
	default:
	}

	c.reconnectMu.Lock()
	defer c.reconnectMu.Unlock()

	reconnectCh := make(chan clientEvent, 8)
	c.controlMu.Lock()
	c.reconnectCh = reconnectCh
	c.controlMu.Unlock()
	defer func() {
		c.controlMu.Lock()
		if c.reconnectCh == reconnectCh {
			c.reconnectCh = nil
		}
		c.controlMu.Unlock()
	}()

	remote := c.RemoteAddr()
	udpRemote, ok := remote.(*net.UDPAddr)
	if !ok {
		return errInvalidOperation
	}

	network := "udp4"
	if udpRemote.IP.To4() == nil {
		network = "udp"
	}

	newConn, err := net.ListenUDP(network, nil)
	if err != nil {
		return err
	}
	if err := c.transport.swapConn(newConn); err != nil {
		return err
	}

	pkt := controlPacket{
		Command:     controlRESYN,
		Conv:        c.conv,
		ClientNonce: c.clientNonce,
		ServerNonce: c.serverNonce,
	}
	if err := c.sendControl(pkt); err != nil {
		_ = c.close(false)
		return err
	}

	timeout := time.NewTimer(c.opts.HandshakeTimeout)
	defer timeout.Stop()
	ticker := time.NewTicker(c.opts.ReconnectRetryInterval)
	defer ticker.Stop()

	retries := 0
	for {
		select {
		case event := <-reconnectCh:
			if event.err != nil {
				continue
			}
			if event.control == nil {
				continue
			}
			ctrl := *event.control
			if ctrl.Command != controlRESYNACK || ctrl.Conv != c.conv || ctrl.ClientNonce != c.clientNonce || ctrl.ServerNonce != c.serverNonce {
				continue
			}
			c.markAlive()
			return nil
		case <-ticker.C:
			retries++
			if retries > c.opts.ReconnectMaxRetries {
				_ = c.close(false)
				return errors.New("kcpx: reconnect timeout")
			}
			if err := c.sendControl(pkt); err != nil {
				_ = c.close(false)
				return err
			}
		case <-timeout.C:
			_ = c.close(false)
			return errors.New("kcpx: reconnect timeout")
		case <-c.closed:
			return net.ErrClosed
		}
	}
}

// Close sends a FIN packet and tears the session down locally.
func (c *Conn) Close() error {
	return c.close(true)
}

func (c *Conn) close(sendFIN bool) error {
	var retErr error
	c.closeOnce.Do(func() {
		close(c.closed)

		if c.removeFromOwner != nil {
			c.removeFromOwner()
		}

		if sendFIN {
			_ = c.sendControl(controlPacket{
				Command:     controlFIN,
				Conv:        c.conv,
				ClientNonce: c.clientNonce,
				ServerNonce: c.serverNonce,
			})
		}

		_ = c.session.Close()
		_ = c.pc.Close()

		if c.closeTransport != nil {
			retErr = c.closeTransport()
		}
	})
	return retErr
}

func (c *Conn) identityKey() string {
	return sessionIdentityKey(c.conv, c.clientNonce, c.serverNonce)
}

func (c *Conn) migrateRemote(addr net.Addr) {
	c.remoteMu.Lock()
	c.remote = addr
	c.remoteMu.Unlock()
	c.pc.setRemote(addr)
}

func (c *Conn) markAlive() {
	c.activityMu.Lock()
	c.lastSeen = time.Now()
	c.activityMu.Unlock()
}

func (c *Conn) markSent() {
	c.activityMu.Lock()
	c.lastSend = time.Now()
	c.activityMu.Unlock()
}

func (c *Conn) snapshotActivity() (time.Time, time.Time) {
	c.activityMu.RLock()
	defer c.activityMu.RUnlock()
	return c.lastSeen, c.lastSend
}

func (c *Conn) sendControl(pkt controlPacket) error {
	remote := c.RemoteAddr()
	if remote == nil {
		return net.ErrClosed
	}
	buf := pkt.marshalBinary()

	var err error
	switch {
	case c.transport != nil:
		_, err = c.transport.WriteTo(buf, remote)
	default:
		_, err = c.rawConn.WriteTo(buf, remote)
	}
	if err == nil {
		c.markSent()
	}
	return err
}

func (c *Conn) runHeartbeatLoop() {
	interval := c.opts.HeartbeatInterval
	if interval <= 0 {
		return
	}

	tick := interval / 2
	if tick <= 0 {
		tick = interval
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			lastSeen, lastSend := c.snapshotActivity()
			now := time.Now()

			if c.isClient {
				if now.Sub(lastSeen) > c.opts.HeartbeatTimeout {
					if c.opts.EnableAutoReconnect {
						if err := c.Reconnect(); err == nil {
							continue
						}
					}
					_ = c.close(false)
					return
				}
				if now.Sub(lastSend) >= c.opts.HeartbeatInterval {
					_ = c.sendControl(controlPacket{
						Command:     controlHEARTBEAT,
						Conv:        c.conv,
						ClientNonce: c.clientNonce,
						ServerNonce: c.serverNonce,
					})
				}
				continue
			}

			if now.Sub(lastSeen) > c.opts.HeartbeatTimeout {
				_ = c.close(false)
				return
			}
		case <-c.closed:
			return
		}
	}
}

func (c *Conn) runClientControlLoop() {
	for {
		select {
		case event := <-c.transport.nextEvent():
			if event.err != nil {
				if c.forwardReconnectEvent(event) {
					continue
				}
				if c.opts.EnableAutoReconnect {
					go func() {
						if err := c.Reconnect(); err != nil && !errors.Is(err, net.ErrClosed) {
							_ = c.close(false)
						}
					}()
					continue
				}
				_ = c.close(false)
				return
			}

			if event.control == nil {
				continue
			}
			ctrl := *event.control
			c.markAlive()

			switch ctrl.Command {
			case controlHEARTBEATACK:
			case controlHEARTBEAT:
				_ = c.sendControl(controlPacket{
					Command:     controlHEARTBEATACK,
					Conv:        c.conv,
					ClientNonce: c.clientNonce,
					ServerNonce: c.serverNonce,
				})
			case controlRESYNACK:
				if c.forwardReconnectEvent(event) {
					continue
				}
			case controlFIN:
				_ = c.close(false)
				return
			case controlSYN, controlSYNACK, controlRESYN:
			}
		case <-c.closed:
			return
		}
	}
}

func (c *Conn) forwardReconnectEvent(event clientEvent) bool {
	c.controlMu.Lock()
	ch := c.reconnectCh
	c.controlMu.Unlock()
	if ch == nil {
		return false
	}

	select {
	case ch <- event:
	default:
	}
	return true
}

func sessionIdentityKey(conv uint32, clientNonce, serverNonce uint64) string {
	return fmt.Sprintf("%08x:%016x:%016x", conv, clientNonce, serverNonce)
}
