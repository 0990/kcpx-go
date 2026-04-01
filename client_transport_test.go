package kcpx

import (
	"errors"
	"net"
	"testing"
	"time"
)

type fakePacketConn struct {
	localAddr      net.Addr
	closed         chan struct{}
	dscp           []int
	readBuf        []int
	writeBuf       []int
	failDSCP       bool
	failReadBuffer bool
	failWriteBuf   bool
}

func newFakePacketConn() *fakePacketConn {
	return &fakePacketConn{
		localAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0},
		closed:    make(chan struct{}),
	}
}

func (f *fakePacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	<-f.closed
	return 0, nil, net.ErrClosed
}

func (f *fakePacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	return len(b), nil
}

func (f *fakePacketConn) Close() error {
	select {
	case <-f.closed:
	default:
		close(f.closed)
	}
	return nil
}

func (f *fakePacketConn) LocalAddr() net.Addr {
	return f.localAddr
}

func (f *fakePacketConn) SetDeadline(time.Time) error {
	return nil
}

func (f *fakePacketConn) SetReadDeadline(time.Time) error {
	return nil
}

func (f *fakePacketConn) SetWriteDeadline(time.Time) error {
	return nil
}

func (f *fakePacketConn) SetDSCP(dscp int) error {
	if f.failDSCP {
		return errors.New("set dscp failed")
	}
	f.dscp = append(f.dscp, dscp)
	return nil
}

func (f *fakePacketConn) SetReadBuffer(bytes int) error {
	if f.failReadBuffer {
		return errors.New("set read buffer failed")
	}
	f.readBuf = append(f.readBuf, bytes)
	return nil
}

func (f *fakePacketConn) SetWriteBuffer(bytes int) error {
	if f.failWriteBuf {
		return errors.New("set write buffer failed")
	}
	f.writeBuf = append(f.writeBuf, bytes)
	return nil
}

func TestClientTransportSwapConnReappliesSocketOptions(t *testing.T) {
	oldConn := newFakePacketConn()
	transport := newClientTransport(oldConn, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4000})
	defer transport.Close()

	if err := transport.SetDSCP(46); err != nil {
		t.Fatalf("SetDSCP: %v", err)
	}
	if err := transport.SetReadBuffer(1024); err != nil {
		t.Fatalf("SetReadBuffer: %v", err)
	}
	if err := transport.SetWriteBuffer(2048); err != nil {
		t.Fatalf("SetWriteBuffer: %v", err)
	}

	newConn := newFakePacketConn()
	if err := transport.swapConn(newConn); err != nil {
		t.Fatalf("swapConn: %v", err)
	}

	select {
	case <-oldConn.closed:
	default:
		t.Fatal("old conn was not closed")
	}

	if len(newConn.dscp) != 1 || newConn.dscp[0] != 46 {
		t.Fatalf("unexpected DSCP reapply: %v", newConn.dscp)
	}
	if len(newConn.readBuf) != 1 || newConn.readBuf[0] != 1024 {
		t.Fatalf("unexpected read buffer reapply: %v", newConn.readBuf)
	}
	if len(newConn.writeBuf) != 1 || newConn.writeBuf[0] != 2048 {
		t.Fatalf("unexpected write buffer reapply: %v", newConn.writeBuf)
	}
}

func TestClientTransportSwapConnFailsWhenSocketOptionsCannotBeReapplied(t *testing.T) {
	oldConn := newFakePacketConn()
	transport := newClientTransport(oldConn, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4000})
	defer transport.Close()

	if err := transport.SetReadBuffer(1024); err != nil {
		t.Fatalf("SetReadBuffer: %v", err)
	}

	newConn := newFakePacketConn()
	newConn.failReadBuffer = true
	if err := transport.swapConn(newConn); err == nil {
		t.Fatal("expected swapConn to fail")
	}

	if got := transport.currentConn(); got != oldConn {
		t.Fatalf("transport switched conn on failure: got=%T want old conn", got)
	}

	select {
	case <-newConn.closed:
	default:
		t.Fatal("new conn was not closed after failed reapply")
	}
}
