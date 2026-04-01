package kcpx

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestDialAcceptAndData(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverConnCh := make(chan *Conn, 1)
	serverErrCh := make(chan error, 1)
	go func() {
		conn, err := listener.AcceptKCP()
		if err != nil {
			serverErrCh <- err
			return
		}
		serverConnCh <- conn
	}()

	clientConn, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	var serverConn *Conn
	select {
	case err := <-serverErrCh:
		t.Fatalf("accept: %v", err)
	case serverConn = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("accept timeout")
	}
	defer serverConn.Close()

	serverConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := clientConn.Write([]byte("ping")); err != nil {
		t.Fatalf("client write: %v", err)
	}

	buf := make([]byte, 16)
	n, err := serverConn.Read(buf)
	if err != nil {
		t.Fatalf("server read: %v", err)
	}
	if got := string(buf[:n]); got != "ping" {
		t.Fatalf("server read got %q", got)
	}

	clientConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := serverConn.Write([]byte("pong")); err != nil {
		t.Fatalf("server write: %v", err)
	}

	n, err = clientConn.Read(buf)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if got := string(buf[:n]); got != "pong" {
		t.Fatalf("client read got %q", got)
	}
}

func TestFINClosesPeerRead(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverConnCh := make(chan *Conn, 1)
	go func() {
		conn, err := listener.AcceptKCP()
		if err == nil {
			serverConnCh <- conn
		}
	}()

	clientConn, err := Dial(listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	var serverConn *Conn
	select {
	case serverConn = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("accept timeout")
	}
	defer serverConn.Close()

	if err := clientConn.Close(); err != nil {
		t.Fatalf("client close: %v", err)
	}

	serverConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, err = serverConn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("expected read to fail after FIN")
	}
	if !errors.Is(err, io.ErrClosedPipe) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("unexpected read error: %v", err)
	}
}

func TestHeartbeatKeepsIdleConnectionAlive(t *testing.T) {
	opts := DefaultOptions()
	opts.HeartbeatInterval = 50 * time.Millisecond
	opts.HeartbeatTimeout = 200 * time.Millisecond

	listener, err := ListenWithOptions("127.0.0.1:0", opts)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverConnCh := make(chan *Conn, 1)
	go func() {
		conn, err := listener.AcceptKCP()
		if err == nil {
			serverConnCh <- conn
		}
	}()

	clientConn, err := DialWithOptions(listener.Addr().String(), opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	var serverConn *Conn
	select {
	case serverConn = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("accept timeout")
	}
	defer serverConn.Close()

	time.Sleep(500 * time.Millisecond)

	serverConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := clientConn.Write([]byte("idle-ok")); err != nil {
		t.Fatalf("client write after idle: %v", err)
	}

	buf := make([]byte, 16)
	n, err := serverConn.Read(buf)
	if err != nil {
		t.Fatalf("server read after idle: %v", err)
	}
	if got := string(buf[:n]); got != "idle-ok" {
		t.Fatalf("server read got %q", got)
	}
}

func TestReconnectMigratesSession(t *testing.T) {
	opts := DefaultOptions()
	opts.HeartbeatInterval = 100 * time.Millisecond
	opts.HeartbeatTimeout = 500 * time.Millisecond

	listener, err := ListenWithOptions("127.0.0.1:0", opts)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverConnCh := make(chan *Conn, 1)
	go func() {
		conn, err := listener.AcceptKCP()
		if err == nil {
			serverConnCh <- conn
		}
	}()

	clientConn, err := DialWithOptions(listener.Addr().String(), opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	var serverConn *Conn
	select {
	case serverConn = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("accept timeout")
	}
	defer serverConn.Close()

	oldClientAddr := clientConn.LocalAddr().String()
	oldPort := clientConn.LocalAddr().(*net.UDPAddr).Port
	if err := clientConn.Reconnect(); err != nil {
		t.Fatalf("reconnect: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		currentPort := clientConn.LocalAddr().(*net.UDPAddr).Port
		serverPort := 0
		if serverConn.RemoteAddr() != nil {
			serverPort = serverConn.RemoteAddr().(*net.UDPAddr).Port
		}
		if currentPort != oldPort && serverPort == currentPort {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server remote addr not migrated, old=%s current=%s server=%v", oldClientAddr, clientConn.LocalAddr(), serverConn.RemoteAddr())
		}
		time.Sleep(10 * time.Millisecond)
	}

	serverConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := clientConn.Write([]byte("after-reconnect")); err != nil {
		t.Fatalf("client write: %v", err)
	}

	buf := make([]byte, 32)
	n, err := serverConn.Read(buf)
	if err != nil {
		t.Fatalf("server read: %v", err)
	}
	if got := string(buf[:n]); got != "after-reconnect" {
		t.Fatalf("server read got %q", got)
	}

	clientConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := serverConn.Write([]byte("ack")); err != nil {
		t.Fatalf("server write: %v", err)
	}
	n, err = clientConn.Read(buf)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if got := string(buf[:n]); got != "ack" {
		t.Fatalf("client read got %q", got)
	}
}

func TestClientSessionSocketSettersSurviveReconnect(t *testing.T) {
	opts := DefaultOptions()
	opts.HeartbeatInterval = 100 * time.Millisecond
	opts.HeartbeatTimeout = 500 * time.Millisecond

	listener, err := ListenWithOptions("127.0.0.1:0", opts)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverConnCh := make(chan *Conn, 1)
	go func() {
		conn, err := listener.AcceptKCP()
		if err == nil {
			serverConnCh <- conn
		}
	}()

	clientConn, err := DialWithOptions(listener.Addr().String(), opts)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()

	var serverConn *Conn
	select {
	case serverConn = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("accept timeout")
	}
	defer serverConn.Close()

	if err := clientConn.Session().SetDSCP(46); err != nil {
		t.Fatalf("SetDSCP: %v", err)
	}
	if err := clientConn.Session().SetReadBuffer(4 * 1024 * 1024); err != nil {
		t.Fatalf("SetReadBuffer: %v", err)
	}
	if err := clientConn.Session().SetWriteBuffer(4 * 1024 * 1024); err != nil {
		t.Fatalf("SetWriteBuffer: %v", err)
	}

	if err := clientConn.Reconnect(); err != nil {
		t.Fatalf("reconnect: %v", err)
	}

	serverConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := clientConn.Write([]byte("after-socket-setters")); err != nil {
		t.Fatalf("client write: %v", err)
	}

	buf := make([]byte, 64)
	n, err := serverConn.Read(buf)
	if err != nil {
		t.Fatalf("server read: %v", err)
	}
	if got := string(buf[:n]); got != "after-socket-setters" {
		t.Fatalf("server read got %q", got)
	}

	clientConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := serverConn.Write([]byte("ack")); err != nil {
		t.Fatalf("server write: %v", err)
	}
	n, err = clientConn.Read(buf)
	if err != nil {
		t.Fatalf("client read: %v", err)
	}
	if got := string(buf[:n]); got != "ack" {
		t.Fatalf("client read got %q", got)
	}
}
