package kcpx

import (
	"net"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

type setDSCP interface {
	SetDSCP(int) error
}

type setReadBuffer interface {
	SetReadBuffer(int) error
}

type setWriteBuffer interface {
	SetWriteBuffer(int) error
}

func applySocketDSCP(conn net.PacketConn, dscp int) error {
	if conn == nil {
		return net.ErrClosed
	}
	if setter, ok := conn.(setDSCP); ok {
		return setter.SetDSCP(dscp)
	}
	if nc, ok := conn.(net.Conn); ok {
		var succeed bool
		if err := ipv4.NewConn(nc).SetTOS(dscp << 2); err == nil {
			succeed = true
		}
		if err := ipv6.NewConn(nc).SetTrafficClass(dscp); err == nil {
			succeed = true
		}
		if succeed {
			return nil
		}
	}
	return errInvalidOperation
}

func applySocketReadBuffer(conn net.PacketConn, bytes int) error {
	if conn == nil {
		return net.ErrClosed
	}
	if setter, ok := conn.(setReadBuffer); ok {
		return setter.SetReadBuffer(bytes)
	}
	return errInvalidOperation
}

func applySocketWriteBuffer(conn net.PacketConn, bytes int) error {
	if conn == nil {
		return net.ErrClosed
	}
	if setter, ok := conn.(setWriteBuffer); ok {
		return setter.SetWriteBuffer(bytes)
	}
	return errInvalidOperation
}
