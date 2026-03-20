package kcpx

import (
	"time"

	kcp "github.com/xtaci/kcp-go/v5"
)

const (
	defaultAcceptBacklog          = 128
	defaultPacketQueueSize        = 1024
	defaultHandshakeTimeout       = 10 * time.Second
	defaultHandshakeRetryInterval = 500 * time.Millisecond
	defaultHandshakeMaxRetries    = 20
	defaultHeartbeatInterval      = 10 * time.Second
	defaultHeartbeatTimeout       = 30 * time.Second
	defaultReconnectRetryInterval = 500 * time.Millisecond
	defaultReconnectMaxRetries    = 20
)

// Options configures the KCPX wrapper.
type Options struct {
	BlockCrypt             kcp.BlockCrypt
	DataShards             int
	ParityShards           int
	HandshakeTimeout       time.Duration
	HandshakeRetryInterval time.Duration
	HandshakeMaxRetries    int
	HeartbeatInterval      time.Duration
	HeartbeatTimeout       time.Duration
	ReconnectRetryInterval time.Duration
	ReconnectMaxRetries    int
	EnableAutoReconnect    bool
}

// DefaultOptions returns a usable default configuration.
func DefaultOptions() Options {
	return Options{
		HandshakeTimeout:       defaultHandshakeTimeout,
		HandshakeRetryInterval: defaultHandshakeRetryInterval,
		HandshakeMaxRetries:    defaultHandshakeMaxRetries,
		HeartbeatInterval:      defaultHeartbeatInterval,
		HeartbeatTimeout:       defaultHeartbeatTimeout,
		ReconnectRetryInterval: defaultReconnectRetryInterval,
		ReconnectMaxRetries:    defaultReconnectMaxRetries,
		EnableAutoReconnect:    true,
	}
}

func normalizeOptions(opts Options) Options {
	def := DefaultOptions()
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = def.HandshakeTimeout
	}
	if opts.HandshakeRetryInterval <= 0 {
		opts.HandshakeRetryInterval = def.HandshakeRetryInterval
	}
	if opts.HandshakeMaxRetries <= 0 {
		opts.HandshakeMaxRetries = def.HandshakeMaxRetries
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = def.HeartbeatInterval
	}
	if opts.HeartbeatTimeout <= 0 {
		opts.HeartbeatTimeout = def.HeartbeatTimeout
	}
	if opts.ReconnectRetryInterval <= 0 {
		opts.ReconnectRetryInterval = def.ReconnectRetryInterval
	}
	if opts.ReconnectMaxRetries <= 0 {
		opts.ReconnectMaxRetries = def.ReconnectMaxRetries
	}
	return opts
}
