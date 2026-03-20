package kcpx

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
)

var errInvalidControlPacket = errors.New("kcpx: invalid control packet")

var controlMagic = [4]byte{'K', 'C', 'P', 'X'}

const (
	controlVersion    = 1
	controlPacketSize = 28
)

type controlCommand uint8

const (
	controlSYN controlCommand = 1 + iota
	controlSYNACK
	controlFIN
	controlRESYN
	controlRESYNACK
)

const (
	controlHEARTBEAT    controlCommand = 10
	controlHEARTBEATACK controlCommand = 11
)

type controlPacket struct {
	Command     controlCommand
	Conv        uint32
	ClientNonce uint64
	ServerNonce uint64
}

func (p controlPacket) marshalBinary() []byte {
	buf := make([]byte, controlPacketSize)
	copy(buf[:4], controlMagic[:])
	buf[4] = controlVersion
	buf[5] = byte(p.Command)
	binary.LittleEndian.PutUint16(buf[6:8], 0)
	binary.LittleEndian.PutUint32(buf[8:12], p.Conv)
	binary.LittleEndian.PutUint64(buf[12:20], p.ClientNonce)
	binary.LittleEndian.PutUint64(buf[20:28], p.ServerNonce)
	return buf
}

func parseControlPacket(buf []byte) (controlPacket, bool) {
	if len(buf) != controlPacketSize {
		return controlPacket{}, false
	}
	if !bytes.Equal(buf[:4], controlMagic[:]) {
		return controlPacket{}, false
	}
	if buf[4] != controlVersion {
		return controlPacket{}, false
	}

	pkt := controlPacket{
		Command:     controlCommand(buf[5]),
		Conv:        binary.LittleEndian.Uint32(buf[8:12]),
		ClientNonce: binary.LittleEndian.Uint64(buf[12:20]),
		ServerNonce: binary.LittleEndian.Uint64(buf[20:28]),
	}
	switch pkt.Command {
	case controlSYN, controlSYNACK, controlFIN, controlRESYN, controlRESYNACK, controlHEARTBEAT, controlHEARTBEATACK:
		return pkt, true
	default:
		return controlPacket{}, false
	}
}

func clonePacket(buf []byte) []byte {
	cp := make([]byte, len(buf))
	copy(cp, buf)
	return cp
}

func randomUint32() (uint32, error) {
	var v uint32
	if err := binary.Read(rand.Reader, binary.LittleEndian, &v); err != nil {
		return 0, err
	}
	return v, nil
}

func randomUint64() (uint64, error) {
	var v uint64
	if err := binary.Read(rand.Reader, binary.LittleEndian, &v); err != nil {
		return 0, err
	}
	return v, nil
}

func resolveUDPAddr(addr string) (*net.UDPAddr, error) {
	return net.ResolveUDPAddr("udp", addr)
}
