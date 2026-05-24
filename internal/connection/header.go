package connection

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

const (
	FlagSYN uint8 = 1 << iota
	FlagACK
	FlagFIN
)

type Header struct {
	SeqNum uint32
	AckNum uint32
	WindowSize uint16
	Flags uint8
}

func (header *Header) Serialize() ([]byte, error) {
	buf := new(bytes.Buffer)

	err := binary.Write(buf, binary.BigEndian, header.SeqNum)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.BigEndian, header.AckNum)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.BigEndian, header.WindowSize)
	if err != nil {
		return nil, err
	}

	err = buf.WriteByte(header.Flags)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func ParseHeader(data []byte) (*Header, error) {
	if len(data) < 13 {
		return nil, fmt.Errorf("data too short to be a valid header")
	}

	header := &Header{}

	buf := bytes.NewReader(data)

	err := binary.Read(buf, binary.BigEndian, &header.SeqNum)
	if err != nil {
		return nil, err
	}

	err = binary.Read(buf, binary.BigEndian, &header.AckNum)
	if err != nil {
		return nil, err
	}

	err = binary.Read(buf, binary.BigEndian, &header.WindowSize)
	if err != nil {
		return nil, err
	}

	flagsByte, err := buf.ReadByte()
	if err != nil {
		return nil, err
	}
	header.Flags = flagsByte

	return header, nil
}