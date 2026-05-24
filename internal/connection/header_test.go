package connection

import (
	"testing"
)

func TestHeaderSerializeAndParse(t *testing.T) {
	header := &Header{
		SeqNum:     123456789,
		AckNum:     987654321,
		WindowSize: 4096,
		Flags:      FlagSYN | FlagACK,
	}

	serialized, err := header.Serialize()
	if err != nil {
		t.Fatalf("Serialize failed: %v", err)
	}

	if len(serialized) != 11 {
		t.Fatalf("Expected serialized length to be 11, got %d", len(serialized))
	}

	parsedHeader, err := ParseHeader(serialized)
	if err != nil {
		t.Fatalf("ParseHeader failed: %v", err)
	}

	if parsedHeader.SeqNum != header.SeqNum {
		t.Errorf("Expected SeqNum %d, got %d", header.SeqNum, parsedHeader.SeqNum)
	}

	if parsedHeader.AckNum != header.AckNum {
		t.Errorf("Expected AckNum %d, got %d", header.AckNum, parsedHeader.AckNum)
	}

	if parsedHeader.WindowSize != header.WindowSize {
		t.Errorf("Expected WindowSize %d, got %d", header.WindowSize, parsedHeader.WindowSize)
	}

	if parsedHeader.Flags != header.Flags {
		t.Errorf("Expected Flags %d, got %d", header.Flags, parsedHeader.Flags)
	}
}

func TestParseHeaderTooShort(t *testing.T) {
	data := make([]byte, 10) // Should be at least 11
	_, err := ParseHeader(data)
	if err == nil {
		t.Fatal("Expected error when parsing data that is too short")
	}
}
