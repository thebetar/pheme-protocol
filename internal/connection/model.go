package connection

import (
	"fmt"
	"log"
	"net"
	"time"
)

type Connection struct {
	conn   *net.UDPConn
	addr   *net.UDPAddr // Server connection uses this to reply to client
	seqNum uint32
	ackNum uint32
}

func (c *Connection) Close() error {
	return c.conn.Close()
}

func (c *Connection) SendSyn() error {
	syncHeader := &Header{
		SeqNum:     c.seqNum,
		AckNum:     c.ackNum,
		WindowSize: 4096,
		Flags:      FlagSYN,
	}
	syncBytes, err := syncHeader.Serialize()
	if err != nil {
		return err
	}

	log.Printf("Sent SYN: SeqNum=%d", syncHeader.SeqNum)

	if c.addr != nil {
		_, err = c.conn.WriteToUDP(syncBytes, c.addr)
	} else {
		_, err = c.conn.Write(syncBytes)
	}
	
	// A SYN flag consumes one sequence number, just like bytes of data.
	// Therefore, we increment our sequence number so the other side can acknowledge it.
	c.seqNum++

	return err
}

func (c *Connection) ReceiveSyn() (*Header, *net.UDPAddr, error) {
	buf := make([]byte, 1024)
	n, clientAddr, err := c.conn.ReadFromUDP(buf)
	if err != nil {
		return nil, nil, err
	}
	
	synHeader, err := ParseHeader(buf[:n])
	if err != nil {
		return nil, nil, err
	}

	if synHeader.Flags&FlagSYN == 0 {
		return nil, nil, fmt.Errorf("expected SYN packet")
	}

	c.addr = clientAddr // Store client address for future communication

	log.Printf("Received SYN: SeqNum=%d", synHeader.SeqNum)

	// Since we received a SYN packet, which consumes one sequence number,
	// we want to acknowledge the next expected sequence number (SeqNum + 1).
	c.ackNum = synHeader.SeqNum + 1

	return synHeader, clientAddr, nil
}

func (c *Connection) SendSyncAck() error {
	syncAckHeader := &Header{
		SeqNum:     c.seqNum,
		AckNum:     c.ackNum,
		WindowSize: 4096,
		Flags:      FlagSYN | FlagACK,
	}
	syncAckBytes, err := syncAckHeader.Serialize()
	if err != nil {
		return err
	}

	log.Printf("Sent SYN-ACK: SeqNum=%d, AckNum=%d", syncAckHeader.SeqNum, syncAckHeader.AckNum)

	if c.addr != nil {
		_, err = c.conn.WriteToUDP(syncAckBytes, c.addr)
	} else {
		_, err = c.conn.Write(syncAckBytes)
	}
	
	// The SYN part of the SYN-ACK also consumes one sequence number.
	c.seqNum++

	return err
}

func (c *Connection) ReceiveSyncAck() (*Header, error) {
	buf := make([]byte, 1024)
	n, _, err := c.conn.ReadFromUDP(buf)
	if err != nil {
		return nil, err
	}

	synAckHeader, err := ParseHeader(buf[:n])
	if err != nil {
		return nil, err
	}

	if synAckHeader.Flags&FlagSYN == 0 || synAckHeader.Flags&FlagACK == 0 {
		return nil, fmt.Errorf("invalid SYN-ACK packet: missing SYN or ACK flag")
	}

	log.Printf("Received SYN-ACK: SeqNum=%d, AckNum=%d", synAckHeader.SeqNum, synAckHeader.AckNum)

	// Ensure they acknowledged our previous SYN
	if synAckHeader.AckNum != c.seqNum {
		return nil, fmt.Errorf("unexpected ACK number: got %d, expected %d", synAckHeader.AckNum, c.seqNum)
	}

	// We got an ACK for our SYN, and we must acknowledge their SYN.
	// Their SYN consumes one sequence number, so we expect SeqNum + 1 next.
	c.ackNum = synAckHeader.SeqNum + 1

	return synAckHeader, nil
}

func (c *Connection) SendAck() error {
	ackHeader := &Header{
		SeqNum:     c.seqNum,
		AckNum:     c.ackNum, // Points to the next sequence number we expect
		WindowSize: 4096,
		Flags:      FlagACK,
	}
	ackBytes, err := ackHeader.Serialize()
	if err != nil {
		return err
	}

	log.Printf("Sent ACK: SeqNum=%d, AckNum=%d", ackHeader.SeqNum, ackHeader.AckNum)

	if c.addr != nil {
		_, err = c.conn.WriteToUDP(ackBytes, c.addr)
	} else {
		_, err = c.conn.Write(ackBytes)
	}
	
	// An ACK without any payload does NOT consume a sequence number.
	// So we don't increment c.seqNum here.
	return err
}

func (c *Connection) ReceiveAck(expectedAckNum uint32) (*Header, error) {
	buff := make([]byte, 1024)
	n, _, err := c.conn.ReadFromUDP(buff)
	if err != nil {
		return nil, err
	}

	ackHeader, err := ParseHeader(buff[:n])
	if err != nil {
		return nil, err
	}

	if ackHeader.Flags&FlagACK == 0 {
		return nil, fmt.Errorf("unexpected ACK: SeqNum=%d, AckNum=%d", ackHeader.SeqNum, ackHeader.AckNum)
	}

	if expectedAckNum != 0 && ackHeader.AckNum != expectedAckNum {
		return nil, fmt.Errorf("unexpected ACK number: got %d, expected %d", ackHeader.AckNum, expectedAckNum)
	}

	log.Printf("Received ACK: SeqNum=%d, AckNum=%d", ackHeader.SeqNum, ackHeader.AckNum)
	return ackHeader, nil
}

func (c *Connection) Send(data []byte) error {
	header := &Header{
		SeqNum:     c.seqNum,
		AckNum:     c.ackNum,
		WindowSize: 4096,
		Flags:      0, // Data frame (no SYN/ACK/FIN just for data, or we could set ACK)
	}

	headerBytes, err := header.Serialize()
	if err != nil {
		return err
	}
	packet := append(headerBytes, data...)

	for {
		if c.addr != nil {
			_, err = c.conn.WriteToUDP(packet, c.addr)
		} else {
			_, err = c.conn.Write(packet)
		}
		if err != nil {
			return err
		}

		// Wait for ACK
		c.conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		buf := make([]byte, 1024)
		var n int
		if c.addr != nil {
			n, _, err = c.conn.ReadFromUDP(buf)
		} else {
			n, err = c.conn.Read(buf)
		}

		c.conn.SetReadDeadline(time.Time{}) // Clear deadline

		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				// Timeout, retransmit
				log.Println("Send timeout, retransmitting...")
				continue
			}
			return err
		}

		ackHeader, err := ParseHeader(buf[:n])
		if err == nil && ackHeader.Flags&FlagACK != 0 && ackHeader.AckNum == c.seqNum+uint32(len(data)) {
			// Found matching ACK
			c.seqNum += uint32(len(data))
			c.ackNum = ackHeader.SeqNum
			break
		}
	}
	return nil
}

func (c *Connection) Receive(buf []byte) (int, error) {
	for {
		var n int
		var err error
		var remoteAddr *net.UDPAddr

		receiveBuf := make([]byte, 2048)
		if c.addr != nil {
			n, remoteAddr, err = c.conn.ReadFromUDP(receiveBuf)
			if remoteAddr != nil && c.addr.String() != remoteAddr.String() {
				continue // Ignore packets from other clients
			}
		} else {
			n, err = c.conn.Read(receiveBuf)
		}

		if err != nil {
			return 0, err
		}

		header, err := ParseHeader(receiveBuf[:n])
		if err != nil {
			continue
		}

		dataLen := n - 11 // 11 is the length of the header
		if dataLen > 0 {
			// Acknowledge the received data
			c.ackNum = header.SeqNum + uint32(dataLen)
			c.seqNum = header.AckNum

			ackHeader := &Header{
				SeqNum:     c.seqNum,
				AckNum:     c.ackNum,
				WindowSize: 4096,
				Flags:      FlagACK,
			}
			ackBytes, _ := ackHeader.Serialize()
			log.Printf("Sent ACK: SeqNum=%d, AckNum=%d", ackHeader.SeqNum, ackHeader.AckNum)
			if c.addr != nil {
				c.conn.WriteToUDP(ackBytes, c.addr)
			} else {
				c.conn.Write(ackBytes)
			}

			copied := copy(buf, receiveBuf[11:n])
			return copied, nil
		}
	}
}
