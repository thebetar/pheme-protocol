package connection

import (
	"fmt"
	"log"
	"net"
	"time"
)

type Connection struct {
	conn       *net.UDPConn
	addr       *net.UDPAddr // Server connection uses this to reply to client
	seqNum     uint32
	ackNum     uint32
	finReceived bool
}

func (c *Connection) Close() error {
	err := c.SendFin()

	if err != nil {
		log.Printf("Failed to send FIN: %v", err)
	}

	err = c.ReceiveAck()

	if err != nil {
		log.Printf("Failed to receive FIN-ACK: %v", err)
	}

	if !c.finReceived {
		err = c.ReceiveFin()
		if err != nil {
			log.Printf("Failed to receive FIN: %v", err)
		}
	}

	if c.addr != nil {
		log.Printf("Connection closed with %s", c.addr.String())
	}
	return c.conn.Close()
}

func (c *Connection) SendSyn() error {
	err := c.SendFlag(FlagSYN, "SYN")

	if err != nil {
		log.Printf("Failed to send SYN: %v", err)
		return err
	}

	return nil
}

func (c *Connection) ReceiveSyn() error {
	_, addr, err := c.ReceiveFlag(FlagSYN, "SYN", 0)

	if err != nil {
		log.Printf("Failed to receive SYN: %v", err)
		return err
	}

	// After receiving SYN, we should set the client's address for future communication
	c.addr = addr

	return nil
}

func (c *Connection) SendSyncAck() error {
	err := c.SendFlag(FlagSYN|FlagACK, "SYN-ACK")

	if err != nil {
		log.Printf("Failed to send SYN-ACK: %v", err)
		return err
	}

	return nil
}

func (c *Connection) ReceiveSyncAck() error {
	_, _, err := c.ReceiveFlag(FlagSYN|FlagACK, "SYN-ACK", 5*time.Second)

	if err != nil {
		log.Printf("Failed to receive SYN-ACK: %v", err)
		return err
	}

	return nil
}

func (c *Connection) SendAck() error {
	err := c.SendFlag(FlagACK, "ACK")

	if err != nil {
		log.Printf("Failed to send ACK: %v", err)
		return err
	}

	return nil
}

func (c *Connection) ReceiveAck() error {
	_, _, err := c.ReceiveFlag(FlagACK, "ACK", 3*time.Second)

	if err != nil {
		log.Printf("Failed to receive ACK: %v", err)
		return err
	}

	return nil
}

func (c *Connection) SendFin() error {
	err := c.SendFlag(FlagFIN, "FIN")

	if err != nil {
		log.Printf("Failed to send FIN: %v", err)
		return err
	}

	return nil
}

func (c *Connection) ReceiveFin() error {
	_, _, err := c.ReceiveFlag(FlagFIN, "FIN", 3*time.Second)

	if err != nil {
		log.Printf("Failed to receive FIN: %v", err)
		return err
	}

	c.finReceived = true

	// After receiving FIN, we should acknowledge it
	err = c.SendAck()
	if err != nil {
		log.Printf("Failed to send ACK for FIN: %v", err)
	}

	return nil
}

func (c *Connection) SendFlag(flags uint8, text string) error {
	header := &Header{
		SeqNum:     c.seqNum,
		AckNum:     c.ackNum,
		WindowSize: 4096,
		Flags:      flags,
	}
	headerBytes, err := header.Serialize()
	if err != nil {
		return err
	}

	log.Printf("Sent %s: SeqNum=%d, AckNum=%d", text, header.SeqNum, header.AckNum)

	if c.addr != nil {
		_, err = c.conn.WriteToUDP(headerBytes, c.addr)
	} else {
		_, err = c.conn.Write(headerBytes)
	}
	
	c.seqNum++ // Control flags consume one sequence number

	return err
}

func (c *Connection) ReceiveFlag(expectedFlags uint8, text string, timeout time.Duration) (*Header, *net.UDPAddr, error) {
	buf := make([]byte, 1024)

	if timeout > 0 {
		c.conn.SetReadDeadline(time.Now().Add(timeout))
	} else {
		c.conn.SetReadDeadline(time.Time{}) // No deadline
	}
	n, addr, err := c.conn.ReadFromUDP(buf)
	c.conn.SetReadDeadline(time.Time{}) // Clear deadline immediately after read

	if err != nil {
		return nil, nil, err
	}

	header, err := ParseHeader(buf[:n])
	if err != nil {
		return nil, nil, err
	}

	if header.Flags&expectedFlags == 0 {
		return nil, nil, fmt.Errorf("unexpected %s: SeqNum=%d, AckNum=%d", text, header.SeqNum, header.AckNum)
	}

	log.Printf("Received %s: SeqNum=%d, AckNum=%d", text, header.SeqNum, header.AckNum)

	// Acknowledge the control flag by acknowledging the next expected sequence number
	c.ackNum = header.SeqNum + 1

	return header, addr, nil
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

		if header.Flags&FlagFIN != 0 {
			log.Printf("Received FIN: SeqNum=%d, AckNum=%d", header.SeqNum, header.AckNum)
			c.ackNum = header.SeqNum + 1 // FIN consumes a sequence number
			c.finReceived = true
			c.SendAck()
			return 0, fmt.Errorf("EOF")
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
