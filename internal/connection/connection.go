package connection

import (
	"fmt"
	"log"
	"net"
)

type Connection struct {
	conn *net.UDPConn
}


func (c *Connection) Close() error {
	return c.conn.Close()
}

func (c *Connection) Send(data []byte) error {
	_, err := c.conn.Write(data)
	return err
}

func (c *Connection) Receive(buf []byte) (int, error) {
	n, _, err := c.conn.ReadFromUDP(buf)
	return n, err
}

func Connect(url string) (*Connection, error) {
	// Send SYN
	serverAddr, err := net.ResolveUDPAddr("udp", url)
	if err != nil {
		log.Fatalf("Failed to resolve server address: %v", err)
		return nil, err
	}

	conn, err := net.DialUDP("udp", nil, serverAddr)
	if err != nil {
		log.Fatalf("Failed to connect to server: %v", err)
		return nil, err
	}

	header := &Header{
		SeqNum: 1000,
		AckNum: 0,
		WindowSize: 4096,
		Flags: FlagSYN,
	}

	packetBytes, err := header.Serialize()
	if err != nil {
		log.Fatalf("Failed to serialize SYN header: %v", err)
		return nil, err
	}

	_, err = conn.Write(packetBytes)
	if err != nil {
		log.Fatalf("Failed to send SYN packet: %v", err)
		return nil, err
	}

	// Wait for SYN-ACK
	buf := make([]byte, 1024)
	n, _, err := conn.ReadFromUDP(buf)
	if err != nil {
		log.Fatalf("Failed to read SYN-ACK packet: %v", err)
		return nil, err
	}

	// Parse SYN-ACK
	synAckHeader, err := ParseHeader(buf[:n])
	if err != nil {
		log.Fatalf("Failed to parse SYN-ACK header: %v", err)
		return nil, err
	}

	if synAckHeader.Flags&FlagSYN == 0 || synAckHeader.Flags&FlagACK == 0 {
		log.Fatalf("Invalid SYN-ACK packet: missing SYN or ACK flag")
		return nil, fmt.Errorf("invalid SYN-ACK packet")
	}

	log.Printf("Received SYN-ACK: SeqNum=%d, AckNum=%d, WindowSize=%d", synAckHeader.SeqNum, synAckHeader.AckNum, synAckHeader.WindowSize)

	// Send ACK
	ackHeader := &Header{
		SeqNum: synAckHeader.AckNum,
		AckNum: synAckHeader.SeqNum + 1,
		WindowSize: 4096,
		Flags: FlagACK,
	}

	ackPacketBytes, err := ackHeader.Serialize()
	if err != nil {
		log.Fatalf("Failed to serialize ACK header: %v", err)
		return nil, err
	}

	_, err = conn.Write(ackPacketBytes)
	if err != nil {
		log.Fatalf("Failed to send ACK packet: %v", err)
		return nil, err
	}

	log.Printf("Connection established with server at %s", url)

	return &Connection{
		conn: conn,
	}, nil
}

func Listen(url string) (*Connection, error) {
	addr, err := net.ResolveUDPAddr("udp", url)
	if err != nil {
		log.Fatalf("Failed to resolve address: %v", err)
		return nil, err
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on address: %v", err)
		return nil, err
	}

	log.Printf("Listening for connections on %s", url)

	return &Connection{
		conn: conn,
	}, nil
}