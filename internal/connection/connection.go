package connection

import (
	"log"
	"net"
)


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

	log.Printf("Connected to server at %s", url)

	connection := &Connection{
		conn:   conn,
		addr:   nil,
		seqNum: 1000, // Initial sequence number
		ackNum: 0,
	}

	err = connection.SendSyn() // Send SYN
	if err != nil {
		log.Fatalf("Failed to send SYN: %v", err)
		return nil, err
	}

	// Wait for SYN-ACK
	err = connection.ReceiveSyncAck()
	if err != nil {
		log.Fatalf("Failed to receive SYN-ACK: %v", err)
		return nil, err
	}

	// Send ACK acknowledging the SYN-ACK
	err = connection.SendAck()
	if err != nil {
		log.Fatalf("Failed to send ACK: %v", err)
		return nil, err
	}

	log.Printf("Connection established with server at %s", url)

	return connection, nil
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

	connection := &Connection{
		conn:   conn,
		addr:   nil, // Will be set when we receive the SYN
		seqNum: 2000, // Initial sequence number for server
		ackNum: 0,
	}

	log.Printf("Listening for connections on %s", url)

	// Wait for SYN
	err = connection.ReceiveSyn()
	if err != nil {
		log.Fatalf("Failed to receive SYN: %v", err)
		return nil, err
	}

	// Send SYN-ACK
	err = connection.SendSyncAck()
	if err != nil {
		log.Fatalf("Failed to send SYN-ACK: %v", err)
		return nil, err
	}

	// Wait for ACK
	err = connection.ReceiveAck()
	if err != nil {
		log.Fatalf("Failed to receive ACK: %v", err)
		return nil, err
	}

	log.Printf("Connection established with client at %s", connection.addr.String())

	return connection, nil
}