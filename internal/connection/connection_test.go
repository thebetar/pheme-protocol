package connection

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// getFreePort asks the kernel for a free open port that is ready to use.
func getFreePort() (string, error) {
	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}

	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

func TestConnectAndListen(t *testing.T) {
	// 1. Get a random free port on localhost
	serverUrl, err := getFreePort()
	if err != nil {
		t.Fatalf("Failed to get free port: %v", err)
	}

	errChan := make(chan error, 1) // Buffered channel for server loop

	// 2. Start the server (Listen) asynchronously
	go func() {
		serverConn, err := Listen(serverUrl)
		if err != nil {
			errChan <- err
			return
		}

		// Receive data
		buf := make([]byte, 1024)
		n, err := serverConn.Receive(buf)
		if err != nil {
			errChan <- err
			return
		}

		if !bytes.Equal(buf[:n], []byte("hello test")) {
			errChan <- err
		}

		// Wait for the client to close (receive EOF)
		_, err = serverConn.Receive(buf)
		if err == nil || err.Error() != "EOF" {
			errChan <- err
			return
		}

		// Close connection
		err = serverConn.Close()
		errChan <- err
	}()

	// Allow a tiny bit of time for the server to bind
	time.Sleep(50 * time.Millisecond)

	// 3. Connect client 
	clientConn, err := Connect(serverUrl)
	if err != nil {
		t.Fatalf("Client failed to connect: %v", err)
	}

	// 4. Send from client
	err = clientConn.Send([]byte("hello test"))
	if err != nil {
		t.Fatalf("Client failed to send: %v", err)
	}

	// 5. Close client
	err = clientConn.Close()
	if err != nil {
		t.Fatalf("Client failed to close: %v", err)
	}

	// 6. Wait for the server to complete or error out
	serverErr := <-errChan
	if serverErr != nil && serverErr.Error() != "EOF" {
		t.Fatalf("Server loop encountered an error: %v", serverErr)
	}
}
