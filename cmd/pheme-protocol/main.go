package main

import (
	"bufio"
	"log"
	"os"
	"pheme-protocol/internal/connection"
)

func sender(url string) {
	conn, err := connection.Connect(url)
	if err != nil {
		panic("Failed to establish connection: " + err.Error())
	}

	defer conn.Close()

	for true {
		log.Print("Enter message to send (or 'exit' to quit): ")

		text_input := bufio.NewReader(os.Stdin)
		text, _ := text_input.ReadString('\n')

		if text == "exit\n" {
			break
		}

		err = conn.Send([]byte(text))
		if err != nil {
			panic("Failed to send data: " + err.Error())
		}
	}
}

func receiver(url string) {
	conn, err := connection.Listen(url)
	if err != nil {
		panic("Failed to start listening: " + err.Error())
	}

	defer conn.Close()

	log.Printf("Waiting for messages on %s...", url)

	buf := make([]byte, 1024)
	for true {
		n, err := conn.Receive(buf)
		if err != nil {
			if err.Error() == "EOF" {
				log.Println("Connection closed by peer")
				break
			}
			panic("Failed to receive data: " + err.Error())
		}

		log.Printf("Received: %s", string(buf[:n]))
	}
}

func main() {
	if len(os.Args) < 3 {
		panic("Usage: pheme-protocol <mode> <url>")
	}

	mode := os.Args[1]
	url := os.Args[2]

	switch mode {
		case "send":
			sender(url)
		case "receive":
			receiver(url)
		default:
			panic("Invalid mode: " + mode)
	}

	os.Exit(0)
}