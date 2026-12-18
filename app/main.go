package main

import (
	"fmt"
	"io"
	"net"
	"os"
)

func main() {
	// You can use print statements as follows for debugging, they'll be visible when running tests.
	fmt.Println("Logs from your program will appear here!")

	l, err := net.Listen("tcp", "0.0.0.0:9092")
	if err != nil {
		fmt.Println("Failed to bind to port 9092")
		os.Exit(1)
	}
	defer l.Close()

	conn, err := l.Accept()
	if err != nil {
		fmt.Println("Error accepting connection: ", err.Error())
		os.Exit(1)
	}
	defer conn.Close()

	var requestPrefix [12]byte
	if _, err := io.ReadFull(conn, requestPrefix[:]); err != nil {
		fmt.Println("Error reading request header: ", err.Error())
		os.Exit(1)
	}

	response := []byte{0, 0, 0, 0, 0, 0, 0, 0}
	copy(response[4:], requestPrefix[8:12])
	if _, err := conn.Write(response); err != nil {
		fmt.Println("Error writing response: ", err.Error())
		os.Exit(1)
	}
}
