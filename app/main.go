package main

import (
	"encoding/binary"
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

	version := int16(binary.BigEndian.Uint16(requestPrefix[6:8]))
	errorCode := int16(0)
	if version < 0 || version > 4 {
		errorCode = 35
	}

	response := make([]byte, 10)
	copy(response[4:], requestPrefix[8:12])
	binary.BigEndian.PutUint16(response[8:], uint16(errorCode))
	if _, err := conn.Write(response); err != nil {
		fmt.Println("Error writing response: ", err.Error())
		os.Exit(1)
	}
}
