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

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			os.Exit(1)
		}

		go func(conn net.Conn) {
			defer conn.Close()
			if err := handleRequests(conn); err != nil {
				fmt.Println("Error handling requests: ", err.Error())
			}
		}(conn)
	}
}

func handleRequests(conn net.Conn) error {
	for {
		var sizeBytes [4]byte
		if _, err := io.ReadFull(conn, sizeBytes[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("reading message size: %w", err)
		}

		messageSize := int64(int32(binary.BigEndian.Uint32(sizeBytes[:])))
		if messageSize < 8 {
			return fmt.Errorf("invalid request message size: %d", messageSize)
		}

		var requestHeader [8]byte
		if _, err := io.ReadFull(conn, requestHeader[:]); err != nil {
			return fmt.Errorf("reading request header: %w", err)
		}
		if _, err := io.CopyN(io.Discard, conn, messageSize-int64(len(requestHeader))); err != nil {
			return fmt.Errorf("reading request body: %w", err)
		}

		version := int16(binary.BigEndian.Uint16(requestHeader[2:4]))
		errorCode := int16(0)
		if version < 0 || version > 4 {
			errorCode = 35
		}

		response := make([]byte, 4, 30)
		response = append(response, requestHeader[4:8]...)
		response = binary.BigEndian.AppendUint16(response, uint16(errorCode))
		response = append(response, 3)
		response = binary.BigEndian.AppendUint16(response, 18)
		response = binary.BigEndian.AppendUint16(response, 0)
		response = binary.BigEndian.AppendUint16(response, 4)
		response = append(response, 0)
		response = binary.BigEndian.AppendUint16(response, 75)
		response = binary.BigEndian.AppendUint16(response, 0)
		response = binary.BigEndian.AppendUint16(response, 0)
		response = append(response, 0)
		response = binary.BigEndian.AppendUint32(response, 0)
		response = append(response, 0)
		binary.BigEndian.PutUint32(response[:4], uint32(len(response)-4))
		if _, err := conn.Write(response); err != nil {
			return fmt.Errorf("writing response: %w", err)
		}
	}
}
