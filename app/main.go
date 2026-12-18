package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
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

type kafkaRequest struct {
	apiKey        int16
	version       int16
	correlationID [4]byte
	topics        []string
	fetchTopics   []fetchTopicRequest
	produceTopics []produceTopicRequest
}

type fetchTopicRequest struct {
	id         [16]byte
	partitions []int32
}

type produceTopicRequest struct {
	name       string
	partitions []producePartitionRequest
}

type producePartitionRequest struct {
	index   int32
	records []byte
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

		request, err := readKafkaRequest(conn, messageSize)
		if err != nil {
			return fmt.Errorf("reading request: %w", err)
		}

		var response []byte
		if request.apiKey == 0 {
			metadata, err := loadClusterMetadata(clusterMetadataLogPath)
			if err != nil {
				return fmt.Errorf("loading cluster metadata: %w", err)
			}
			logDir := filepath.Dir(filepath.Dir(clusterMetadataLogPath))
			directory, err := readLogDirectoryMetadata(filepath.Join(logDir, "meta.properties"))
			if err != nil {
				return fmt.Errorf("loading log directory metadata: %w", err)
			}
			if err := writeProduceRecords(logDir, request.produceTopics, metadata, directory); err != nil {
				return fmt.Errorf("writing produce records: %w", err)
			}
			response = buildProduceResponse(request.correlationID, request.produceTopics, metadata, directory)
		} else if request.apiKey == 1 {
			if len(request.fetchTopics) == 0 {
				response = buildFetchEmptyTopicsResponse(request.correlationID)
			} else {
				metadata, err := loadClusterMetadata(clusterMetadataLogPath)
				if err != nil {
					return fmt.Errorf("loading cluster metadata: %w", err)
				}
				response, err = buildFetchResponse(
					request.correlationID,
					request.fetchTopics,
					metadata,
					filepath.Dir(filepath.Dir(clusterMetadataLogPath)),
				)
				if err != nil {
					return fmt.Errorf("building fetch response: %w", err)
				}
			}
		} else if request.apiKey == 75 {
			metadata, err := loadClusterMetadata(clusterMetadataLogPath)
			if err != nil {
				return fmt.Errorf("loading cluster metadata: %w", err)
			}
			response = buildDescribeTopicPartitionsResponse(request.correlationID, request.topics, metadata)
		} else {
			errorCode := int16(0)
			if request.version < 0 || request.version > 4 {
				errorCode = 35
			}
			response = buildApiVersionsResponse(request.correlationID, errorCode)
		}
		if _, err := conn.Write(response); err != nil {
			return fmt.Errorf("writing response: %w", err)
		}
	}
}

func readKafkaRequest(conn net.Conn, messageSize int64) (kafkaRequest, error) {
	reader := bufio.NewReader(io.LimitReader(conn, messageSize))
	var header [8]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return kafkaRequest{}, fmt.Errorf("reading fixed header: %w", err)
	}

	request := kafkaRequest{
		apiKey:        int16(binary.BigEndian.Uint16(header[:2])),
		version:       int16(binary.BigEndian.Uint16(header[2:4])),
		correlationID: [4]byte(header[4:8]),
	}

	var clientIDLengthBytes [2]byte
	if _, err := io.ReadFull(reader, clientIDLengthBytes[:]); err != nil {
		return kafkaRequest{}, fmt.Errorf("reading client ID length: %w", err)
	}
	clientIDLength := int16(binary.BigEndian.Uint16(clientIDLengthBytes[:]))
	if clientIDLength < -1 {
		return kafkaRequest{}, fmt.Errorf("invalid client ID length: %d", clientIDLength)
	}
	if clientIDLength > 0 {
		if _, err := io.CopyN(io.Discard, reader, int64(clientIDLength)); err != nil {
			return kafkaRequest{}, fmt.Errorf("reading client ID: %w", err)
		}
	}

	hasHeaderTags := request.apiKey == 75 ||
		(request.apiKey == 18 && request.version >= 3) ||
		(request.apiKey == 1 && request.version >= 12) ||
		(request.apiKey == 0 && request.version >= 9)
	if hasHeaderTags {
		if err := skipTaggedFields(reader); err != nil {
			return kafkaRequest{}, fmt.Errorf("reading request header tags: %w", err)
		}
	}

	if request.apiKey == 75 {
		topicCount, err := readCompactLength(reader)
		if err != nil {
			return kafkaRequest{}, fmt.Errorf("reading topic count: %w", err)
		}
		for i := uint64(0); i < topicCount; i++ {
			topicName, err := readCompactString(reader)
			if err != nil {
				return kafkaRequest{}, fmt.Errorf("reading topic name: %w", err)
			}
			if err := skipTaggedFields(reader); err != nil {
				return kafkaRequest{}, fmt.Errorf("reading topic tags: %w", err)
			}
			request.topics = append(request.topics, topicName)
		}
	}
	if request.apiKey == 0 && request.version >= 9 {
		if err := skipNullableCompactString(reader); err != nil {
			return kafkaRequest{}, fmt.Errorf("reading transactional ID: %w", err)
		}
		if _, err := io.CopyN(io.Discard, reader, 6); err != nil {
			return kafkaRequest{}, fmt.Errorf("reading produce request fields: %w", err)
		}
		topicCount, err := readCompactLength(reader)
		if err != nil {
			return kafkaRequest{}, fmt.Errorf("reading produce topic count: %w", err)
		}
		for i := uint64(0); i < topicCount; i++ {
			topic := produceTopicRequest{}
			topic.name, err = readCompactString(reader)
			if err != nil {
				return kafkaRequest{}, fmt.Errorf("reading produce topic name: %w", err)
			}
			partitionCount, err := readCompactLength(reader)
			if err != nil {
				return kafkaRequest{}, fmt.Errorf("reading produce partition count: %w", err)
			}
			for j := uint64(0); j < partitionCount; j++ {
				partitionIndex, err := readRequestInt32(reader)
				if err != nil {
					return kafkaRequest{}, fmt.Errorf("reading produce partition index: %w", err)
				}
				records, err := readNullableCompactBytes(reader)
				if err != nil {
					return kafkaRequest{}, fmt.Errorf("reading produce records: %w", err)
				}
				if err := skipTaggedFields(reader); err != nil {
					return kafkaRequest{}, fmt.Errorf("reading produce partition tags: %w", err)
				}
				topic.partitions = append(topic.partitions, producePartitionRequest{
					index:   partitionIndex,
					records: records,
				})
			}
			if err := skipTaggedFields(reader); err != nil {
				return kafkaRequest{}, fmt.Errorf("reading produce topic tags: %w", err)
			}
			request.produceTopics = append(request.produceTopics, topic)
		}
	}
	if request.apiKey == 1 && request.version >= 12 {
		if _, err := io.CopyN(io.Discard, reader, 21); err != nil {
			return kafkaRequest{}, fmt.Errorf("reading fetch request fields: %w", err)
		}
		topicCount, err := readCompactLength(reader)
		if err != nil {
			return kafkaRequest{}, fmt.Errorf("reading fetch topic count: %w", err)
		}
		for i := uint64(0); i < topicCount; i++ {
			var topic fetchTopicRequest
			if _, err := io.ReadFull(reader, topic.id[:]); err != nil {
				return kafkaRequest{}, fmt.Errorf("reading fetch topic ID: %w", err)
			}
			partitionCount, err := readCompactLength(reader)
			if err != nil {
				return kafkaRequest{}, fmt.Errorf("reading fetch partition count: %w", err)
			}
			for j := uint64(0); j < partitionCount; j++ {
				partitionIndex, err := readRequestInt32(reader)
				if err != nil {
					return kafkaRequest{}, fmt.Errorf("reading fetch partition index: %w", err)
				}
				if _, err := io.CopyN(io.Discard, reader, 28); err != nil {
					return kafkaRequest{}, fmt.Errorf("reading fetch partition fields: %w", err)
				}
				if err := skipTaggedFields(reader); err != nil {
					return kafkaRequest{}, fmt.Errorf("reading fetch partition tags: %w", err)
				}
				topic.partitions = append(topic.partitions, partitionIndex)
			}
			if err := skipTaggedFields(reader); err != nil {
				return kafkaRequest{}, fmt.Errorf("reading fetch topic tags: %w", err)
			}
			request.fetchTopics = append(request.fetchTopics, topic)
		}
	}

	if _, err := io.Copy(io.Discard, reader); err != nil {
		return kafkaRequest{}, fmt.Errorf("reading remaining request data: %w", err)
	}
	return request, nil
}

func skipNullableCompactString(reader *bufio.Reader) error {
	return skipNullableCompactBytes(reader)
}

func readNullableCompactBytes(reader *bufio.Reader) ([]byte, error) {
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, err
	}
	if encodedLength == 0 {
		return nil, nil
	}
	length := encodedLength - 1
	if length > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("compact data is too large")
	}
	value := make([]byte, int(length))
	if _, err := io.ReadFull(reader, value); err != nil {
		return nil, err
	}
	return value, nil
}

func skipNullableCompactBytes(reader *bufio.Reader) error {
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return err
	}
	if encodedLength == 0 {
		return nil
	}
	length := encodedLength - 1
	if length > uint64(^uint64(0)>>1) {
		return fmt.Errorf("compact data is too large")
	}
	_, err = io.CopyN(io.Discard, reader, int64(length))
	return err
}

func readRequestInt32(reader *bufio.Reader) (int32, error) {
	var value [4]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(value[:])), nil
}

func readCompactLength(reader *bufio.Reader) (uint64, error) {
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return 0, err
	}
	if encodedLength == 0 {
		return 0, fmt.Errorf("invalid compact length: 0")
	}
	return encodedLength - 1, nil
}

func readCompactString(reader *bufio.Reader) (string, error) {
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return "", err
	}
	if encodedLength == 0 {
		return "", fmt.Errorf("invalid null compact string")
	}
	length := encodedLength - 1
	if length > uint64(^uint(0)>>1) {
		return "", fmt.Errorf("compact string is too large")
	}
	value := make([]byte, int(length))
	if _, err := io.ReadFull(reader, value); err != nil {
		return "", err
	}
	return string(value), nil
}

func skipTaggedFields(reader *bufio.Reader) error {
	fieldCount, err := binary.ReadUvarint(reader)
	if err != nil {
		return err
	}
	for i := uint64(0); i < fieldCount; i++ {
		if _, err := binary.ReadUvarint(reader); err != nil {
			return err
		}
		size, err := binary.ReadUvarint(reader)
		if err != nil {
			return err
		}
		if size > uint64(^uint64(0)>>1) {
			return fmt.Errorf("tagged field is too large")
		}
		if _, err := io.CopyN(io.Discard, reader, int64(size)); err != nil {
			return err
		}
	}
	return nil
}

func buildApiVersionsResponse(correlationID [4]byte, errorCode int16) []byte {
	response := make([]byte, 4, 44)
	response = append(response, correlationID[:]...)
	response = binary.BigEndian.AppendUint16(response, uint16(errorCode))
	response = append(response, 5)
	response = binary.BigEndian.AppendUint16(response, 0)
	response = binary.BigEndian.AppendUint16(response, 0)
	response = binary.BigEndian.AppendUint16(response, 11)
	response = append(response, 0)
	response = binary.BigEndian.AppendUint16(response, 1)
	response = binary.BigEndian.AppendUint16(response, 0)
	response = binary.BigEndian.AppendUint16(response, 16)
	response = append(response, 0)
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
	return response
}

func buildProduceResponse(
	correlationID [4]byte,
	topics []produceTopicRequest,
	metadata map[string]topicMetadata,
	directory logDirectoryMetadata,
) []byte {
	response := make([]byte, 4, 64)
	response = append(response, correlationID[:]...)
	response = append(response, 0)
	response = binary.AppendUvarint(response, uint64(len(topics)+1))
	for _, topic := range topics {
		name := []byte(topic.name)
		response = binary.AppendUvarint(response, uint64(len(name)+1))
		response = append(response, name...)
		response = binary.AppendUvarint(response, uint64(len(topic.partitions)+1))
		topicInfo, topicExists := metadata[topic.name]
		for _, partition := range topic.partitions {
			errorCode := int16(3)
			if topicExists && validProducePartition(topicInfo, partition.index, directory) {
				errorCode = 0
			}
			response = binary.BigEndian.AppendUint32(response, uint32(partition.index))
			response = binary.BigEndian.AppendUint16(response, uint16(errorCode))
			baseOffset := int64(-1)
			logStartOffset := int64(-1)
			if errorCode == 0 {
				baseOffset = 0
				logStartOffset = 0
			}
			response = binary.BigEndian.AppendUint64(response, uint64(baseOffset))
			response = binary.BigEndian.AppendUint64(response, ^uint64(0))
			response = binary.BigEndian.AppendUint64(response, uint64(logStartOffset))
			response = append(response, 1, 0)
			response = append(response, 0)
		}
		response = append(response, 0)
	}
	response = binary.BigEndian.AppendUint32(response, 0)
	response = append(response, 0)
	binary.BigEndian.PutUint32(response[:4], uint32(len(response)-4))
	return response
}

func buildFetchEmptyTopicsResponse(correlationID [4]byte) []byte {
	response := make([]byte, 4, 21)
	response = append(response, correlationID[:]...)
	response = append(response, 0)
	response = binary.BigEndian.AppendUint32(response, 0)
	response = binary.BigEndian.AppendUint16(response, 0)
	response = binary.BigEndian.AppendUint32(response, 0)
	response = append(response, 1, 0)
	binary.BigEndian.PutUint32(response[:4], uint32(len(response)-4))
	return response
}

func buildFetchResponse(
	correlationID [4]byte,
	topics []fetchTopicRequest,
	metadata map[string]topicMetadata,
	logDir string,
) ([]byte, error) {
	response := make([]byte, 4, 64)
	response = append(response, correlationID[:]...)
	response = append(response, 0)
	response = binary.BigEndian.AppendUint32(response, 0)
	response = binary.BigEndian.AppendUint16(response, 0)
	response = binary.BigEndian.AppendUint32(response, 0)
	response = binary.AppendUvarint(response, uint64(len(topics)+1))
	for _, topic := range topics {
		response = append(response, topic.id[:]...)
		response = binary.AppendUvarint(response, uint64(len(topic.partitions)+1))
		topicName, topicInfo, topicExists := topicMetadataByID(metadata, topic.id)
		for _, partition := range topic.partitions {
			_, partitionExists := topicInfo.partitions[partition]
			errorCode := int16(0)
			lastStableOffset := int64(0)
			logStartOffset := int64(0)
			var records []byte
			highWatermark := int64(0)
			if !topicExists {
				errorCode = 100
				lastStableOffset = -1
				logStartOffset = -1
			} else if !partitionExists {
				errorCode = 3
				lastStableOffset = -1
				logStartOffset = -1
			} else {
				logData, err := readPartitionLog(logDir, topicName, partition)
				if err != nil {
					return nil, fmt.Errorf("reading topic %q partition %d: %w", topicName, partition, err)
				}
				records = logData.records
				highWatermark = logData.highWatermark
				lastStableOffset = logData.lastStableOffset
				logStartOffset = logData.logStartOffset
			}
			response = binary.BigEndian.AppendUint32(response, uint32(partition))
			response = binary.BigEndian.AppendUint16(response, uint16(errorCode))
			response = binary.BigEndian.AppendUint64(response, uint64(highWatermark))
			response = binary.BigEndian.AppendUint64(response, uint64(lastStableOffset))
			response = binary.BigEndian.AppendUint64(response, uint64(logStartOffset))
			response = append(response, 0)
			response = binary.BigEndian.AppendUint32(response, ^uint32(0))
			if len(records) > int(^uint32(0)>>1) {
				return nil, fmt.Errorf("record batch data is too large")
			}
			if records == nil {
				response = append(response, 0)
			} else {
				response = binary.AppendUvarint(response, uint64(len(records)+1))
				response = append(response, records...)
			}
			response = append(response, 0)
		}
		response = append(response, 0)
	}
	response = append(response, 0)
	binary.BigEndian.PutUint32(response[:4], uint32(len(response)-4))
	return response, nil
}

func topicMetadataByID(metadata map[string]topicMetadata, id [16]byte) (string, topicMetadata, bool) {
	for name, topic := range metadata {
		if topic.id == id {
			return name, topic, true
		}
	}
	return "", topicMetadata{}, false
}
