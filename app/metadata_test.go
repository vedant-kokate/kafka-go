package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLoadClusterMetadataAndBuildDescribeResponse(t *testing.T) {
	topicID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	topicRecord := []byte{1, 2, 0}
	topicRecord = binary.AppendUvarint(topicRecord, 4)
	topicRecord = append(topicRecord, 'f', 'o', 'o')
	topicRecord = append(topicRecord, topicID[:]...)
	topicRecord = append(topicRecord, 0)

	directoryID := [16]byte{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
	partitionRecord := []byte{1, 3, 1}
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 7)
	partitionRecord = append(partitionRecord, topicID[:]...)
	partitionRecord = appendInt32Array(partitionRecord, []int32{1})
	partitionRecord = appendInt32Array(partitionRecord, []int32{1})
	partitionRecord = appendInt32Array(partitionRecord, nil)
	partitionRecord = appendInt32Array(partitionRecord, nil)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 1)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 9)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 2)
	partitionRecord = append(partitionRecord, 2)
	partitionRecord = append(partitionRecord, directoryID[:]...)
	partitionRecord = append(partitionRecord, 0)

	orphanPartitionRecord := append([]byte(nil), partitionRecord...)
	orphanPartitionRecord[7] ^= 0xff
	logData := appendRecordBatch(
		appendMetadataRecord(nil, topicRecord, 0),
		appendMetadataRecord(nil, partitionRecord, 1),
		appendMetadataRecord(nil, orphanPartitionRecord, 2),
	)
	logPath := filepath.Join(t.TempDir(), "metadata.log")
	if err := os.WriteFile(logPath, logData, 0o600); err != nil {
		t.Fatalf("writing metadata log: %v", err)
	}

	metadata, err := loadClusterMetadata(logPath)
	if err != nil {
		t.Fatalf("loading metadata log: %v", err)
	}
	topic, exists := metadata["foo"]
	if !exists {
		t.Fatal("topic foo was not loaded")
	}
	if topic.id != topicID {
		t.Fatalf("topic UUID = %x, want %x", topic.id, topicID)
	}
	partition, exists := topic.partitions[7]
	if !exists {
		t.Fatal("partition 7 was not loaded")
	}
	if partition.leaderID != 1 || partition.leaderEpoch != 9 {
		t.Fatalf("partition metadata = %+v, want leader 1 and epoch 9", partition)
	}
	if !partition.hasDirectoryIDs || !reflect.DeepEqual(partition.directoryIDs, [][16]byte{directoryID}) {
		t.Fatalf("partition directory IDs = %x, want [%x]", partition.directoryIDs, directoryID)
	}
	if len(topic.partitions) != 1 {
		t.Fatalf("topic has %d partitions, want only the partition referencing its UUID", len(topic.partitions))
	}

	response := buildDescribeTopicPartitionsResponse([4]byte{1, 2, 3, 4}, []string{"foo"}, metadata)
	expected := make([]byte, 4)
	expected = append(expected, 1, 2, 3, 4, 0)
	expected = binary.BigEndian.AppendUint32(expected, 0)
	expected = append(expected, 2, 0, 0, 4, 'f', 'o', 'o')
	expected = append(expected, topicID[:]...)
	expected = append(expected, 0, 2, 0, 0)
	expected = binary.BigEndian.AppendUint32(expected, 7)
	expected = binary.BigEndian.AppendUint32(expected, 1)
	expected = binary.BigEndian.AppendUint32(expected, 9)
	expected = appendInt32Array(expected, []int32{1})
	expected = appendInt32Array(expected, []int32{1})
	expected = appendInt32Array(expected, nil)
	expected = appendInt32Array(expected, nil)
	expected = appendInt32Array(expected, nil)
	expected = append(expected, 0)
	expected = binary.BigEndian.AppendUint32(expected, 0)
	expected = append(expected, 0, 0xff, 0)
	binary.BigEndian.PutUint32(expected[:4], uint32(len(expected)-4))
	if !bytes.Equal(response, expected) {
		t.Fatalf("response = %x, want %x", response, expected)
	}
}

func TestReadLogDirectoryMetadata(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.properties")
	wantID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	content := "version=1\nnode.id=4\ndirectory.id=" + base64.RawURLEncoding.EncodeToString(wantID[:]) + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writing meta.properties: %v", err)
	}

	got, err := readLogDirectoryMetadata(path)
	if err != nil {
		t.Fatalf("reading log directory metadata: %v", err)
	}
	if got.nodeID != 4 || got.directoryID != wantID {
		t.Fatalf("log directory metadata = %+v, want node 4 and directory %x", got, wantID)
	}

	standardUUID, err := parseMetadataUUID("00010203-0405-0607-0809-0a0b0c0d0e0f")
	if err != nil {
		t.Fatalf("parsing standard UUID: %v", err)
	}
	if standardUUID != wantID {
		t.Fatalf("standard UUID = %x, want %x", standardUUID, wantID)
	}

	paddedBase64UUID, err := parseMetadataUUID(base64.URLEncoding.EncodeToString(wantID[:]))
	if err != nil {
		t.Fatalf("parsing padded base64 UUID: %v", err)
	}
	if paddedBase64UUID != wantID {
		t.Fatalf("padded base64 UUID = %x, want %x", paddedBase64UUID, wantID)
	}
}

func TestBuildDescribeTopicPartitionsResponseSortsTopicsAndPartitions(t *testing.T) {
	appleID := [16]byte{1}
	zebraID := [16]byte{2}
	partition := func(id int32) partitionMetadata {
		return partitionMetadata{
			id:          id,
			leaderID:    1,
			leaderEpoch: 4,
			replicas:    []int32{1, 2},
			isr:         []int32{1},
		}
	}
	metadata := map[string]topicMetadata{
		"apple": {
			id: appleID,
			partitions: map[int32]partitionMetadata{
				8: partition(8),
				2: partition(2),
			},
		},
		"zebra": {
			id: zebraID,
			partitions: map[int32]partitionMetadata{
				1: partition(1),
				0: partition(0),
			},
		},
	}
	requestedTopics := []string{"zebra", "apple"}
	response := buildDescribeTopicPartitionsResponse([4]byte{1, 2, 3, 4}, requestedTopics, metadata)

	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}
	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestCompactLength(t, reader); got != 2 {
		t.Fatalf("topic count = %d, want 2", got)
	}

	for _, expected := range []struct {
		name         string
		id           [16]byte
		partitionIDs []int32
	}{
		{name: "apple", id: appleID, partitionIDs: []int32{2, 8}},
		{name: "zebra", id: zebraID, partitionIDs: []int32{0, 1}},
	} {
		if got := readTestInt16(t, reader); got != 0 {
			t.Fatalf("%s error code = %d, want 0", expected.name, got)
		}
		if got := readTestCompactString(t, reader); got != expected.name {
			t.Fatalf("topic name = %q, want %q", got, expected.name)
		}
		var topicID [16]byte
		if _, err := io.ReadFull(reader, topicID[:]); err != nil {
			t.Fatal(err)
		}
		if topicID != expected.id {
			t.Fatalf("%s UUID = %x, want %x", expected.name, topicID, expected.id)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("%s internal flag = %d, want false", expected.name, got)
		}
		if got := readTestCompactLength(t, reader); got != uint64(len(expected.partitionIDs)) {
			t.Fatalf("%s partition count = %d, want %d", expected.name, got, len(expected.partitionIDs))
		}
		for _, expectedID := range expected.partitionIDs {
			if got := readTestInt16(t, reader); got != 0 {
				t.Fatalf("partition error code = %d, want 0", got)
			}
			if got := readTestInt32(t, reader); got != expectedID {
				t.Fatalf("%s partition ID = %d, want %d", expected.name, got, expectedID)
			}
			if got := readTestInt32(t, reader); got != 1 {
				t.Fatalf("leader ID = %d, want 1", got)
			}
			if got := readTestInt32(t, reader); got != 4 {
				t.Fatalf("leader epoch = %d, want 4", got)
			}
			if got := readTestInt32Array(t, reader); !reflect.DeepEqual(got, []int32{1, 2}) {
				t.Fatalf("replicas = %v, want [1 2]", got)
			}
			if got := readTestInt32Array(t, reader); !reflect.DeepEqual(got, []int32{1}) {
				t.Fatalf("ISR = %v, want [1]", got)
			}
			for i := 0; i < 3; i++ {
				if got := readTestInt32Array(t, reader); len(got) != 0 {
					t.Fatalf("optional replica array = %v, want empty", got)
				}
			}
			if got := readTestByte(t, reader); got != 0 {
				t.Fatalf("partition tags = %d, want empty", got)
			}
		}
		if got := readTestInt32(t, reader); got != 0 {
			t.Fatalf("%s authorized operations = %d, want 0", expected.name, got)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("%s tags = %d, want empty", expected.name, got)
		}
	}

	if got := readTestByte(t, reader); got != 0xff {
		t.Fatalf("next cursor = %d, want -1", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response tags = %d, want empty", got)
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
	if !reflect.DeepEqual(requestedTopics, []string{"zebra", "apple"}) {
		t.Fatalf("builder changed requested topic slice: %v", requestedTopics)
	}
}

func TestBuildApiVersionsResponseAdvertisesFetch(t *testing.T) {
	response := buildApiVersionsResponse([4]byte{1, 2, 3, 4}, 0)
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}

	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestInt16(t, reader); got != 0 {
		t.Fatalf("error code = %d, want 0", got)
	}
	if got := readTestCompactLength(t, reader); got != 4 {
		t.Fatalf("API count = %d, want 4", got)
	}
	for _, expected := range []struct {
		key      int16
		min, max int16
	}{
		{key: 0, min: 0, max: 11},
		{key: 1, min: 0, max: 16},
		{key: 18, min: 0, max: 4},
		{key: 75, min: 0, max: 0},
	} {
		if got := readTestInt16(t, reader); got != expected.key {
			t.Fatalf("API key = %d, want %d", got, expected.key)
		}
		if got := readTestInt16(t, reader); got != expected.min {
			t.Fatalf("API %d min version = %d, want %d", expected.key, got, expected.min)
		}
		if got := readTestInt16(t, reader); got != expected.max {
			t.Fatalf("API %d max version = %d, want %d", expected.key, got, expected.max)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("API %d tags = %d, want empty", expected.key, got)
		}
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response tags = %d, want empty", got)
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
}

func TestBuildFetchEmptyTopicsResponse(t *testing.T) {
	response := buildFetchEmptyTopicsResponse([4]byte{1, 2, 3, 4})
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}

	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestInt16(t, reader); got != 0 {
		t.Fatalf("error code = %d, want 0", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("session ID = %d, want 0", got)
	}
	if got := readTestCompactLength(t, reader); got != 0 {
		t.Fatalf("response topic count = %d, want 0", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response tags = %d, want empty", got)
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
}

func TestReadFetchRequestAndBuildUnknownTopicResponse(t *testing.T) {
	var topicID [16]byte
	for i := range topicID {
		topicID[i] = byte(i + 1)
	}
	requestPayload := []byte{0, 1, 0, 16, 1, 2, 3, 4, 0xff, 0xff, 0}
	requestPayload = append(requestPayload, make([]byte, 21)...)
	requestPayload = append(requestPayload, 2)
	requestPayload = append(requestPayload, topicID[:]...)
	requestPayload = append(requestPayload, 2)
	requestPayload = binary.BigEndian.AppendUint32(requestPayload, 7)
	requestPayload = append(requestPayload, make([]byte, 28)...)
	requestPayload = append(requestPayload, 0, 0, 1, 1, 0)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := clientConn.Write(requestPayload)
		writeDone <- err
	}()

	request, err := readKafkaRequest(serverConn, int64(len(requestPayload)))
	if err != nil {
		t.Fatalf("reading fetch request: %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("writing fetch request: %v", err)
	}
	if request.apiKey != 1 || request.version != 16 {
		t.Fatalf("request key/version = %d/%d, want 1/16", request.apiKey, request.version)
	}
	if request.correlationID != [4]byte{1, 2, 3, 4} {
		t.Fatalf("correlation ID = %x", request.correlationID)
	}
	if len(request.fetchTopics) != 1 || request.fetchTopics[0].id != topicID {
		t.Fatalf("fetch topics = %+v, want topic ID %x", request.fetchTopics, topicID)
	}
	if !reflect.DeepEqual(request.fetchTopics[0].partitions, []int32{7}) {
		t.Fatalf("partition indices = %v, want [7]", request.fetchTopics[0].partitions)
	}

	response, err := buildFetchResponse(request.correlationID, request.fetchTopics, nil, "")
	if err != nil {
		t.Fatalf("building unknown-topic response: %v", err)
	}
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}
	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestInt16(t, reader); got != 0 {
		t.Fatalf("top-level error code = %d, want 0", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("session ID = %d, want 0", got)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("response topic count = %d, want 1", got)
	}
	var responseTopicID [16]byte
	if _, err := io.ReadFull(reader, responseTopicID[:]); err != nil {
		t.Fatal(err)
	}
	if responseTopicID != topicID {
		t.Fatalf("response topic ID = %x, want %x", responseTopicID, topicID)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("response partition count = %d, want 1", got)
	}
	if got := readTestInt32(t, reader); got != 7 {
		t.Fatalf("response partition index = %d, want 7", got)
	}
	if got := readTestInt16(t, reader); got != 100 {
		t.Fatalf("partition error code = %d, want UNKNOWN_TOPIC_ID (100)", got)
	}
	if got := readTestInt64(t, reader); got != 0 {
		t.Fatalf("high watermark = %d, want 0", got)
	}
	if got := readTestInt64(t, reader); got != -1 {
		t.Fatalf("last stable offset = %d, want -1", got)
	}
	if got := readTestInt64(t, reader); got != -1 {
		t.Fatalf("log start offset = %d, want -1", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("aborted transactions = %d, want null", got)
	}
	if got := readTestInt32(t, reader); got != -1 {
		t.Fatalf("preferred read replica = %d, want -1", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("record data = %d, want null", got)
	}
	for _, field := range []string{"partition", "topic", "response"} {
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("%s tags = %d, want empty", field, got)
		}
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
}

func TestReadProduceRequestAndBuildInvalidResponse(t *testing.T) {
	requestPayload := []byte{0, 0, 0, 11, 1, 2, 3, 4, 0xff, 0xff, 0, 0}
	requestPayload = append(requestPayload, 0xff, 0xff)
	requestPayload = binary.BigEndian.AppendUint32(requestPayload, 1000)
	requestPayload = append(requestPayload, 2, 4, 'f', 'o', 'o', 3)
	requestPayload = binary.BigEndian.AppendUint32(requestPayload, 3)
	requestPayload = append(requestPayload, 3, 0xaa, 0xbb, 0)
	requestPayload = binary.BigEndian.AppendUint32(requestPayload, 4)
	requestPayload = append(requestPayload, 2, 0xcc, 0, 0, 0)

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := clientConn.Write(requestPayload)
		writeDone <- err
	}()

	request, err := readKafkaRequest(serverConn, int64(len(requestPayload)))
	if err != nil {
		t.Fatalf("reading produce request: %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("writing produce request: %v", err)
	}
	if request.apiKey != 0 || request.version != 11 {
		t.Fatalf("request key/version = %d/%d, want 0/11", request.apiKey, request.version)
	}
	if len(request.produceTopics) != 1 || request.produceTopics[0].name != "foo" {
		t.Fatalf("produce topics = %+v, want [foo]", request.produceTopics)
	}
	if len(request.produceTopics[0].partitions) != 2 ||
		request.produceTopics[0].partitions[0].index != 3 ||
		request.produceTopics[0].partitions[1].index != 4 {
		t.Fatalf("partition requests = %+v, want partitions 3 and 4", request.produceTopics[0].partitions)
	}
	if !bytes.Equal(request.produceTopics[0].partitions[0].records, []byte{0xaa, 0xbb}) {
		t.Fatalf("produce records = %x, want aabb", request.produceTopics[0].partitions[0].records)
	}
	if !bytes.Equal(request.produceTopics[0].partitions[1].records, []byte{0xcc}) {
		t.Fatalf("second produce records = %x, want cc", request.produceTopics[0].partitions[1].records)
	}

	response := buildProduceResponse(
		request.correlationID,
		request.produceTopics,
		map[string]topicMetadata{},
		logDirectoryMetadata{},
	)
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}
	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("topic count = %d, want 1", got)
	}
	if got := readTestCompactString(t, reader); got != "foo" {
		t.Fatalf("topic name = %q, want foo", got)
	}
	if got := readTestCompactLength(t, reader); got != 2 {
		t.Fatalf("partition count = %d, want 2", got)
	}
	for _, expectedPartition := range []int32{3, 4} {
		if got := readTestInt32(t, reader); got != expectedPartition {
			t.Fatalf("partition index = %d, want %d", got, expectedPartition)
		}
		if got := readTestInt16(t, reader); got != 3 {
			t.Fatalf("partition error code = %d, want UNKNOWN_TOPIC_OR_PARTITION (3)", got)
		}
		for _, field := range []string{"base offset", "log append time", "log start offset"} {
			if got := readTestInt64(t, reader); got != -1 {
				t.Fatalf("%s = %d, want -1", field, got)
			}
		}
		if got := readTestCompactLength(t, reader); got != 0 {
			t.Fatalf("record errors count = %d, want 0", got)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("error message = %d, want null", got)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("partition tags = %d, want empty", got)
		}
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("topic tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response tags = %d, want empty", got)
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
}

func TestBuildProduceResponseValidatesLocalPartitionDirectory(t *testing.T) {
	topicID := [16]byte{1}
	directoryID := [16]byte{2}
	metadata := map[string]topicMetadata{
		"foo": {
			id: topicID,
			partitions: map[int32]partitionMetadata{
				7: {
					id:              7,
					replicas:        []int32{1, 2},
					directoryIDs:    [][16]byte{directoryID, {3}},
					hasDirectoryIDs: true,
				},
			},
		},
	}
	topics := []produceTopicRequest{{
		name:       "foo",
		partitions: []producePartitionRequest{{index: 7}},
	}}

	for _, test := range []struct {
		name        string
		directoryID [16]byte
		wantError   int16
		wantOffset  int64
	}{
		{name: "local directory matches", directoryID: directoryID, wantError: 0, wantOffset: 0},
		{name: "local directory differs", directoryID: [16]byte{4}, wantError: 3, wantOffset: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := buildProduceResponse(
				[4]byte{},
				topics,
				metadata,
				logDirectoryMetadata{nodeID: 1, directoryID: test.directoryID},
			)
			reader := bytes.NewReader(response[4:])
			var correlationID [4]byte
			if _, err := io.ReadFull(reader, correlationID[:]); err != nil {
				t.Fatal(err)
			}
			if got := readTestByte(t, reader); got != 0 {
				t.Fatalf("response header tags = %d, want empty", got)
			}
			_ = readTestCompactLength(t, reader)
			_ = readTestCompactString(t, reader)
			_ = readTestCompactLength(t, reader)
			_ = readTestInt32(t, reader)
			if got := readTestInt16(t, reader); got != test.wantError {
				t.Fatalf("partition error code = %d, want %d", got, test.wantError)
			}
			if got := readTestInt64(t, reader); got != test.wantOffset {
				t.Fatalf("base offset = %d, want %d", got, test.wantOffset)
			}
			if got := readTestInt64(t, reader); got != -1 {
				t.Fatalf("log append time = %d, want -1", got)
			}
			wantLogStartOffset := int64(-1)
			if test.wantError == 0 {
				wantLogStartOffset = 0
			}
			if got := readTestInt64(t, reader); got != wantLogStartOffset {
				t.Fatalf("log start offset = %d, want %d", got, wantLogStartOffset)
			}
		})
	}
}

func TestWriteProduceRecordsWritesMultiplePartitions(t *testing.T) {
	logDir := t.TempDir()
	directoryID := [16]byte{2}
	localPartition := func(id int32) partitionMetadata {
		return partitionMetadata{
			id:              id,
			replicas:        []int32{1},
			directoryIDs:    [][16]byte{directoryID},
			hasDirectoryIDs: true,
		}
	}
	metadata := map[string]topicMetadata{
		"foo": {
			partitions: map[int32]partitionMetadata{
				7: localPartition(7),
				8: localPartition(8),
			},
		},
	}
	recordBatch := appendRecordBatch(
		appendMetadataRecord(nil, []byte{42}, 0),
		appendMetadataRecord(nil, []byte{43}, 1),
	)
	if got := int32(binary.BigEndian.Uint32(recordBatch[57:61])); got != 2 {
		t.Fatalf("RecordBatch record count = %d, want 2", got)
	}
	offsets, err := readRecordBatchOffsets(recordBatch)
	if err != nil {
		t.Fatalf("reading multi-record batch offsets: %v", err)
	}
	if offsets.highWatermark != 2 {
		t.Fatalf("multi-record batch high watermark = %d, want 2", offsets.highWatermark)
	}
	secondRecordBatch := appendRecordBatch(appendMetadataRecord(nil, []byte{44}, 0))
	topics := []produceTopicRequest{
		{
			name: "foo",
			partitions: []producePartitionRequest{
				{index: 7, records: recordBatch},
				{index: 8, records: secondRecordBatch},
				{index: 9, records: []byte{1, 2, 3}},
			},
		},
		{
			name:       "missing",
			partitions: []producePartitionRequest{{index: 0, records: []byte{4, 5, 6}}},
		},
	}

	if err := writeProduceRecords(
		logDir,
		topics,
		metadata,
		logDirectoryMetadata{nodeID: 1, directoryID: directoryID},
	); err != nil {
		t.Fatalf("writing Produce records: %v", err)
	}

	logPath := filepath.Join(logDir, "foo-7", "00000000000000000000.log")
	written, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("reading written partition log: %v", err)
	}
	if !bytes.Equal(written, recordBatch) {
		t.Fatalf("partition log = %x, want exact batch %x", written, recordBatch)
	}
	secondLogPath := filepath.Join(logDir, "foo-8", "00000000000000000000.log")
	secondWritten, err := os.ReadFile(secondLogPath)
	if err != nil {
		t.Fatalf("reading second partition log: %v", err)
	}
	if !bytes.Equal(secondWritten, secondRecordBatch) {
		t.Fatalf("second partition log = %x, want exact batch %x", secondWritten, secondRecordBatch)
	}
	for _, invalidPath := range []string{
		filepath.Join(logDir, "foo-9", "00000000000000000000.log"),
		filepath.Join(logDir, "missing-0", "00000000000000000000.log"),
	} {
		if _, err := os.Stat(invalidPath); !os.IsNotExist(err) {
			t.Fatalf("invalid partition log %s exists or returned unexpected error: %v", invalidPath, err)
		}
	}

	response := buildProduceResponse(
		[4]byte{1, 2, 3, 4},
		topics[:1],
		metadata,
		logDirectoryMetadata{nodeID: 1, directoryID: directoryID},
	)
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("response message size = %d, want %d", size, len(response)-4)
	}
	reader := bytes.NewReader(response[4:])
	var correlationID [4]byte
	if _, err := io.ReadFull(reader, correlationID[:]); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID[:], []byte{1, 2, 3, 4}) {
		t.Fatalf("response correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("topic count = %d, want 1", got)
	}
	if got := readTestCompactString(t, reader); got != "foo" {
		t.Fatalf("topic name = %q, want foo", got)
	}
	if got := readTestCompactLength(t, reader); got != 3 {
		t.Fatalf("partition response count = %d, want 3", got)
	}
	for _, expected := range []struct {
		index     int32
		errorCode int16
		offset    int64
	}{{7, 0, 0}, {8, 0, 0}, {9, 3, -1}} {
		if got := readTestInt32(t, reader); got != expected.index {
			t.Fatalf("partition index = %d, want %d", got, expected.index)
		}
		if got := readTestInt16(t, reader); got != expected.errorCode {
			t.Fatalf("partition error code = %d, want %d", got, expected.errorCode)
		}
		if got := readTestInt64(t, reader); got != expected.offset {
			t.Fatalf("partition base offset = %d, want %d", got, expected.offset)
		}
		if got := readTestInt64(t, reader); got != -1 {
			t.Fatalf("log append time = %d, want -1", got)
		}
		logStartOffset := int64(-1)
		if expected.errorCode == 0 {
			logStartOffset = 0
		}
		if got := readTestInt64(t, reader); got != logStartOffset {
			t.Fatalf("log start offset = %d, want %d", got, logStartOffset)
		}
		if got := readTestCompactLength(t, reader); got != 0 {
			t.Fatalf("record error count = %d, want 0", got)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("error message = %d, want null", got)
		}
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("partition tags = %d, want empty", got)
		}
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("topic tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response tags = %d, want empty", got)
	}
	if reader.Len() != 0 {
		t.Fatalf("response has %d trailing bytes", reader.Len())
	}
}

func TestBuildFetchResponseForEmptyKnownPartition(t *testing.T) {
	var topicID [16]byte
	topicID[0] = 9
	metadata := map[string]topicMetadata{
		"empty": {
			id: topicID,
			partitions: map[int32]partitionMetadata{
				0: {id: 0},
			},
		},
	}
	topics := []fetchTopicRequest{{id: topicID, partitions: []int32{0}}}
	response, err := buildFetchResponse([4]byte{1, 2, 3, 4}, topics, metadata, t.TempDir())
	if err != nil {
		t.Fatalf("building empty-topic response: %v", err)
	}

	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}
	reader := bytes.NewReader(response[4:])
	correlationID := make([]byte, 4)
	if _, err := io.ReadFull(reader, correlationID); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(correlationID, []byte{1, 2, 3, 4}) {
		t.Fatalf("correlation ID = %x", correlationID)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("response header tags = %d, want empty", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("throttle time = %d, want 0", got)
	}
	if got := readTestInt16(t, reader); got != 0 {
		t.Fatalf("top-level error code = %d, want 0", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("session ID = %d, want 0", got)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("topic count = %d, want 1", got)
	}
	var responseTopicID [16]byte
	if _, err := io.ReadFull(reader, responseTopicID[:]); err != nil {
		t.Fatal(err)
	}
	if responseTopicID != topicID {
		t.Fatalf("topic ID = %x, want %x", responseTopicID, topicID)
	}
	if got := readTestCompactLength(t, reader); got != 1 {
		t.Fatalf("partition count = %d, want 1", got)
	}
	if got := readTestInt32(t, reader); got != 0 {
		t.Fatalf("partition index = %d, want 0", got)
	}
	if got := readTestInt16(t, reader); got != 0 {
		t.Fatalf("partition error code = %d, want 0", got)
	}
	for _, field := range []string{"high watermark", "last stable offset", "log start offset"} {
		if got := readTestInt64(t, reader); got != 0 {
			t.Fatalf("%s = %d, want 0", field, got)
		}
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("aborted transactions = %d, want null", got)
	}
	if got := readTestInt32(t, reader); got != -1 {
		t.Fatalf("preferred read replica = %d, want -1", got)
	}
	if got := readTestCompactLength(t, reader); got != 0 {
		t.Fatalf("record data size = %d, want 0", got)
	}
	for _, field := range []string{"partition", "topic", "response"} {
		if got := readTestByte(t, reader); got != 0 {
			t.Fatalf("%s tags = %d, want empty", field, got)
		}
	}
	if reader.Len() != 0 {
		t.Fatalf("response contains %d trailing bytes", reader.Len())
	}
}

func TestBuildFetchResponseReadsPartitionLog(t *testing.T) {
	var topicID [16]byte
	topicID[0] = 9
	metadata := map[string]topicMetadata{
		"foo": {
			id: topicID,
			partitions: map[int32]partitionMetadata{
				0: {id: 0},
			},
		},
	}
	recordBatches := appendRecordBatch(
		appendMetadataRecord(nil, []byte{42}, 0),
		appendMetadataRecord(nil, []byte{43}, 1),
	)
	logDir := t.TempDir()
	partitionDir := filepath.Join(logDir, "foo-0")
	if err := os.MkdirAll(partitionDir, 0o700); err != nil {
		t.Fatalf("creating partition log directory: %v", err)
	}
	logPath := filepath.Join(partitionDir, "00000000000000000000.log")
	if err := os.WriteFile(logPath, recordBatches, 0o600); err != nil {
		t.Fatalf("writing partition log: %v", err)
	}

	response, err := buildFetchResponse(
		[4]byte{1, 2, 3, 4},
		[]fetchTopicRequest{{id: topicID, partitions: []int32{0}}},
		metadata,
		logDir,
	)
	if err != nil {
		t.Fatalf("building response from partition log: %v", err)
	}
	if size := binary.BigEndian.Uint32(response[:4]); size != uint32(len(response)-4) {
		t.Fatalf("message size = %d, want %d", size, len(response)-4)
	}

	reader := bytes.NewReader(response[4:])
	if _, err := io.CopyN(io.Discard, reader, 4+1+4+2+4+1+16+1+4+2); err != nil {
		t.Fatalf("reading response prefix: %v", err)
	}
	if got := readTestInt64(t, reader); got != 2 {
		t.Fatalf("high watermark = %d, want 2", got)
	}
	if got := readTestInt64(t, reader); got != 2 {
		t.Fatalf("last stable offset = %d, want 2", got)
	}
	if got := readTestInt64(t, reader); got != 0 {
		t.Fatalf("log start offset = %d, want 0", got)
	}
	if got := readTestByte(t, reader); got != 0 {
		t.Fatalf("aborted transactions = %d, want null", got)
	}
	if got := readTestInt32(t, reader); got != -1 {
		t.Fatalf("preferred read replica = %d, want -1", got)
	}
	recordDataSize := readTestCompactLength(t, reader)
	if recordDataSize != uint64(len(recordBatches)) {
		t.Fatalf("record data size = %d, want %d", recordDataSize, len(recordBatches))
	}
	actualRecords := make([]byte, int(recordDataSize))
	if _, err := io.ReadFull(reader, actualRecords); err != nil {
		t.Fatalf("reading record data: %v", err)
	}
	if !bytes.Equal(actualRecords, recordBatches) {
		t.Fatalf("record data = %x, want complete log batch %x", actualRecords, recordBatches)
	}
}

func readTestByte(t *testing.T, reader *bytes.Reader) byte {
	t.Helper()
	value, err := reader.ReadByte()
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func readTestInt16(t *testing.T, reader *bytes.Reader) int16 {
	t.Helper()
	var value [2]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		t.Fatal(err)
	}
	return int16(binary.BigEndian.Uint16(value[:]))
}

func readTestInt32(t *testing.T, reader *bytes.Reader) int32 {
	t.Helper()
	var value [4]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		t.Fatal(err)
	}
	return int32(binary.BigEndian.Uint32(value[:]))
}

func readTestInt64(t *testing.T, reader *bytes.Reader) int64 {
	t.Helper()
	var value [8]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		t.Fatal(err)
	}
	return int64(binary.BigEndian.Uint64(value[:]))
}

func readTestCompactLength(t *testing.T, reader *bytes.Reader) uint64 {
	t.Helper()
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		t.Fatal(err)
	}
	if encodedLength == 0 {
		t.Fatal("invalid compact length 0")
	}
	return encodedLength - 1
}

func readTestCompactString(t *testing.T, reader *bytes.Reader) string {
	t.Helper()
	length := readTestCompactLength(t, reader)
	value := make([]byte, int(length))
	if _, err := io.ReadFull(reader, value); err != nil {
		t.Fatal(err)
	}
	return string(value)
}

func readTestInt32Array(t *testing.T, reader *bytes.Reader) []int32 {
	t.Helper()
	count := readTestCompactLength(t, reader)
	values := make([]int32, int(count))
	for i := range values {
		values[i] = readTestInt32(t, reader)
	}
	return values
}

func appendInt32Array(data []byte, values []int32) []byte {
	data = binary.AppendUvarint(data, uint64(len(values)+1))
	for _, value := range values {
		data = binary.BigEndian.AppendUint32(data, uint32(value))
	}
	return data
}

func appendMetadataRecord(records []byte, value []byte, offsetDelta int32) []byte {
	record := []byte{0}
	record = appendSignedVarint(record, 0)
	record = appendSignedVarint(record, int64(offsetDelta))
	record = appendSignedVarint(record, 1)
	record = append(record, 0)
	record = appendSignedVarint(record, int64(len(value)))
	record = append(record, value...)
	record = appendSignedVarint(record, 0)

	records = appendSignedVarint(records, int64(len(record)))
	return append(records, record...)
}

func appendRecordBatch(records ...[]byte) []byte {
	var recordData []byte
	for _, record := range records {
		recordData = append(recordData, record...)
	}

	batch := make([]byte, 61, 61+len(recordData))
	batch[16] = 2
	binary.BigEndian.PutUint32(batch[23:27], uint32(len(records)-1))
	binary.BigEndian.PutUint32(batch[57:61], uint32(len(records)))
	batch = append(batch, recordData...)
	binary.BigEndian.PutUint32(batch[8:12], uint32(len(batch)-12))
	return batch
}

func appendSignedVarint(data []byte, value int64) []byte {
	encoded := uint64(value<<1) ^ uint64(value>>63)
	return binary.AppendUvarint(data, encoded)
}
