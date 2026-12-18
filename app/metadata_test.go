package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadClusterMetadataAndBuildDescribeResponse(t *testing.T) {
	topicID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	topicRecord := []byte{1, 2, 0}
	topicRecord = binary.AppendUvarint(topicRecord, 4)
	topicRecord = append(topicRecord, 'f', 'o', 'o')
	topicRecord = append(topicRecord, topicID[:]...)
	topicRecord = append(topicRecord, 0)

	partitionRecord := []byte{1, 3, 0}
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 7)
	partitionRecord = append(partitionRecord, topicID[:]...)
	partitionRecord = appendInt32Array(partitionRecord, []int32{1})
	partitionRecord = appendInt32Array(partitionRecord, []int32{1})
	partitionRecord = appendInt32Array(partitionRecord, nil)
	partitionRecord = appendInt32Array(partitionRecord, nil)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 1)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 9)
	partitionRecord = binary.BigEndian.AppendUint32(partitionRecord, 2)
	partitionRecord = append(partitionRecord, 0)

	logData := appendRecordBatch(
		appendMetadataRecord(nil, topicRecord, 0),
		appendMetadataRecord(nil, partitionRecord, 1),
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
