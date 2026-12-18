package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const clusterMetadataLogPath = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"

type topicMetadata struct {
	id         [16]byte
	partitions map[int32]partitionMetadata
}

type partitionMetadata struct {
	id              int32
	leaderID        int32
	leaderEpoch     int32
	replicas        []int32
	isr             []int32
	directoryIDs    [][16]byte
	hasDirectoryIDs bool
}

type logDirectoryMetadata struct {
	nodeID      int32
	directoryID [16]byte
}

type partitionLogData struct {
	records          []byte
	highWatermark    int64
	lastStableOffset int64
	logStartOffset   int64
}

func readPartitionLog(logDir, topicName string, partition int32) (partitionLogData, error) {
	path := filepath.Join(logDir, fmt.Sprintf("%s-%d", topicName, partition), "00000000000000000000.log")
	records, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return partitionLogData{records: []byte{}}, nil
		}
		return partitionLogData{}, err
	}

	offsets, err := readRecordBatchOffsets(records)
	if err != nil {
		return partitionLogData{}, err
	}
	offsets.records = records
	return offsets, nil
}

func validProducePartition(topic topicMetadata, partitionID int32, directory logDirectoryMetadata) bool {
	partition, exists := topic.partitions[partitionID]
	return exists && partition.storedOnDirectory(directory)
}

func writeProduceRecords(
	logDir string,
	topics []produceTopicRequest,
	metadata map[string]topicMetadata,
	directory logDirectoryMetadata,
) error {
	for _, topic := range topics {
		topicInfo, exists := metadata[topic.name]
		if !exists {
			continue
		}
		for _, partition := range topic.partitions {
			if len(partition.records) == 0 || !validProducePartition(topicInfo, partition.index, directory) {
				continue
			}

			partitionDir := filepath.Join(logDir, fmt.Sprintf("%s-%d", topic.name, partition.index))
			if err := os.MkdirAll(partitionDir, 0o755); err != nil {
				return fmt.Errorf("creating partition directory %s: %w", partitionDir, err)
			}
			logPath := filepath.Join(partitionDir, "00000000000000000000.log")
			file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return fmt.Errorf("opening partition log %s: %w", logPath, err)
			}
			written, writeErr := file.Write(partition.records)
			if writeErr == nil && written != len(partition.records) {
				writeErr = io.ErrShortWrite
			}
			if writeErr == nil {
				writeErr = file.Sync()
			}
			closeErr := file.Close()
			if writeErr != nil {
				if closeErr != nil {
					return fmt.Errorf("writing partition log %s: %w (close also failed: %v)", logPath, writeErr, closeErr)
				}
				return fmt.Errorf("writing partition log %s: %w", logPath, writeErr)
			}
			if closeErr != nil {
				return fmt.Errorf("closing partition log %s: %w", logPath, closeErr)
			}
		}
	}
	return nil
}

func readRecordBatchOffsets(records []byte) (partitionLogData, error) {
	var offsets partitionLogData
	for position := 0; position < len(records); {
		if len(records)-position < 27 {
			return partitionLogData{}, fmt.Errorf("truncated record batch")
		}
		baseOffset := int64(binary.BigEndian.Uint64(records[position : position+8]))
		batchLength := int64(int32(binary.BigEndian.Uint32(records[position+8 : position+12])))
		if batchLength < 49 || batchLength > int64(len(records)-position-12) {
			return partitionLogData{}, fmt.Errorf("invalid record batch length: %d", batchLength)
		}
		if records[position+16] != 2 {
			return partitionLogData{}, fmt.Errorf("unsupported record batch magic: %d", records[position+16])
		}
		lastOffsetDelta := int64(int32(binary.BigEndian.Uint32(records[position+23 : position+27])))
		endOffset := baseOffset + lastOffsetDelta + 1
		if position == 0 {
			offsets.logStartOffset = baseOffset
		}
		if endOffset > offsets.highWatermark {
			offsets.highWatermark = endOffset
		}
		position += 12 + int(batchLength)
	}
	offsets.lastStableOffset = offsets.highWatermark
	return offsets, nil
}

func loadClusterMetadata(path string) (map[string]topicMetadata, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	topicsByName := make(map[string]*topicMetadata)
	topicNamesByID := make(map[[16]byte]string)
	partitionsByTopicID := make(map[[16]byte]map[int32]partitionMetadata)

	for offset := 0; offset < len(data); {
		if len(data)-offset < 12 {
			return nil, fmt.Errorf("truncated record batch header")
		}
		batchLength := int64(int32(binary.BigEndian.Uint32(data[offset+8 : offset+12])))
		if batchLength < 49 || batchLength > int64(len(data)-offset-12) {
			return nil, fmt.Errorf("invalid record batch length: %d", batchLength)
		}
		batchEnd := offset + 12 + int(batchLength)
		if err := parseMetadataBatch(data[offset:batchEnd], topicsByName, topicNamesByID, partitionsByTopicID); err != nil {
			return nil, fmt.Errorf("parsing record batch at offset %d: %w", offset, err)
		}
		offset = batchEnd
	}

	topics := make(map[string]topicMetadata, len(topicsByName))
	for name, topic := range topicsByName {
		topic.partitions = partitionsByTopicID[topic.id]
		if topic.partitions == nil {
			topic.partitions = make(map[int32]partitionMetadata)
		}
		topics[name] = *topic
	}
	return topics, nil
}

func readLogDirectoryMetadata(path string) (logDirectoryMetadata, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return logDirectoryMetadata{}, err
	}

	properties := make(map[string]string)
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "!") {
			continue
		}
		key, value, found := strings.Cut(line, "=")
		if found {
			properties[strings.TrimSpace(key)] = strings.TrimSpace(value)
		}
	}

	nodeIDValue, exists := properties["node.id"]
	if !exists {
		nodeIDValue, exists = properties["broker.id"]
	}
	if !exists {
		return logDirectoryMetadata{}, fmt.Errorf("node.id is missing from %s", path)
	}
	nodeID, err := strconv.ParseInt(nodeIDValue, 10, 32)
	if err != nil {
		return logDirectoryMetadata{}, fmt.Errorf("invalid node.id in %s: %w", path, err)
	}

	directoryIDValue, exists := properties["directory.id"]
	if !exists {
		return logDirectoryMetadata{}, fmt.Errorf("directory.id is missing from %s", path)
	}
	directoryID, err := parseMetadataUUID(directoryIDValue)
	if err != nil {
		return logDirectoryMetadata{}, fmt.Errorf("invalid directory.id in %s: %w", path, err)
	}
	return logDirectoryMetadata{nodeID: int32(nodeID), directoryID: directoryID}, nil
}

func parseMetadataUUID(value string) ([16]byte, error) {
	var id [16]byte
	compact := strings.ReplaceAll(value, "-", "")
	if len(compact) == 32 {
		decoded, err := hex.DecodeString(compact)
		if err == nil {
			copy(id[:], decoded)
			return id, nil
		}
	}

	decoded, err := base64.URLEncoding.DecodeString(value)
	if err != nil {
		decoded, err = base64.RawURLEncoding.DecodeString(value)
	}
	if err != nil {
		return id, fmt.Errorf("invalid UUID encoding: %w", err)
	}
	if len(decoded) != len(id) {
		return id, fmt.Errorf("UUID decoded to %d bytes, want %d", len(decoded), len(id))
	}
	copy(id[:], decoded)
	return id, nil
}

func parseMetadataBatch(
	batch []byte,
	topicsByName map[string]*topicMetadata,
	topicNamesByID map[[16]byte]string,
	partitionsByTopicID map[[16]byte]map[int32]partitionMetadata,
) error {
	if len(batch) < 61 || batch[16] != 2 {
		return fmt.Errorf("unsupported record batch format")
	}
	attributes := binary.BigEndian.Uint16(batch[21:23])
	if attributes&0x07 != 0 {
		return fmt.Errorf("compressed metadata record batches are unsupported")
	}
	recordCount := int32(binary.BigEndian.Uint32(batch[57:61]))
	if recordCount < 0 {
		return fmt.Errorf("invalid record count: %d", recordCount)
	}

	records := bytes.NewReader(batch[61:])
	for i := int32(0); i < recordCount; i++ {
		recordLength, err := readKafkaVarint(records)
		if err != nil {
			return fmt.Errorf("reading record length: %w", err)
		}
		if recordLength < 0 || recordLength > int64(records.Len()) {
			return fmt.Errorf("invalid record length: %d", recordLength)
		}
		record := make([]byte, int(recordLength))
		if _, err := io.ReadFull(records, record); err != nil {
			return fmt.Errorf("reading record: %w", err)
		}
		_, value, err := parseKafkaRecord(record)
		if err != nil {
			return fmt.Errorf("parsing record: %w", err)
		}
		if value == nil {
			continue
		}
		if err := parseMetadataRecord(value, topicsByName, topicNamesByID, partitionsByTopicID); err != nil {
			return fmt.Errorf("parsing metadata record: %w", err)
		}
	}
	return nil
}

func parseKafkaRecord(data []byte) ([]byte, []byte, error) {
	reader := bytes.NewReader(data)
	if _, err := reader.ReadByte(); err != nil {
		return nil, nil, err
	}
	if _, err := readKafkaVarint(reader); err != nil {
		return nil, nil, err
	}
	if _, err := readKafkaVarint(reader); err != nil {
		return nil, nil, err
	}
	key, err := readKafkaBytes(reader)
	if err != nil {
		return nil, nil, fmt.Errorf("reading record key: %w", err)
	}
	value, err := readKafkaBytes(reader)
	if err != nil {
		return nil, nil, fmt.Errorf("reading record value: %w", err)
	}
	headerCount, err := readKafkaVarint(reader)
	if err != nil {
		return nil, nil, fmt.Errorf("reading record header count: %w", err)
	}
	if headerCount < 0 {
		return nil, nil, fmt.Errorf("invalid record header count: %d", headerCount)
	}
	for i := int64(0); i < headerCount; i++ {
		if _, err := readKafkaBytes(reader); err != nil {
			return nil, nil, fmt.Errorf("reading record header key: %w", err)
		}
		if _, err := readKafkaBytes(reader); err != nil {
			return nil, nil, fmt.Errorf("reading record header value: %w", err)
		}
	}
	if reader.Len() != 0 {
		return nil, nil, fmt.Errorf("%d trailing bytes in record", reader.Len())
	}
	return key, value, nil
}

func readKafkaBytes(reader *bytes.Reader) ([]byte, error) {
	length, err := readKafkaVarint(reader)
	if err != nil {
		return nil, err
	}
	if length == -1 {
		return nil, nil
	}
	if length < 0 || length > int64(reader.Len()) {
		return nil, fmt.Errorf("invalid byte-array length: %d", length)
	}
	value := make([]byte, int(length))
	if _, err := io.ReadFull(reader, value); err != nil {
		return nil, err
	}
	return value, nil
}

func readKafkaVarint(reader io.ByteReader) (int64, error) {
	encoded, err := binary.ReadUvarint(reader)
	if err != nil {
		return 0, err
	}
	return int64(encoded>>1) ^ -int64(encoded&1), nil
}

func parseMetadataRecord(
	data []byte,
	topicsByName map[string]*topicMetadata,
	topicNamesByID map[[16]byte]string,
	partitionsByTopicID map[[16]byte]map[int32]partitionMetadata,
) error {
	reader := bytes.NewReader(data)
	frameVersion, err := binary.ReadUvarint(reader)
	if err != nil {
		return err
	}
	if frameVersion != 1 {
		return fmt.Errorf("unsupported metadata frame version: %d", frameVersion)
	}
	recordType, err := binary.ReadUvarint(reader)
	if err != nil {
		return err
	}
	recordVersion, err := binary.ReadUvarint(reader)
	if err != nil {
		return err
	}

	switch recordType {
	case 2:
		name, err := readMetadataCompactString(reader)
		if err != nil {
			return fmt.Errorf("reading topic name: %w", err)
		}
		var topicID [16]byte
		if _, err := io.ReadFull(reader, topicID[:]); err != nil {
			return fmt.Errorf("reading topic UUID: %w", err)
		}
		if err := skipMetadataTaggedFields(reader); err != nil {
			return fmt.Errorf("reading topic tagged fields: %w", err)
		}
		if previousName, exists := topicNamesByID[topicID]; exists && previousName != name {
			delete(topicsByName, previousName)
		}
		topicNamesByID[topicID] = name
		topic := topicsByName[name]
		if topic == nil {
			topic = &topicMetadata{}
			topicsByName[name] = topic
		}
		topic.id = topicID
	case 3:
		partition, topicID, err := parsePartitionRecord(reader, recordVersion)
		if err != nil {
			return err
		}
		if partitionsByTopicID[topicID] == nil {
			partitionsByTopicID[topicID] = make(map[int32]partitionMetadata)
		}
		partitionsByTopicID[topicID][partition.id] = partition
	default:
		return nil
	}

	if recordType == 2 && reader.Len() != 0 {
		return fmt.Errorf("%d trailing bytes in topic record", reader.Len())
	}
	if recordType == 3 && reader.Len() != 0 {
		return fmt.Errorf("%d trailing bytes in partition record", reader.Len())
	}
	return nil
}

func parsePartitionRecord(reader *bytes.Reader, version uint64) (partitionMetadata, [16]byte, error) {
	var topicID [16]byte
	if version > 2 {
		return partitionMetadata{}, topicID, fmt.Errorf("unsupported partition record version: %d", version)
	}

	partitionID, err := readMetadataInt32(reader)
	if err != nil {
		return partitionMetadata{}, topicID, err
	}
	if _, err := io.ReadFull(reader, topicID[:]); err != nil {
		return partitionMetadata{}, topicID, err
	}
	replicas, err := readMetadataInt32Array(reader)
	if err != nil {
		return partitionMetadata{}, topicID, fmt.Errorf("reading replicas: %w", err)
	}
	isr, err := readMetadataInt32Array(reader)
	if err != nil {
		return partitionMetadata{}, topicID, fmt.Errorf("reading ISR: %w", err)
	}
	if _, err := readMetadataInt32Array(reader); err != nil {
		return partitionMetadata{}, topicID, fmt.Errorf("reading removing replicas: %w", err)
	}
	if _, err := readMetadataInt32Array(reader); err != nil {
		return partitionMetadata{}, topicID, fmt.Errorf("reading adding replicas: %w", err)
	}
	leaderID, err := readMetadataInt32(reader)
	if err != nil {
		return partitionMetadata{}, topicID, err
	}
	leaderEpoch, err := readMetadataInt32(reader)
	if err != nil {
		return partitionMetadata{}, topicID, err
	}
	if _, err := readMetadataInt32(reader); err != nil {
		return partitionMetadata{}, topicID, err
	}
	partition := partitionMetadata{
		id:          partitionID,
		leaderID:    leaderID,
		leaderEpoch: leaderEpoch,
		replicas:    replicas,
		isr:         isr,
	}
	if version >= 1 {
		directoryCount, err := readMetadataCompactLength(reader)
		if err != nil {
			return partitionMetadata{}, topicID, fmt.Errorf("reading replica directories: %w", err)
		}
		if directoryCount > uint64(reader.Len()/16) {
			return partitionMetadata{}, topicID, fmt.Errorf("invalid replica directory count: %d", directoryCount)
		}
		directoryIDs := make([][16]byte, int(directoryCount))
		for i := range directoryIDs {
			if _, err := io.ReadFull(reader, directoryIDs[i][:]); err != nil {
				return partitionMetadata{}, topicID, err
			}
		}
		partition.directoryIDs = directoryIDs
		partition.hasDirectoryIDs = true
	}
	if err := skipMetadataTaggedFields(reader); err != nil {
		return partitionMetadata{}, topicID, fmt.Errorf("reading partition tagged fields: %w", err)
	}

	return partition, topicID, nil
}

func (partition partitionMetadata) storedOnDirectory(directory logDirectoryMetadata) bool {
	if !partition.hasDirectoryIDs {
		return true
	}
	for i, replicaID := range partition.replicas {
		if replicaID == directory.nodeID &&
			i < len(partition.directoryIDs) &&
			partition.directoryIDs[i] == directory.directoryID {
			return true
		}
	}
	return false
}

func readMetadataInt32(reader *bytes.Reader) (int32, error) {
	var value [4]byte
	if _, err := io.ReadFull(reader, value[:]); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(value[:])), nil
}

func readMetadataInt32Array(reader *bytes.Reader) ([]int32, error) {
	count, err := readMetadataCompactLength(reader)
	if err != nil {
		return nil, err
	}
	if count > uint64(reader.Len()/4) {
		return nil, fmt.Errorf("invalid int32 array count: %d", count)
	}
	values := make([]int32, int(count))
	for i := range values {
		values[i], err = readMetadataInt32(reader)
		if err != nil {
			return nil, err
		}
	}
	return values, nil
}

func readMetadataCompactLength(reader *bytes.Reader) (uint64, error) {
	encodedLength, err := binary.ReadUvarint(reader)
	if err != nil {
		return 0, err
	}
	if encodedLength == 0 {
		return 0, fmt.Errorf("invalid compact length: 0")
	}
	return encodedLength - 1, nil
}

func readMetadataCompactString(reader *bytes.Reader) (string, error) {
	length, err := readMetadataCompactLength(reader)
	if err != nil {
		return "", err
	}
	if length > uint64(reader.Len()) {
		return "", fmt.Errorf("compact string length exceeds remaining data")
	}
	value := make([]byte, int(length))
	if _, err := io.ReadFull(reader, value); err != nil {
		return "", err
	}
	return string(value), nil
}

func skipMetadataTaggedFields(reader *bytes.Reader) error {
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
		if size > uint64(reader.Len()) {
			return fmt.Errorf("tagged field length exceeds remaining data")
		}
		if _, err := reader.Seek(int64(size), io.SeekCurrent); err != nil {
			return err
		}
	}
	return nil
}

func buildDescribeTopicPartitionsResponse(
	correlationID [4]byte,
	requestedTopics []string,
	metadata map[string]topicMetadata,
) []byte {
	topicNames := append([]string(nil), requestedTopics...)
	sort.Strings(topicNames)

	response := make([]byte, 4, 128)
	response = append(response, correlationID[:]...)
	response = append(response, 0)
	response = binary.BigEndian.AppendUint32(response, 0)
	response = binary.AppendUvarint(response, uint64(len(topicNames)+1))
	for _, name := range topicNames {
		topic, exists := metadata[name]
		errorCode := int16(0)
		if !exists {
			errorCode = 3
		}
		response = binary.BigEndian.AppendUint16(response, uint16(errorCode))
		nameBytes := []byte(name)
		response = binary.AppendUvarint(response, uint64(len(nameBytes)+1))
		response = append(response, nameBytes...)
		response = append(response, topic.id[:]...)
		response = append(response, 0)

		partitions := make([]partitionMetadata, 0, len(topic.partitions))
		for _, partition := range topic.partitions {
			partitions = append(partitions, partition)
		}
		sort.Slice(partitions, func(i, j int) bool {
			return partitions[i].id < partitions[j].id
		})
		response = binary.AppendUvarint(response, uint64(len(partitions)+1))
		for _, partition := range partitions {
			response = binary.BigEndian.AppendUint16(response, 0)
			response = binary.BigEndian.AppendUint32(response, uint32(partition.id))
			response = binary.BigEndian.AppendUint32(response, uint32(partition.leaderID))
			response = binary.BigEndian.AppendUint32(response, uint32(partition.leaderEpoch))
			response = appendCompactInt32Array(response, partition.replicas)
			response = appendCompactInt32Array(response, partition.isr)
			response = appendCompactInt32Array(response, nil)
			response = appendCompactInt32Array(response, nil)
			response = appendCompactInt32Array(response, nil)
			response = append(response, 0)
		}
		response = binary.BigEndian.AppendUint32(response, 0)
		response = append(response, 0)
	}
	response = append(response, 0xff, 0)
	binary.BigEndian.PutUint32(response[:4], uint32(len(response)-4))
	return response
}

func appendCompactInt32Array(response []byte, values []int32) []byte {
	response = binary.AppendUvarint(response, uint64(len(values)+1))
	for _, value := range values {
		response = binary.BigEndian.AppendUint32(response, uint32(value))
	}
	return response
}
