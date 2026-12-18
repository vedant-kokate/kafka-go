[![progress-banner](https://backend.codecrafters.io/progress/kafka/664465a8-0830-4de9-8099-c67c761080e7)](https://app.codecrafters.io/users/vedant-kokate?r=2qF)

# Kafka broker in Go

A small Kafka broker written from scratch in Go, in about 1,200 lines, using only the standard library. It speaks the Kafka wire protocol over TCP on port 9092. It answers ApiVersions, DescribeTopicPartitions, Fetch and Produce requests. Topics and partitions come from a KRaft cluster metadata log, and records are stored in on-disk partition logs.

It was built for the CodeCrafters [Build Your Own Kafka](https://codecrafters.io/challenges/kafka) challenge.

Here is an ApiVersions (v4) request sent by hand with correlation ID 7, and the broker's reply:

```console
$ printf '\x00\x00\x00\x0c\x00\x12\x00\x04\x00\x00\x00\x07\x00\x00\x00\x00' | nc -w 1 localhost 9092 | xxd
00000000: 0000 0028 0000 0007 0000 0500 0000 0000  ...(............
00000010: 0b00 0001 0000 0010 0000 1200 0000 0400  ................
00000020: 004b 0000 0000 0000 0000 0000            .K..........
```

The reply is a 40-byte message (`0000 0028`). It echoes correlation ID 7, has error code 0, and lists four APIs with their version ranges: Produce 0–11, Fetch 0–16, ApiVersions 0–4 and DescribeTopicPartitions 0.

## Supported requests

| API | Key | What the broker does |
| --- | --- | --- |
| ApiVersions | 18 | Lists the supported APIs and their versions. A version outside 0–4 gets error 35 (`UNSUPPORTED_VERSION`) |
| DescribeTopicPartitions | 75 | Returns each requested topic's ID and partitions, with leader, leader epoch, replicas and in-sync replicas. Topics are sorted by name. An unknown topic gets error 3 (`UNKNOWN_TOPIC_OR_PARTITION`) |
| Fetch | 1 | Returns the stored record batches for each requested partition, with high watermark, last stable offset and log start offset. An unknown topic ID gets error 100 (`UNKNOWN_TOPIC_ID`), and an unknown partition gets error 3 |
| Produce | 0 | Appends the record batches to the partition's log file and returns a result for each partition. An unknown topic or partition gets error 3 |

The broker handles several clients at once, one goroutine per connection, and each connection can send any number of requests.

## Code layout

| File | What's in it |
| --- | --- |
| [`app/main.go`](app/main.go) | The TCP server, request parsing, and building the ApiVersions, Fetch and Produce responses |
| [`app/metadata.go`](app/metadata.go) | Reading the cluster metadata log and `meta.properties`, reading and appending partition logs, and the DescribeTopicPartitions response |
| [`app/metadata_test.go`](app/metadata_test.go) | Unit tests for parsing, metadata loading, log reading and writing, and each response |

## How it works

**Framing.** Every Kafka message starts with a 4-byte big-endian length. The broker reads the length, then reads exactly that many bytes through an `io.LimitReader`. Whatever part of a request it doesn't need is read and thrown away, so the next request on the connection always starts at the right byte.

**Request headers.** The header holds the API key, the API version, the correlation ID and the client ID. Newer ("flexible") versions add a tagged-fields section after the header. Which requests have it depends on the API and its version, and the broker checks this before reading the body.

**Kafka's encodings.** Newer versions use compact strings and arrays. Their length is stored as an unsigned varint holding length + 1, so 0 can mean null. Records use zig-zag signed varints. Both are decoded by hand on top of `encoding/binary`.

**Cluster metadata.** Kafka in KRaft mode keeps its topic list in a log, `/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log`. That log is a series of record batches. The broker reads it on every request that needs it and picks out two record types:
- Topic records, which map a topic name to its UUID.
- Partition records, which give a partition's leader, leader epoch, replicas, in-sync replicas and log directories.

Other record types are skipped.

**Fetch.** A Fetch request names topics by UUID. The broker looks up the topic name, then reads `<topic>-<partition>/00000000000000000000.log`. It sends the file's bytes back unchanged, because the file already holds record batches in Kafka's on-disk format. To report the offsets, it walks the batch headers: the first batch's base offset is the log start offset, and the end of the last batch is the high watermark.

**Produce.** A Produce request names topics by name. A partition is accepted when it exists in the metadata and, if the partition lists log directories, one of its replicas is this broker's node ID and directory ID from `meta.properties`. The record batches are appended to the partition's log file, which is created if needed, and synced to disk before the response is sent.

## Limitations

- **Only newer request versions are parsed.** Produce bodies are read for v9 and later, and Fetch bodies for v12 and later. Older versions are answered but their topics are ignored.
- **Offsets aren't assigned.** Produced batches are written exactly as received, and the response always reports base offset 0. A real broker gives each batch the next free offset.
- **One log segment per partition.** Every partition uses a single `00000000000000000000.log` file, with no segment rolling, retention or index files.
- **Fetch ignores its limits.** The fetch offset, `max_bytes` and wait time aren't used. Fetch always returns the whole partition log.
- **No replication, consumer groups or transactions.** Only the four APIs above exist. An unknown API key gets an ApiVersions response.
- **Metadata is re-read on every request.** Nothing is cached, so changes to the metadata log show up on the next request.

## Running it

Requires Go 1.27 or newer. `your_program.sh` builds the broker into `/tmp/codecrafters-build-kafka-go` and starts it on port 9092.

```sh
./your_program.sh
```

Fetch, Produce and DescribeTopicPartitions need a KRaft metadata log under `/tmp/kraft-combined-logs`. The CodeCrafters tester creates one for each test.

Run the unit tests with:

```sh
go test ./...
```

The broker was also tested against CodeCrafters' tester with `codecrafters submit`.
