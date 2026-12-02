// Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// This project is supported and financed by Scalytics, Inc. (www.scalytics.io).
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package decoder

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/config"
	"github.com/kafscale/platform/v2/addons/processors/sql-processor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	segmentHeaderLen     = 32
	segmentFooterLen     = 16
	segmentMagic         = "KAFS"
	indexMagic           = "IDX\x00"
	recordBatchHeaderLen = 61
	segmentEndMagic      = "END!"
)

var ErrIncompleteSegment = errors.New("segment footer is missing")

type Header struct {
	Key   string
	Value []byte
}

type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []Header
}

type Decoder interface {
	Decode(ctx context.Context, segmentKey, indexKey string, topic string, partition int32) ([]Record, error)
}

type Segment struct {
	Key       string
	Topic     string
	Partition int32
	Version   SegmentVersion

	VerifyFooter bool
}

type SegmentDecoder interface {
	DecodeSegment(ctx context.Context, segment Segment) ([]Record, error)
}

type SegmentRetainer interface {
	RetainSegments(topic string, keys map[string]struct{})
}

type GetObjectAPI interface {
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

func New(cfg config.Config) (Decoder, error) {
	loadOptions := []func(*awsconfig.LoadOptions) error{}
	if cfg.S3.Region != "" {
		loadOptions = append(loadOptions, awsconfig.WithRegion(cfg.S3.Region))
	}
	if cfg.S3.Endpoint != "" {
		resolver := aws.EndpointResolverWithOptionsFunc(func(service, region string, _ ...interface{}) (aws.Endpoint, error) {
			if service == s3.ServiceID {
				return aws.Endpoint{URL: cfg.S3.Endpoint, SigningRegion: region}, nil
			}
			return aws.Endpoint{}, &aws.EndpointNotFoundError{}
		})
		loadOptions = append(loadOptions, awsconfig.WithEndpointResolverWithOptions(resolver))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(opts *s3.Options) {
		if cfg.S3.PathStyle {
			opts.UsePathStyle = true
		}
	})

	return NewS3(client, cfg), nil
}

func NewS3(client GetObjectAPI, cfg config.Config) Decoder {
	return &s3Decoder{
		client:        client,
		bucket:        cfg.S3.Bucket,
		metrics:       newS3Metrics(),
		segmentBudget: segmentBudgetOrDefault(cfg.Query.MaxDecompressedBytes),
		cache:         newSegmentCache(cfg.SegmentCache.MaxBytes, cfg.SegmentCache.MaxSegmentBytes),
	}
}

type s3Decoder struct {
	client        GetObjectAPI
	bucket        string
	metrics       s3Metrics
	segmentBudget int64
	cache         *segmentCache
}

type s3Metrics struct {
	requests     *prometheus.CounterVec
	errors       *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	bytes        prometheus.Counter
	decodeErrors prometheus.Counter
}

func newS3Metrics() s3Metrics {
	return s3Metrics{
		requests:     metrics.S3Requests,
		errors:       metrics.S3Errors,
		duration:     metrics.S3Duration,
		bytes:        metrics.S3Bytes,
		decodeErrors: metrics.DecodeErrors,
	}
}

// Decode only needs the segment payload; segment/index pairing is validated during discovery.
func (d *s3Decoder) Decode(ctx context.Context, segmentKey, _ string, topic string, partition int32) ([]Record, error) {
	return d.DecodeSegment(ctx, Segment{Key: segmentKey, Topic: topic, Partition: partition})
}

func (d *s3Decoder) DecodeSegment(ctx context.Context, segment Segment) ([]Record, error) {
	cacheable := d.cache != nil && segment.Version.known()
	var segmentBytes []byte
	cached := false
	if cacheable {
		segmentBytes, cached = d.cache.get(segment.Key, segment.Version)
		if cached {
			metrics.SegmentCacheHits.Inc()
		} else {
			metrics.SegmentCacheMisses.Inc()
		}
	}
	var object SegmentVersion
	if !cached {
		var err error
		segmentBytes, object, err = d.getObject(ctx, "get", segment.Key)
		if err != nil {
			if d.cache != nil {
				d.cache.remove(segment.Key)
			}
			return nil, fmt.Errorf("download segment: %w", err)
		}
	}

	if segment.VerifyFooter && !hasEndMagic(segmentBytes) {
		if d.cache != nil {
			d.cache.remove(segment.Key)
		}
		return nil, fmt.Errorf("segment %s: %w", segment.Key, ErrIncompleteSegment)
	}

	records, err := decodeSegment(segmentBytes, segment.Topic, segment.Partition, d.segmentBudget)
	if err != nil {
		if d.cache != nil {
			d.cache.remove(segment.Key)
		}
		d.metrics.decodeErrors.Inc()
		if decodeFailureLog.first(segment.Key, err.Error()) {
			log.Printf("decode segment topic=%s partition=%d segment=%s failed: %v", segment.Topic, segment.Partition, segment.Key, err)
		}
		return nil, fmt.Errorf("decode segment %s: %w", segment.Key, err)
	}
	if cacheable && !cached && segment.Version.matchesObject(object) {
		d.cache.put(segment.Key, segment.Topic, segment.Version, segmentBytes)
	}
	return records, nil
}

func (d *s3Decoder) RetainSegments(topic string, keys map[string]struct{}) {
	if d.cache != nil {
		d.cache.retain(topic, keys)
	}
}

const decodeFailureLogLimit = 4096

type failureLog struct {
	mu   sync.Mutex
	seen map[string]string
}

var decodeFailureLog = &failureLog{}

func (l *failureLog) first(key, reason string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen[key] == reason {
		return false
	}
	if l.seen == nil || len(l.seen) >= decodeFailureLogLimit {
		l.seen = make(map[string]string)
	}
	l.seen[key] = reason
	return true
}

func (d *s3Decoder) getObject(ctx context.Context, op, key string) ([]byte, SegmentVersion, error) {
	start := time.Now()
	d.metrics.requests.WithLabelValues(op).Inc()
	resp, err := d.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(d.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		d.metrics.errors.WithLabelValues(op).Inc()
		metrics.ObserveDuration(d.metrics.duration.WithLabelValues(op), time.Since(start))
		return nil, SegmentVersion{}, err
	}
	defer resp.Body.Close()

	data, err := readBody(resp.Body, resp.ContentLength)
	metrics.ObserveDuration(d.metrics.duration.WithLabelValues(op), time.Since(start))
	if err != nil {
		d.metrics.errors.WithLabelValues(op).Inc()
		return nil, SegmentVersion{}, err
	}
	d.metrics.bytes.Add(float64(len(data)))
	return data, SegmentVersion{Size: int64(len(data)), Modified: aws.ToTime(resp.LastModified), ETag: aws.ToString(resp.ETag)}, nil
}

const maxPresizedBody = 256 << 20

func readBody(body io.Reader, length *int64) ([]byte, error) {
	if length == nil || *length <= 0 || *length > maxPresizedBody {
		return io.ReadAll(body)
	}
	data := make([]byte, *length)
	n, err := io.ReadFull(body, data)
	if err != nil {
		return nil, err
	}
	rest, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	if len(rest) > 0 {
		data = append(data[:n:n], rest...)
	}
	return data, nil
}

func hasEndMagic(segment []byte) bool {
	return len(segment) >= len(segmentEndMagic) && string(segment[len(segment)-len(segmentEndMagic):]) == segmentEndMagic
}

func decodeSegment(segment []byte, topic string, partition int32, budget int64) ([]Record, error) {
	if len(segment) < segmentHeaderLen+segmentFooterLen {
		return nil, fmt.Errorf("segment too small")
	}
	if string(segment[:4]) != segmentMagic {
		return nil, fmt.Errorf("invalid segment magic")
	}

	body := segment[segmentHeaderLen : len(segment)-segmentFooterLen]
	return decodeRecordBatches(body, topic, partition, segmentBudgetOrDefault(budget))
}

func decodeRecordBatches(data []byte, topic string, partition int32, budget int64) ([]Record, error) {
	const frameHeaderLen = 12
	var records []Record
	remaining := budget
	offset := 0
	for offset+frameHeaderLen <= len(data) {
		batchLen := int(binary.BigEndian.Uint32(data[offset+8 : offset+12]))
		if batchLen <= 0 {
			break
		}
		frameLen := frameHeaderLen + batchLen
		if offset+frameLen > len(data) {
			break
		}
		batch := data[offset : offset+frameLen]
		batchRecords, used, err := decodeBatchRecords(batch, topic, partition, remaining, budget)
		if err != nil {
			return nil, err
		}
		records = append(records, batchRecords...)
		remaining -= used
		offset += frameLen
	}
	return records, nil
}

func decodeBatchRecords(batch []byte, topic string, partition int32, remaining, budget int64) ([]Record, int64, error) {
	if len(batch) < recordBatchHeaderLen {
		return nil, 0, fmt.Errorf("record batch too small")
	}

	attributes := int16(binary.BigEndian.Uint16(batch[21:23]))
	baseOffset := int64(binary.BigEndian.Uint64(batch[0:8]))
	firstTimestamp := int64(binary.BigEndian.Uint64(batch[27:35]))
	recordCount := int32(binary.BigEndian.Uint32(batch[57:61]))
	if recordCount <= 0 {
		return nil, 0, nil
	}

	recordsData, err := decompressRecords(batch[recordBatchHeaderLen:], attributes, baseOffset, remaining, budget)
	if err != nil {
		return nil, 0, err
	}
	reader := bytes.NewReader(recordsData)
	records := make([]Record, 0, min(int(recordCount), len(recordsData)/minRecordBytes))
	for i := int32(0); i < recordCount; i++ {
		record, err := decodeRecord(reader, baseOffset, firstTimestamp, topic, partition)
		if err != nil {
			return nil, 0, fmt.Errorf("decode record %d of the batch at offset %d: %w", i, baseOffset, err)
		}
		records = append(records, record)
	}
	return records, int64(len(recordsData)), nil
}

func decodeRecord(reader *bytes.Reader, baseOffset int64, baseTimestamp int64, topic string, partition int32) (Record, error) {
	length, err := readVarint(reader)
	if err != nil {
		return Record{}, err
	}
	if length < 0 {
		return Record{}, fmt.Errorf("invalid record length")
	}

	if int(length) > reader.Len() {
		return Record{}, fmt.Errorf("record length %d exceeds the %d bytes left in the batch", length, reader.Len())
	}

	recordData := make([]byte, length)
	if _, err := io.ReadFull(reader, recordData); err != nil {
		return Record{}, err
	}
	buf := bytes.NewReader(recordData)

	_, err = buf.ReadByte()
	if err != nil {
		return Record{}, err
	}

	timestampDelta, err := readVarint(buf)
	if err != nil {
		return Record{}, err
	}
	offsetDelta, err := readVarint(buf)
	if err != nil {
		return Record{}, err
	}

	keyLen, err := readVarint(buf)
	if err != nil {
		return Record{}, err
	}
	key, err := readNullableBytes(buf, keyLen)
	if err != nil {
		return Record{}, err
	}

	valueLen, err := readVarint(buf)
	if err != nil {
		return Record{}, err
	}
	value, err := readNullableBytes(buf, valueLen)
	if err != nil {
		return Record{}, err
	}

	headerCount, err := readVarint(buf)
	if err != nil {
		return Record{}, err
	}
	if headerCount < 0 {
		return Record{}, fmt.Errorf("invalid header count %d", headerCount)
	}
	headers := make([]Header, 0, min(int(headerCount), buf.Len()/2))
	for i := int32(0); i < headerCount; i++ {
		headerKeyLen, err := readVarint(buf)
		if err != nil {
			return Record{}, err
		}
		headerKey, err := readString(buf, headerKeyLen)
		if err != nil {
			return Record{}, err
		}
		headerValLen, err := readVarint(buf)
		if err != nil {
			return Record{}, err
		}
		headerVal, err := readNullableBytes(buf, headerValLen)
		if err != nil {
			return Record{}, err
		}
		headers = append(headers, Header{Key: headerKey, Value: headerVal})
	}

	return Record{
		Topic:     topic,
		Partition: partition,
		Offset:    baseOffset + int64(offsetDelta),
		Timestamp: baseTimestamp + int64(timestampDelta),
		Key:       key,
		Value:     value,
		Headers:   headers,
	}, nil
}

func parseIndex(data []byte) ([]indexEntry, error) {
	if len(data) < 16 {
		return nil, fmt.Errorf("index too small")
	}
	if string(data[:4]) != indexMagic {
		return nil, fmt.Errorf("invalid index magic")
	}
	entryCount := int(binary.BigEndian.Uint32(data[6:10]))
	entries := make([]indexEntry, 0, entryCount)
	offset := 16
	for i := 0; i < entryCount; i++ {
		if offset+12 > len(data) {
			return nil, fmt.Errorf("index entry out of bounds")
		}
		entry := indexEntry{
			Offset:   int64(binary.BigEndian.Uint64(data[offset : offset+8])),
			Position: int32(binary.BigEndian.Uint32(data[offset+8 : offset+12])),
		}
		entries = append(entries, entry)
		offset += 12
	}
	return entries, nil
}

type indexEntry struct {
	Offset   int64
	Position int32
}

func readVarint(reader *bytes.Reader) (int32, error) {
	var shift uint
	var value int32
	for {
		b, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}
		value |= int32(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 28 {
			return 0, errors.New("varint too long")
		}
	}
	return zigZagDecode(value), nil
}

func zigZagDecode(value int32) int32 {
	return (value >> 1) ^ -(value & 1)
}

func readNullableBytes(reader *bytes.Reader, length int32) ([]byte, error) {
	if length < 0 {
		return nil, nil
	}
	if int(length) > reader.Len() {
		return nil, io.ErrUnexpectedEOF
	}
	data := make([]byte, length)
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, err
	}
	return data, nil
}

func readString(reader *bytes.Reader, length int32) (string, error) {
	data, err := readNullableBytes(reader, length)
	if err != nil {
		return "", err
	}
	if data == nil {
		return "", nil
	}
	return string(data), nil
}

func compressionType(attributes int16) int8 {
	return int8(attributes & 0x07)
}

var batchDecompressor = newDecompressor(maxDecompressedBatchBytes)

var codecNames = map[int16]string{1: "gzip", 2: "snappy", 3: "lz4", 4: "zstd"}

func decompressRecords(data []byte, attributes int16, baseOffset int64, remaining, budget int64) ([]byte, error) {
	codec := int16(compressionType(attributes))
	if codec == 0 {
		if int64(len(data)) > remaining {
			return nil, fmt.Errorf("batch at offset %d exceeds the decompressed size budget of %d bytes: %w", baseOffset, budget, errSegmentDecompressedTooLarge)
		}
		return data, nil
	}
	name, ok := codecNames[codec]
	if !ok {
		return nil, fmt.Errorf("batch at offset %d uses unknown compression codec %d", baseOffset, codec)
	}
	out, err := batchDecompressor.decompress(data, codec, remaining)
	if err != nil {
		return nil, fmt.Errorf("decompress %s batch at offset %d: %w", name, baseOffset, err)
	}
	return out, nil
}
