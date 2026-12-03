// Copyright 2025 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package processor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/checkpoint"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/config"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/discovery"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/metrics"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/schema"
	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/sink"
	"github.com/KafScale/platform/v2/pkg/lfs"
	"github.com/aws/smithy-go"
)

var leaseRenewInterval = 10 * time.Second

const leaseReleaseTimeout = 5 * time.Second

const commitTimeout = 5 * time.Second

// Processor wires discovery, decoding, checkpointing, and sink writing.
type Processor struct {
	cfg            config.Config
	discover       discovery.Lister
	decode         decoder.Decoder
	store          checkpoint.Store
	sink           sink.Writer
	validator      schema.Validator
	lfsS3          lfs.S3Reader
	mappingByTopic map[string]config.Mapping
	unmapped       map[string]bool
	segmentEnd     map[string]int64
	decodeFailures map[string]decodeFailure
}

func New(cfg config.Config) (*Processor, error) {
	lister, err := discovery.New(cfg)
	if err != nil {
		return nil, err
	}
	decoderClient, err := decoder.New(cfg)
	if err != nil {
		return nil, err
	}
	writer, err := sink.New(cfg)
	if err != nil {
		return nil, err
	}
	validator, err := schema.New(cfg)
	if err != nil {
		return nil, err
	}
	store, err := checkpoint.New(cfg)
	if err != nil {
		return nil, err
	}

	mappingByTopic := make(map[string]config.Mapping, len(cfg.Mappings))
	lfsEnabled := false
	for _, mapping := range cfg.Mappings {
		mappingByTopic[mapping.Topic] = mapping
		if mapping.Lfs.Mode != "off" {
			lfsEnabled = true
		}
	}

	var lfsS3 lfs.S3Reader
	if lfsEnabled {
		if cfg.S3.Region == "" {
			return nil, fmt.Errorf("s3.region is required when lfs is enabled")
		}
		s3Client, err := lfs.NewS3Client(context.Background(), lfs.S3Config{
			Bucket:         cfg.S3.Bucket,
			Region:         cfg.S3.Region,
			Endpoint:       cfg.S3.Endpoint,
			ForcePathStyle: cfg.S3.PathStyle,
		})
		if err != nil {
			return nil, fmt.Errorf("lfs s3 client: %w", err)
		}
		lfsS3 = s3Client
	}

	return &Processor{
		cfg:            cfg,
		discover:       lister,
		decode:         decoderClient,
		store:          store,
		sink:           writer,
		validator:      validator,
		lfsS3:          lfsS3,
		mappingByTopic: mappingByTopic,
	}, nil
}

func (p *Processor) Run(ctx context.Context) error {
	ownerID, err := os.Hostname()
	if err != nil || ownerID == "" {
		ownerID = "worker"
	}

	pollInterval := time.Duration(p.cfg.Processor.PollIntervalSeconds) * time.Second
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			_ = p.sink.Close(ctx)
			return nil
		case <-ticker.C:
			if err := p.poll(ctx, ownerID); err != nil {
				return err
			}
		}
	}
}

type decodeFailure struct {
	topic        string
	storageTopic string
	partition    int32
	class        string
}

type partitionWork struct {
	topic     string
	partition int32
	segments  []discovery.SegmentRef
}

func (p *Processor) poll(ctx context.Context, ownerID string) error {
	segments, err := p.discover.ListCompleted(ctx)
	if err != nil {
		metrics.ErrorsTotal.WithLabelValues("discover").Inc()
		return nil
	}
	p.forgetSegments(segments)
	for _, work := range p.groupByPartition(segments) {
		if ctx.Err() != nil {
			return nil
		}
		lease, err := p.store.ClaimLease(ctx, work.topic, work.partition, ownerID)
		if errors.Is(err, checkpoint.ErrLeaseHeld) {
			p.dropFailures(work)
			continue
		}
		if err != nil {
			log.Printf("claim lease topic=%s partition=%d failed: %v", work.topic, work.partition, err)
			metrics.ErrorsTotal.WithLabelValues("checkpoint").Inc()
			continue
		}
		leaseLost := make(chan error, 1)
		partCtx, cancelPart := context.WithCancel(ctx)
		stopRenew := p.startLeaseRenewal(partCtx, lease, leaseLost, cancelPart)
		err = p.processPartition(partCtx, work, lease, leaseLost)
		stopRenew()
		cancelPart()
		p.releaseLease(ctx, lease)
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Processor) releaseLease(ctx context.Context, lease checkpoint.Lease) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseReleaseTimeout)
	defer cancel()
	if err := p.store.ReleaseLease(releaseCtx, lease); err != nil {
		log.Printf("release lease topic=%s partition=%d failed: %v", lease.Topic, lease.Partition, err)
	}
}

func (p *Processor) forgetSegments(segments []discovery.SegmentRef) {
	listed := make(map[string]bool, len(segments))
	for _, seg := range segments {
		listed[seg.SegmentKey] = true
	}
	for key := range p.segmentEnd {
		if !listed[key] {
			delete(p.segmentEnd, key)
		}
	}
	gone := map[string]decodeFailure{}
	for key, failure := range p.decodeFailures {
		if !listed[key] {
			delete(p.decodeFailures, key)
			gone[failure.topic+"/"+strconv.Itoa(int(failure.partition))] = failure
		}
	}
	for _, failure := range gone {
		p.refreshStalled(failure.topic, failure.partition)
	}
}

func (p *Processor) reportDecodeFailure(seg discovery.SegmentRef, committed int64, err error) {
	metrics.ErrorsTotal.WithLabelValues("decode").Inc()
	if p.decodeFailures == nil {
		p.decodeFailures = map[string]decodeFailure{}
	}
	class := failureClass(err)
	previous, seen := p.decodeFailures[seg.SegmentKey]
	p.decodeFailures[seg.SegmentKey] = decodeFailure{topic: seg.Topic, storageTopic: seg.CheckpointTopic(), partition: seg.Partition, class: class}
	p.refreshStalled(seg.Topic, seg.Partition)
	if seen && previous.class == class {
		return
	}
	log.Printf("decode segment topic=%s partition=%d segment=%s failed, partition stalled after offset %d, retrying next poll: %v", seg.Topic, seg.Partition, seg.SegmentKey, committed, err)
}

func failureClass(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return "s3 " + apiErr.ErrorCode()
	}
	var netErr net.Error
	if errors.As(err, &netErr) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "transport"
	}
	return "decode"
}

func (p *Processor) forgetFailure(seg discovery.SegmentRef) {
	if _, ok := p.decodeFailures[seg.SegmentKey]; !ok {
		return
	}
	delete(p.decodeFailures, seg.SegmentKey)
	p.refreshStalled(seg.Topic, seg.Partition)
}

func (p *Processor) refreshStalled(topic string, partition int32) {
	value := 0.0
	for _, failure := range p.decodeFailures {
		if failure.topic == topic && failure.partition == partition {
			value = 1
			break
		}
	}
	metrics.PartitionStalled.WithLabelValues(topic, strconv.Itoa(int(partition))).Set(value)
}

func (p *Processor) dropFailures(work partitionWork) {
	for key, failure := range p.decodeFailures {
		if failure.storageTopic == work.topic && failure.partition == work.partition {
			delete(p.decodeFailures, key)
		}
	}
	if len(work.segments) > 0 {
		p.refreshStalled(work.segments[0].Topic, work.partition)
	}
}

func (p *Processor) rememberSegmentEnd(seg discovery.SegmentRef, records []decoder.Record) {
	if p.segmentEnd == nil {
		p.segmentEnd = map[string]int64{}
	}
	end := seg.BaseOffset - 1
	for _, record := range records {
		if record.Offset > end {
			end = record.Offset
		}
	}
	p.segmentEnd[seg.SegmentKey] = end
}

func leaseIsLost(leaseLost <-chan error) bool {
	select {
	case err := <-leaseLost:
		if err != nil {
			log.Printf("lease renewal failed: %v", err)
		}
		metrics.ErrorsTotal.WithLabelValues("checkpoint").Inc()
		return true
	default:
		return false
	}
}

func (p *Processor) groupByPartition(segments []discovery.SegmentRef) []partitionWork {
	byKey := map[string]*partitionWork{}
	keys := []string{}
	for _, seg := range segments {
		if _, ok := p.mappingByTopic[seg.Topic]; !ok {
			p.logUnmapped(seg.Topic)
			continue
		}
		key := fmt.Sprintf("%s/%d", seg.CheckpointTopic(), seg.Partition)
		work := byKey[key]
		if work == nil {
			work = &partitionWork{topic: seg.CheckpointTopic(), partition: seg.Partition}
			byKey[key] = work
			keys = append(keys, key)
		}
		work.segments = append(work.segments, seg)
	}
	sort.Strings(keys)
	out := make([]partitionWork, 0, len(keys))
	for _, key := range keys {
		work := byKey[key]
		sort.SliceStable(work.segments, func(i, j int) bool {
			return work.segments[i].BaseOffset < work.segments[j].BaseOffset
		})
		out = append(out, *work)
	}
	return out
}

func (p *Processor) logUnmapped(topic string) {
	if p.unmapped == nil {
		p.unmapped = map[string]bool{}
	}
	if p.unmapped[topic] {
		return
	}
	p.unmapped[topic] = true
	log.Printf("skipping topic %q: no table mapping", topic)
}

func (p *Processor) processPartition(ctx context.Context, work partitionWork, lease checkpoint.Lease, leaseLost <-chan error) error {
	state, err := p.store.LoadOffset(ctx, work.topic, work.partition)
	if err != nil {
		if ctx.Err() == nil {
			metrics.ErrorsTotal.WithLabelValues("checkpoint").Inc()
		}
		return nil
	}
	committed := state.Offset
	for i, seg := range work.segments {
		if leaseIsLost(leaseLost) || ctx.Err() != nil {
			return nil
		}
		if i+1 < len(work.segments) && work.segments[i+1].BaseOffset <= committed+1 {
			p.forgetFailure(seg)
			continue
		}
		if end, ok := p.segmentEnd[seg.SegmentKey]; ok && end <= committed {
			p.forgetFailure(seg)
			continue
		}

		decoded, err := p.decode.Decode(ctx, seg.SegmentKey, seg.IndexKey, seg.Topic, seg.Partition)
		if err != nil {
			if ctx.Err() == nil {
				p.reportDecodeFailure(seg, committed, err)
			}
			return nil
		}
		if _, failed := p.decodeFailures[seg.SegmentKey]; failed {
			delete(p.decodeFailures, seg.SegmentKey)
			log.Printf("decode segment topic=%s partition=%d segment=%s succeeded after earlier failures", seg.Topic, seg.Partition, seg.SegmentKey)
		}
		p.refreshStalled(seg.Topic, seg.Partition)

		p.rememberSegmentEnd(seg, decoded)
		records := filterRecords(mapRecords(decoded), committed)
		if len(records) == 0 {
			continue
		}
		highest := records[len(records)-1].Offset
		for _, record := range records {
			if record.Offset > highest {
				highest = record.Offset
			}
		}
		resolved, err := p.resolveLfsRecords(ctx, records, p.mappingByTopic[seg.Topic].Lfs, seg.Topic)
		if err != nil {
			if ctx.Err() == nil {
				metrics.ErrorsTotal.WithLabelValues("lfs").Inc()
			}
			return nil
		}
		records, invalid, err := validateRecords(ctx, resolved, p.validator)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			metrics.ErrorsTotal.WithLabelValues("schema").Inc()
			if errors.Is(err, schema.ErrInvalidRecord) {
				return err
			}
			log.Printf("schema validation topic=%s partition=%d failed, retrying next poll: %v", work.topic, work.partition, err)
			return nil
		}
		if invalid > 0 {
			metrics.RecordsTotal.WithLabelValues(seg.Topic, "invalid").Add(float64(invalid))
		}
		records, missing := dropMissingRequired(records, p.mappingByTopic[seg.Topic].Schema.Columns)
		if missing > 0 {
			metrics.RecordsTotal.WithLabelValues(seg.Topic, "missing_required").Add(float64(missing))
		}
		if len(records) == 0 {
			if !p.commit(ctx, lease, work, highest) {
				return nil
			}
			committed = highest
			continue
		}

		start := time.Now()
		if err := p.sink.Write(ctx, records); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			first := records[0]
			last := records[len(records)-1]
			log.Printf("sink write failed topic=%s partition=%d offsets=%d-%d: %T %v", first.Topic, first.Partition, first.Offset, last.Offset, err, err)
			log.Printf("sink write error details: %+v", err)
			metrics.ErrorsTotal.WithLabelValues("sink").Inc()
			return nil
		}
		metrics.WriteLatency.WithLabelValues(seg.Topic).Observe(float64(time.Since(start).Milliseconds()))
		if leaseIsLost(leaseLost) {
			return nil
		}

		if !p.commit(ctx, lease, work, highest) {
			return nil
		}
		committed = highest
		last := records[len(records)-1]
		metrics.RecordsTotal.WithLabelValues(seg.Topic, "written").Add(float64(len(records)))
		metrics.BatchesTotal.WithLabelValues(seg.Topic).Inc()
		metrics.LastOffset.WithLabelValues(seg.Topic, fmt.Sprintf("%d", seg.Partition)).Set(float64(highest))
		metrics.WatermarkOffset.WithLabelValues(seg.Topic, fmt.Sprintf("%d", seg.Partition)).Set(float64(highest))
		metrics.WatermarkTimestamp.WithLabelValues(seg.Topic, fmt.Sprintf("%d", seg.Partition)).Set(float64(last.Timestamp))
	}
	return nil
}

func (p *Processor) commit(ctx context.Context, lease checkpoint.Lease, work partitionWork, offset int64) bool {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	err := p.store.CommitOffset(cctx, lease, checkpoint.OffsetState{
		Topic:     work.topic,
		Partition: work.partition,
		Offset:    offset,
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		log.Printf("commit offset topic=%s partition=%d offset=%d failed: %v", work.topic, work.partition, offset, err)
		metrics.ErrorsTotal.WithLabelValues("checkpoint").Inc()
		return false
	}
	return true
}

func filterRecords(records []sink.Record, offset int64) []sink.Record {
	if len(records) == 0 {
		return records
	}

	filtered := records[:0]
	for _, record := range records {
		if record.Offset > offset {
			filtered = append(filtered, record)
		}
	}
	return filtered
}

func mapRecords(records []decoder.Record) []sink.Record {
	out := make([]sink.Record, 0, len(records))
	for _, record := range records {
		out = append(out, sink.Record{
			Topic:     record.Topic,
			Partition: record.Partition,
			Offset:    record.Offset,
			Timestamp: record.Timestamp,
			Key:       record.Key,
			Value:     record.Value,
			Headers:   record.Headers,
			Columns:   nil,
		})
	}
	return out
}

func dropMissingRequired(records []sink.Record, columns []config.Column) ([]sink.Record, int) {
	kept := records[:0]
	missing := 0
	for _, record := range records {
		if name := sink.MissingRequiredColumn(columns, record); name != "" {
			log.Printf("skipping record topic=%s partition=%d offset=%d: no value for required column %q", record.Topic, record.Partition, record.Offset, name)
			missing++
			continue
		}
		kept = append(kept, record)
	}
	return kept, missing
}

func validateRecords(ctx context.Context, records []sink.Record, validator schema.Validator) ([]sink.Record, int, error) {
	if validator == nil || validator.Mode() == schema.ModeOff {
		return records, 0, nil
	}

	valid := records[:0]
	invalid := 0
	for _, record := range records {
		if err := validator.Validate(ctx, record.Topic, record.Value); err != nil {
			if !errors.Is(err, schema.ErrInvalidRecord) || validator.Mode() == schema.ModeStrict {
				return nil, invalid, err
			}
			invalid++
			continue
		}
		valid = append(valid, record)
	}
	return valid, invalid, nil
}

func (p *Processor) startLeaseRenewal(ctx context.Context, lease checkpoint.Lease, leaseLost chan<- error, onLost func()) func() {
	renewCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		ticker := time.NewTicker(leaseRenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				if err := p.store.RenewLease(renewCtx, lease); err != nil {
					select {
					case leaseLost <- err:
					default:
					}
					onLost()
					return
				}
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
}
