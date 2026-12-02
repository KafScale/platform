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
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	maxDecompressedBatchBytes          = 256 << 20
	defaultMaxDecompressedSegmentBytes = 1 << 30
	minRecordBytes                     = 7
)

var (
	errDecompressedTooLarge        = errors.New("decompressed size exceeds the limit")
	errSegmentDecompressedTooLarge = errors.New("decompressed size exceeds the segment budget")
	errMalformedXerial             = errors.New("malformed xerial framing")
	xerialPrefix                   = []byte{130, 83, 78, 65, 80, 80, 89, 0}
)

type decompressor struct {
	limit int64
	zstd  *zstd.Decoder
}

func newDecompressor(limit int64) *decompressor {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(uint64(limit)), zstd.WithDecoderLowmem(true))
	if err != nil {
		panic(err)
	}
	return &decompressor{limit: limit, zstd: dec}
}

func segmentBudgetOrDefault(n int64) int64 {
	if n <= 0 {
		return defaultMaxDecompressedSegmentBytes
	}
	return n
}

func sizeLimitError(limit, batchLimit int64) error {
	if limit < batchLimit {
		return fmt.Errorf("%w of %d bytes", errSegmentDecompressedTooLarge, limit)
	}
	return fmt.Errorf("%w of %d bytes", errDecompressedTooLarge, limit)
}

func (d *decompressor) decompress(data []byte, codec int16, remaining int64) ([]byte, error) {
	limit := d.limit
	if remaining < limit {
		limit = remaining
	}
	if limit < 0 {
		limit = 0
	}
	switch codec {
	case 1:
		reader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		return d.readAll(reader, limit)
	case 2:
		return d.snappy(data, limit)
	case 3:
		return d.readAll(lz4.NewReader(bytes.NewReader(data)), limit)
	case 4:
		out, err := d.decodeZstd(data, limit)
		if err != nil {
			if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
				return nil, sizeLimitError(limit, d.limit)
			}
			return nil, err
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown compression codec %d", codec)
	}
}

func (d *decompressor) decodeZstd(data []byte, limit int64) ([]byte, error) {
	dec := d.zstd
	if limit < d.limit {
		tmp, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(uint64(limit)), zstd.WithDecoderLowmem(true))
		if err != nil {
			return nil, err
		}
		defer tmp.Close()
		dec = tmp
	}
	return dec.DecodeAll(data, nil)
}

func (d *decompressor) readAll(reader io.Reader, limit int64) ([]byte, error) {
	out := make([]byte, 0, 64*1024)
	buf := make([]byte, 32*1024)
	r := io.LimitReader(reader, limit+1)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if int64(len(out)+n) > limit {
				return nil, sizeLimitError(limit, d.limit)
			}
			if cap(out) < len(out)+n {
				next := len(out) + n
				if grown := cap(out) * 2; grown > next {
					next = grown
				}
				if int64(next) > limit+1 {
					next = int(limit) + 1
				}
				grew := make([]byte, len(out), next)
				copy(grew, out)
				out = grew
			}
			out = append(out, buf[:n]...)
		}
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (d *decompressor) snappy(data []byte, limit int64) ([]byte, error) {
	if len(data) > 16 && bytes.HasPrefix(data, xerialPrefix) {
		return d.xerial(data[16:], limit)
	}
	size, err := s2.DecodedLen(data)
	if err != nil {
		return nil, err
	}
	if int64(size) > limit {
		return nil, sizeLimitError(limit, d.limit)
	}
	return s2.Decode(make([]byte, 0, size), data)
}

func (d *decompressor) xerial(data []byte, limit int64) ([]byte, error) {
	var chunks [][]byte
	var total int64
	for len(data) > 0 {
		if len(data) < 4 {
			return nil, errMalformedXerial
		}
		size := int64(binary.BigEndian.Uint32(data))
		data = data[4:]
		if size > int64(len(data)) {
			return nil, errMalformedXerial
		}
		chunk := data[:size]
		data = data[size:]
		decoded, err := s2.DecodedLen(chunk)
		if err != nil {
			return nil, err
		}
		total += int64(decoded)
		if total > limit {
			return nil, sizeLimitError(limit, d.limit)
		}
		chunks = append(chunks, chunk)
	}
	out := make([]byte, 0, total)
	for _, chunk := range chunks {
		decoded, err := s2.Decode(nil, chunk)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded...)
	}
	return out, nil
}
