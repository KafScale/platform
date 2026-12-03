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

package sink

import (
	"context"

	"github.com/KafScale/platform/v2/addons/processors/iceberg-processor/internal/decoder"
)

// Record models a decoded record payload passed to the sink.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   []decoder.Header
	Columns   map[string]interface{}
}

// Writer writes records to a downstream system (Iceberg, OLAP, etc).
// Write returns how many records it left out because they had no value for a required column.
type Writer interface {
	Write(ctx context.Context, records []Record) (skipped int, err error)
	Close(ctx context.Context) error
}
