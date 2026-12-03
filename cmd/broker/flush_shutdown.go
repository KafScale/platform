// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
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

package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/KafScale/platform/v2/pkg/storage"
)

const (
	defaultFlushIntervalMs = 500
	shutdownFlushTimeout   = 10 * time.Second
)

func flushIntervalFromEnv(logger *slog.Logger) time.Duration {
	ms := parseEnvInt("KAFSCALE_FLUSH_INTERVAL_MS", defaultFlushIntervalMs)
	if ms <= 0 {
		logger.Warn("KAFSCALE_FLUSH_INTERVAL_MS must be positive, using the default", "value", ms, "default", defaultFlushIntervalMs)
		ms = defaultFlushIntervalMs
	}
	return time.Duration(ms) * time.Millisecond
}

func (h *handler) flushAllLogs(ctx context.Context) {
	h.logMu.Lock()
	var logs []*storage.PartitionLog
	for _, partitions := range h.logs {
		for _, plog := range partitions {
			logs = append(logs, plog)
		}
	}
	h.logMu.Unlock()
	for _, plog := range logs {
		if err := plog.Flush(ctx); err != nil {
			h.logger.Warn("flush on shutdown failed", "error", err)
		}
	}
}
