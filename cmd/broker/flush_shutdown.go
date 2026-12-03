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
	"sync"
	"sync/atomic"
	"time"

	"github.com/KafScale/platform/v2/pkg/storage"
)

const (
	defaultFlushIntervalMs      = 500
	defaultShutdownFlushSeconds = 20
	shutdownDrainTimeout        = 5 * time.Second
)

var shutdownFlushParallelism = 8

func flushIntervalFromEnv(logger *slog.Logger) time.Duration {
	ms := parseEnvInt("KAFSCALE_FLUSH_INTERVAL_MS", defaultFlushIntervalMs)
	if ms <= 0 {
		logger.Warn("KAFSCALE_FLUSH_INTERVAL_MS must be positive, using the default", "value", ms, "default", defaultFlushIntervalMs)
		ms = defaultFlushIntervalMs
	}
	return time.Duration(ms) * time.Millisecond
}

func shutdownFlushTimeoutFromEnv(logger *slog.Logger) time.Duration {
	seconds := parseEnvInt("KAFSCALE_SHUTDOWN_FLUSH_TIMEOUT_SECONDS", defaultShutdownFlushSeconds)
	if seconds <= 0 {
		logger.Warn("KAFSCALE_SHUTDOWN_FLUSH_TIMEOUT_SECONDS must be positive, using the default", "value", seconds, "default", defaultShutdownFlushSeconds)
		seconds = defaultShutdownFlushSeconds
	}
	return time.Duration(seconds) * time.Second
}

func waitBounded(wait func(), timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func (h *handler) shutdownFlush(wait func(), drainTimeout, flushTimeout time.Duration) (bool, int) {
	drained := waitBounded(wait, drainTimeout)
	if !drained {
		h.logger.Warn("in-flight requests were still running when the drain time ran out", "timeout", drainTimeout)
	}
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	return drained, h.flushAllLogs(ctx)
}

func (h *handler) flushAllLogs(ctx context.Context) int {
	h.logMu.Lock()
	var logs []*storage.PartitionLog
	for _, partitions := range h.logs {
		for _, plog := range partitions {
			if plog != nil {
				logs = append(logs, plog)
			}
		}
	}
	h.logMu.Unlock()
	var failed, finished atomic.Int32
	done := make(chan struct{})
	slots := make(chan struct{}, max(shutdownFlushParallelism, 1))
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		defer wg.Wait()
		for _, plog := range logs {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				if err := plog.Flush(ctx); err != nil {
					failed.Add(1)
					h.logger.Warn("flush on shutdown failed", "error", err)
				}
				finished.Add(1)
			}()
		}
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	unfinished := len(logs) - int(finished.Load())
	n := int(failed.Load()) + unfinished
	if n > 0 {
		h.logger.Error("buffered records were not flushed on shutdown", "failed", n, "total", len(logs))
	}
	return n
}
