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

package storage

import (
	"context"
	"net/http/httptrace"
	"sync"
	"time"
)

// s3RequestTimer excludes request and response body transfer from health latency.
// Clients without HTTP tracing and requests without a response use elapsed time.
func s3RequestTimer(ctx context.Context) (context.Context, func() time.Duration) {
	started := time.Now()
	var mu sync.Mutex
	var sent time.Time
	var latency time.Duration
	var measured bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			mu.Lock()
			defer mu.Unlock()
			sent = time.Time{}
			measured = false
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			mu.Lock()
			defer mu.Unlock()
			sent = time.Now()
			measured = false
		},
		GotFirstResponseByte: func() {
			mu.Lock()
			defer mu.Unlock()
			if !sent.IsZero() {
				latency = time.Since(sent)
				measured = true
			}
		},
	}
	return httptrace.WithClientTrace(ctx, trace), func() time.Duration {
		mu.Lock()
		defer mu.Unlock()
		if measured {
			return latency
		}
		return time.Since(started)
	}
}
