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

package schema

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

func TestJSONSchemaValidation(t *testing.T) {
	validator := &jsonRegistry{
		mode:    ModeLenient,
		baseURL: "http://schemas.example.com",
		client: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/orders.json" {
					return &http.Response{
						StatusCode: http.StatusNotFound,
						Body:       io.NopCloser(bytes.NewReader(nil)),
					}, nil
				}
				body := []byte(`{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}`)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(bytes.NewReader(body)),
					Header:     http.Header{"Content-Type": []string{"application/json"}},
				}, nil
			}),
		},
		cacheTTL: time.Minute,
		compiled: map[string]cachedSchema{},
	}

	if err := validator.Validate(context.Background(), "orders", []byte(`{"id":1}`)); err != nil {
		t.Fatalf("expected valid payload: %v", err)
	}

	if err := validator.Validate(context.Background(), "orders", []byte(`{"id":"bad"}`)); err == nil {
		t.Fatalf("expected invalid payload")
	}
}

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestValidateSeparatesInvalidRecordsFromRegistryErrors(t *testing.T) {
	status := http.StatusOK
	body := []byte(`{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}`)
	var dialErr error
	validator := &jsonRegistry{
		mode:    ModeLenient,
		baseURL: "http://schemas.example.com",
		client: &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if dialErr != nil {
					return nil, dialErr
				}
				payload := body
				if status != http.StatusOK {
					payload = nil
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(payload))}, nil
			}),
		},
		cacheTTL: time.Minute,
		compiled: map[string]cachedSchema{},
	}
	ctx := context.Background()

	for _, status = range []int{http.StatusServiceUnavailable, http.StatusNotFound} {
		err := validator.Validate(ctx, "orders", []byte(`{"id":1}`))
		if err == nil || errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("status %d: err = %v", status, err)
		}
	}

	status = http.StatusOK
	body = []byte(`{"type":12}`)
	if err := validator.Validate(ctx, "broken", []byte(`{"id":1}`)); err == nil || errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("broken schema: err = %v", err)
	}
	dialErr = errors.New("dial tcp: refused")
	if err := validator.Validate(ctx, "unreachable", []byte(`{"id":1}`)); err == nil || errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("dial failure: err = %v", err)
	}
	dialErr = nil
	body = []byte(`{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}`)

	for _, payload := range []string{`{"id":"bad"}`, `not json`} {
		if err := validator.Validate(ctx, "orders", []byte(payload)); !errors.Is(err, ErrInvalidRecord) {
			t.Fatalf("payload %s: err = %v", payload, err)
		}
	}
}

func TestClassifyValidation(t *testing.T) {
	if err := classifyValidation("orders", nil); err != nil {
		t.Fatalf("nil error classified as %v", err)
	}
	for _, err := range []error{jsonschema.InfiniteLoopError("x"), jsonschema.InvalidJSONTypeError("chan int")} {
		got := classifyValidation("orders", err)
		if got == nil || errors.Is(got, ErrInvalidRecord) || !errors.Is(got, err) {
			t.Fatalf("%T: got %v", err, got)
		}
	}
	if got := classifyValidation("orders", &jsonschema.ValidationError{Message: "bad"}); !errors.Is(got, ErrInvalidRecord) {
		t.Fatalf("validation error: got %v", got)
	}
}
