// Copyright © 2024 Meroxa, Inc.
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

package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

const (
	streamARN       = "arn:aws:dynamodb:us-east-1:000000000000:table/t/stream/2020-01-01T00:00:00.000"
	tableWithStream = `{"Table":{"TableName":"t","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],` +
		`"LatestStreamArn":"` + streamARN + `","StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}}}`
	tableNoStream = `{"Table":{"TableName":"t","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}}`
)

// fakeDynamoDB speaks just enough of the DynamoDB JSON protocol to open the
// source. noStream makes DescribeTable report a table whose stream never
// becomes enabled. hangScan makes Scan block until the request is cancelled.
type fakeDynamoDB struct {
	srv        *httptest.Server
	noStream   bool
	hangScan   bool
	inScan     chan struct{}
	scanSignal atomic.Bool
	release    chan struct{}
}

func newFakeDynamoDB(t *testing.T, noStream, hangScan bool) *fakeDynamoDB {
	t.Helper()
	f := &fakeDynamoDB{noStream: noStream, hangScan: hangScan, inScan: make(chan struct{}), release: make(chan struct{})}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		target := r.Header.Get("X-Amz-Target")
		switch {
		case strings.HasSuffix(target, ".DescribeTable"):
			if f.noStream {
				_, _ = w.Write([]byte(tableNoStream))
				return
			}
			_, _ = w.Write([]byte(tableWithStream))
		case strings.HasSuffix(target, ".UpdateTable"):
			_, _ = w.Write([]byte(`{}`))
		case strings.HasSuffix(target, ".DescribeStream"):
			_, _ = w.Write([]byte(`{"StreamDescription":{"Shards":[]}}`))
		case strings.HasSuffix(target, ".Scan"):
			if f.scanSignal.CompareAndSwap(false, true) {
				close(f.inScan)
			}
			select {
			case <-r.Context().Done():
			case <-f.release:
			}
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(f.srv.Close)
	t.Cleanup(func() { close(f.release) }) // runs first: frees a handler still blocked
	return f
}

func (f *fakeDynamoDB) config(extra map[string]string) map[string]string {
	cfg := map[string]string{
		"table":                  "t",
		"aws.region":             "us-east-1",
		"aws.url":                f.srv.URL,
		"aws.accessKeyId":        "x",
		"aws.secretAccessKey":    "x",
		"discoveryPollingPeriod": "50ms",
		"recordsPollingPeriod":   "50ms",
		// no schema service in a unit test
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	return cfg
}

// configure parses cfg into the source's config the way the SDK does at
// Configure, with the defaults of the connector spec.
func configure(ctx context.Context, src interface{ Config() sdk.SourceConfig }, cfg map[string]string) error {
	if err := sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}
	return nil
}

// blockedIn waits until some goroutine's stack mentions fn, so a test cannot
// pass vacuously because the code under test never reached the blocking site.
func blockedIn(t *testing.T, fn string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		if strings.Contains(string(buf), fn) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no goroutine is blocked in %s", fn)
}

// teardownWithin runs Teardown and fails if it does not return in 2 s.
func teardownWithin(t *testing.T, src sdk.Source) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- src.Teardown(context.Background()) }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("Teardown did not return within 2s")
		return nil
	}
}

// TestSourceBatchDefaults: the source stays in passthrough by default. SDK
// v0.18 defaults sdk.batch.size to 100; NewSource pins it to 0 on purpose.
func TestSourceBatchDefaults(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	f := newFakeDynamoDB(t, false, false)

	s := newSource()
	// The pin in NewSource is what the spec generator turns into the
	// connector.yaml default; the effective default comes from that spec.
	is.True(s.config.BatchSize != nil)
	is.Equal(*s.config.BatchSize, 0)
	_ = sdk.SourceWithMiddleware(s)
	is.NoErr(configure(ctx, s, f.config(nil)))
	is.True(s.config.BatchSize != nil)
	is.Equal(*s.config.BatchSize, 0)
	is.True(s.config.BatchDelay != nil)
	is.Equal(*s.config.BatchDelay, time.Duration(0))
}

// TestSourceTeardown_OpenBlockedWaitingForStream: Open waits for a stream that
// never becomes enabled. Teardown cancels the Open ctx and must get Open out of
// the wait, then Open after Teardown must fail.
func TestSourceTeardown_OpenBlockedWaitingForStream(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	f := newFakeDynamoDB(t, true, false)

	src := NewSource()
	is.NoErr(configure(ctx, src, f.config(nil)))

	openErr := make(chan error, 1)
	go func() { openErr <- src.Open(ctx, nil) }()
	blockedIn(t, "waitForStreamToBeEnabled")

	err := teardownWithin(t, src)
	is.NoErr(err)

	select {
	case err := <-openErr:
		is.True(err != nil) // Open was cancelled, not completed
	case <-time.After(5 * time.Second):
		t.Fatal("Open did not return after Teardown")
	}
	is.True(src.Open(ctx, nil) != nil) // Open after Teardown errors
}

// TestSourceTeardown_ReadBlockedInScan: a snapshot Read is blocked in the
// DynamoDB Scan call. Run in passthrough (the default) and with batching on.
func TestSourceTeardown_ReadBlockedInScan(t *testing.T) {
	for name, extra := range map[string]map[string]string{
		"passthrough (default)": nil,
		"batching on":           {"sdk.batch.size": "10", "sdk.batch.delay": "100ms"},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			f := newFakeDynamoDB(t, false, true)

			src := NewSource()
			is.NoErr(configure(ctx, src, f.config(extra)))
			is.NoErr(src.Open(ctx, nil))

			// In passthrough the SDK's plugin adapter hands ReadN a context it
			// cancels at Teardown, before calling Teardown; do the same here.
			// With batching on, the middleware cancels the context itself.
			readCtx, cancelRead := context.WithCancel(ctx)
			defer cancelRead()
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				// The adapter calls Read in passthrough and ReadN with batching.
				if extra == nil {
					_, _ = src.Read(readCtx)
				} else {
					_, _ = src.ReadN(readCtx, 1)
				}
			}()
			select {
			case <-f.inScan:
			case <-time.After(5 * time.Second):
				t.Fatal("Read never reached Scan")
			}
			blockedIn(t, "(*SnapshotIterator).refreshPage")

			if extra == nil {
				cancelRead()
			}
			is.NoErr(teardownWithin(t, src))
			select {
			case <-readDone:
			case <-time.After(5 * time.Second):
				t.Fatal("Read did not return after Teardown")
			}
			is.True(src.Open(ctx, nil) != nil) // Open after Teardown errors
		})
	}
}

// TestSourceTeardown_WithoutOpen: Teardown on a source that never opened (or
// whose Open failed) must not panic and must not return an error.
func TestSourceTeardown_WithoutOpen(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	f := newFakeDynamoDB(t, false, false)

	src := NewSource()
	is.NoErr(configure(ctx, src, f.config(nil)))
	is.NoErr(teardownWithin(t, src))
	is.True(src.Open(ctx, nil) != nil)

	// A Source whose Open failed has no iterator either.
	is.NoErr((&Source{}).Teardown(ctx))
}

type stopRecorder struct{ stopped atomic.Bool }

func (r *stopRecorder) HasNext(context.Context) bool { return false }
func (r *stopRecorder) Next(context.Context) (opencdc.Record, error) {
	return opencdc.Record{}, errors.New("unused")
}
func (r *stopRecorder) Stop() { r.stopped.Store(true) }

// TestSourceTeardown_StopsIterator: Teardown stops the iterator itself instead
// of relying on the Open ctx being cancelled.
func TestSourceTeardown_StopsIterator(t *testing.T) {
	is := is.New(t)
	r := &stopRecorder{}
	is.NoErr((&Source{iterator: r}).Teardown(context.Background()))
	is.True(r.stopped.Load())
}
