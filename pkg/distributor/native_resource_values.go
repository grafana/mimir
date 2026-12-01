// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/dskit/concurrency"

	ingester_client "github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/limiter"
)

// NativeResourceValues are native resource values fetched by their hashes: each one's canonical encoding, by its hash's
// bytes as a string.
type NativeResourceValues struct {
	Identities, Descriptions map[string][]byte
}

const (
	// nativeResourceValuesBatch is the most values one NativeResourceValues request asks an ingester for, below the
	// ingesters' bound on a request.
	nativeResourceValuesBatch = 50_000
	// nativeResourceValuesConcurrency is how many ingesters a fetch asks at once.
	nativeResourceValuesConcurrency = 16
)

// nativeValueSources is, for a lookup by reference, the ingesters that answered with each value, by its kind and hash,
// in the order their answers completed. Only the distributor knows them: its callback gets each ingester's client.
type nativeValueSources struct {
	mtx     sync.Mutex
	closed  bool
	clients map[nativeValueKey][]ingester_client.IngesterClient
}

func newNativeValueSources() *nativeValueSources {
	return &nativeValueSources{clients: map[nativeValueKey][]ingester_client.IngesterClient{}}
}

// nativeValueKey is a value's key among the sources: its kind's byte, and its 16-byte hash.
type nativeValueKey [17]byte

// nativeValueKeyOf is the key of an identity's or a description's value with hash, if hash is 16 bytes: no other is a
// value's, as the querier's resolution skips it too.
func nativeValueKeyOf(identity bool, hash []byte) (nativeValueKey, bool) {
	var key nativeValueKey
	if len(hash) != len(key)-1 {
		return key, false
	}
	key[0] = 'd'
	if identity {
		key[0] = 'i'
	}
	copy(key[1:], hash)
	return key, true
}

// add records that client answered with the values of keys, once its answer is complete. Like the merge, the sources
// take nothing once closed, as a request the quorum cancelled may still be answering.
func (s *nativeValueSources) add(client ingester_client.IngesterClient, keys map[nativeValueKey]struct{}) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if s.closed {
		return
	}
	for key := range keys {
		s.clients[key] = append(s.clients[key], client)
	}
}

func (s *nativeValueSources) close() {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	s.closed = true
}

// fetch fetches the values by their hashes from the ingesters that answered with them: each from the first that still
// holds it, so that one an ingester no longer holds, or whose request fails, is asked of the next. A value that none of
// them holds is left out. Each response counts against tracker, if set, and adds to counted, which the caller
// releases; past the query's memory limit, the fetch fails.
func (s *nativeValueSources) fetch(ctx context.Context, logger log.Logger, identities, descriptions [][]byte, tracker *limiter.MemoryConsumptionTracker, counted *countedBytes) (NativeResourceValues, error) {
	out := NativeResourceValues{Identities: map[string][]byte{}, Descriptions: map[string][]byte{}}
	type wanted struct {
		identity bool
		hash     []byte
		key      nativeValueKey
	}
	pending := make([]wanted, 0, len(identities)+len(descriptions))
	// The values asked for: only those are taken from the answers, so that an ingester can't make the querier hold
	// more than it needs.
	wantedIdentities, wantedDescriptions := make(map[string]struct{}, len(identities)), make(map[string]struct{}, len(descriptions))
	for _, h := range identities {
		if key, ok := nativeValueKeyOf(true, h); ok {
			pending = append(pending, wanted{identity: true, hash: h, key: key})
			wantedIdentities[string(h)] = struct{}{}
		}
	}
	for _, h := range descriptions {
		if key, ok := nativeValueKeyOf(false, h); ok {
			pending = append(pending, wanted{hash: h, key: key})
			wantedDescriptions[string(h)] = struct{}{}
		}
	}
	s.mtx.Lock()
	sources := s.clients
	s.mtx.Unlock()
	queryStats := stats.FromContext(ctx)
	var outMtx sync.Mutex
	for attempt := 0; len(pending) > 0; attempt++ {
		// Each value goes to its next source, in batches per ingester.
		type job struct {
			client ingester_client.IngesterClient
			req    *ingester_client.NativeResourceValuesRequest
		}
		var jobs []job
		byClient := map[ingester_client.IngesterClient]int{}
		var next []wanted
		for _, w := range pending {
			clients := sources[w.key]
			if attempt >= len(clients) {
				continue
			}
			next = append(next, w)
			client := clients[attempt]
			i, ok := byClient[client]
			if !ok || len(jobs[i].req.Identities)+len(jobs[i].req.Descriptions) >= nativeResourceValuesBatch {
				jobs = append(jobs, job{client: client, req: &ingester_client.NativeResourceValuesRequest{}})
				i = len(jobs) - 1
				byClient[client] = i
			}
			if w.identity {
				jobs[i].req.Identities = append(jobs[i].req.Identities, w.hash)
			} else {
				jobs[i].req.Descriptions = append(jobs[i].req.Descriptions, w.hash)
			}
		}
		if len(jobs) == 0 {
			break
		}
		err := concurrency.ForEachJob(ctx, len(jobs), nativeResourceValuesConcurrency, func(ctx context.Context, i int) error {
			stream, err := jobs[i].client.NativeResourceValues(ctx, jobs[i].req)
			if err == nil {
				defer func() { _ = util.CloseAndExhaust[*ingester_client.NativeResourceValuesResponse](stream) }()
			}
			for err == nil {
				var msg *ingester_client.NativeResourceValuesResponse
				if msg, err = stream.Recv(); err != nil {
					break
				}
				size := uint64(msg.Size())
				if err := counted.add(tracker, size); err != nil {
					return err
				}
				queryStats.AddNativeLookupValueBytesFetched(size)
				queryStats.AddNativeLookupValuesFetched(uint64(len(msg.Identities) + len(msg.Descriptions)))
				outMtx.Lock()
				for _, v := range msg.Identities {
					if _, ok := wantedIdentities[string(v.Hash)]; ok {
						out.Identities[string(v.Hash)] = v.Encoded
					}
				}
				for _, v := range msg.Descriptions {
					if _, ok := wantedDescriptions[string(v.Hash)]; ok {
						out.Descriptions[string(v.Hash)] = v.Encoded
					}
				}
				outMtx.Unlock()
			}
			if errors.Is(err, io.EOF) || err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// An ingester that no longer answers, or one of an older build without the RPC, leaves its values to the
			// next source.
			level.Debug(logger).Log("msg", "fetching native resource values failed", "err", err)
			return nil
		})
		if err != nil {
			return NativeResourceValues{}, err
		}
		pending = pending[:0]
		for _, w := range next {
			values := out.Descriptions
			if w.identity {
				values = out.Identities
			}
			if _, ok := values[string(w.hash)]; !ok {
				pending = append(pending, w)
			}
		}
	}
	return out, nil
}

// countedBytes is what a lookup's answers and fetches counted against the query's memory tracker, which its release
// gives back.
type countedBytes struct {
	mtx   sync.Mutex
	bytes uint64
}

// add counts size against tracker, if set, failing past the query's limit without counting it.
func (c *countedBytes) add(tracker *limiter.MemoryConsumptionTracker, size uint64) error {
	if tracker == nil {
		return nil
	}
	if err := tracker.IncreaseMemoryConsumption(size, limiter.NativeLookupResponses); err != nil {
		return err
	}
	c.mtx.Lock()
	c.bytes += size
	c.mtx.Unlock()
	return nil
}

// release gives back what was counted, once.
func (c *countedBytes) release(tracker *limiter.MemoryConsumptionTracker) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if tracker != nil && c.bytes > 0 {
		tracker.DecreaseMemoryConsumption(c.bytes, limiter.NativeLookupResponses)
		c.bytes = 0
	}
}
