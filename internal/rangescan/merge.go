// Copyright 2023-2026 The Oxia Authors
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

package rangescan

import (
	"container/heap"
	"context"

	"github.com/oxia-db/oxia-client-go/internal/common/channel"
	"github.com/oxia-db/oxia-client-go/internal/keyorder"
)

// Result is a result of the range scan of one shard. When the scan uses an
// index, the shard returns the records in the order of their secondary keys,
// and the servers send the secondary key with each record. Older servers
// don't, and leave it nil.
type Result[T any] struct {
	Value             T
	Key               string
	SecondaryIndexKey *string
	Err               error
}

type resultAndChannel[T any] struct {
	result Result[T]
	// The key of the result, and its secondary key if it has one, in the form
	// that the order of the heap compares
	sortKey          []byte
	sortSecondaryKey []byte
	hasSecondaryKey  bool
	ch               chan Result[T]
}

func newResultAndChannel[T any](order keyorder.Order, r Result[T], ch chan Result[T]) *resultAndChannel[T] {
	rc := &resultAndChannel[T]{result: r, sortKey: order.SortKey(r.Key), ch: ch}
	if r.SecondaryIndexKey != nil {
		rc.sortSecondaryKey = order.SortKey(*r.SecondaryIndexKey)
		rc.hasSecondaryKey = true
	}
	return rc
}

// Merge sends the values of the results of all the channels to outCh, in order,
// and closes it. It stops after the first result that has an error, or once ctx
// is done, with the result that failed makes of its error.
//
// We do range scan on all the shards, and we need to always pick the lowest key
// across all the shards. With an index, the shards return the records in the
// order of their secondary keys, so we pick the lowest secondary key first.
func Merge[T any](ctx context.Context, order keyorder.Order, channels []chan Result[T], outCh chan T,
	failed func(error) T) {
	h := &resultHeap[T]{order: order}
	heap.Init(h)

	// First make sure we have 1 key from each channel
	for _, ch := range channels {
		if r, ok := <-ch; ok {
			heap.Push(h, newResultAndChannel(order, r, ch))
		}
	}

	// Now that we have something from each channel, iterate by picking the
	// result with the lowest key and then reading again from that same
	// channel
	for h.Len() > 0 {
		r := h.results[0]

		if !Send(ctx, outCh, r.result.Value) {
			SendLast(outCh, failed(ctx.Err()))
			close(outCh)
			return
		}

		if r.result.Err != nil {
			close(outCh)
			return
		}

		// read again from same channel
		if next, ok := <-r.ch; ok {
			h.results[0] = newResultAndChannel(order, next, r.ch)
			heap.Fix(h, 0)
		} else {
			heap.Pop(h)
		}
	}

	close(outCh)
}

type resultHeap[T any] struct {
	results []*resultAndChannel[T]
	order   keyorder.Order
}

func (h *resultHeap[T]) Len() int {
	return len(h.results)
}

// Less orders the results by their secondary keys, then by their keys. The
// results without a secondary key are ordered by their keys only.
func (h *resultHeap[T]) Less(i, j int) bool {
	a, b := h.results[i], h.results[j]
	if a.hasSecondaryKey && b.hasSecondaryKey {
		if c := h.order.CompareSortKeys(a.sortSecondaryKey, b.sortSecondaryKey); c != 0 {
			return c < 0
		}
	}
	return h.order.CompareSortKeys(a.sortKey, b.sortKey) < 0
}

func (h *resultHeap[T]) Swap(i, j int) {
	h.results[i], h.results[j] = h.results[j], h.results[i]
}

func (h *resultHeap[T]) Push(x any) {
	h.results = append(h.results, x.(*resultAndChannel[T]))
}

func (h *resultHeap[T]) Pop() any {
	old := h.results
	n := len(old)
	x := old[n-1]
	h.results = old[0 : n-1]
	return x
}

// Send sends the value, unless ctx is done first.
func Send[T any](ctx context.Context, ch chan<- T, value T) bool {
	select {
	case ch <- value:
		return true
	case <-ctx.Done():
		return false
	}
}

// SendLast sends the last value to a buffered channel without waiting for a
// reader: if the channel is full, it drops the oldest values.
func SendLast[T any](ch chan T, value T) {
	for !channel.PushNoBlock(ch, value) {
		channel.PopNoBlock(ch)
	}
}
