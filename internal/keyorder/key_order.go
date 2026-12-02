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

package keyorder

import (
	"bytes"

	"github.com/oxia-db/oxia-client-go/internal/common/compare"
	"github.com/oxia-db/oxia-client-go/proto"
)

// Order is the order of the keys in the shards of a namespace. Each shard
// returns the results of a read in this order, and the client picks or merges
// the results of the shards in the same order.
type Order struct {
	// The encoder of the keys in the shards, or nil for the order of the old
	// storage format, compare.CompareWithSlash
	encoder compare.Encoder
}

// New returns the order for the key sorting that the servers report.
func New(keySorting proto.KeySorting) Order {
	switch keySorting {
	case proto.KeySorting_KEY_SORTING_NATURAL:
		return Order{encoder: compare.EncoderNatural}
	case proto.KeySorting_KEY_SORTING_HIERARCHICAL:
		return Order{encoder: compare.EncoderHierarchical}
	default:
		// Older servers don't report the key sorting: keep the order that the
		// client has always used
		return Order{}
	}
}

// SortKey returns the form of a key that CompareSortKeys orders.
func (o Order) SortKey(key string) []byte {
	if o.encoder == nil {
		return []byte(key)
	}
	return o.encoder.Encode(key)
}

// CompareSortKeys compares two keys returned by SortKey.
func (o Order) CompareSortKeys(a, b []byte) int {
	if o.encoder == nil {
		return compare.CompareWithSlash(a, b)
	}
	return bytes.Compare(a, b)
}

// Compare compares two keys.
func (o Order) Compare(a, b string) int {
	return o.CompareSortKeys(o.SortKey(a), o.SortKey(b))
}
