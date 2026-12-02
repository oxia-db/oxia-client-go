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
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/oxia-db/oxia-client-go/proto"
)

func TestKeyOrder(t *testing.T) {
	for _, test := range []struct {
		a, b string
		// The expected comparison of a and b for the natural and hierarchical key
		// sortings, and when the key sorting is not known
		natural, hierarchical, unknown int
	}{
		{"a", "a", 0, 0, 0},
		{"a0", "a/y/z", +1, -1, -1},
		{"a/x", "ab/y", -1, +1, -1},
		{"b/x", "a/y/z", +1, -1, +1},
		{"a/z", "a/y/z", +1, -1, -1},
		// The internal keys sort after the other keys
		{"__oxia/x", "z/z", +1, +1, -1},
	} {
		for keySorting, expected := range map[proto.KeySorting]int{
			proto.KeySorting_KEY_SORTING_NATURAL:      test.natural,
			proto.KeySorting_KEY_SORTING_HIERARCHICAL: test.hierarchical,
			proto.KeySorting_KEY_SORTING_UNKNOWN:      test.unknown,
		} {
			order := New(keySorting)
			assert.Equal(t, expected, order.Compare(test.a, test.b), "%s: %q vs %q", keySorting, test.a, test.b)
			assert.Equal(t, -expected, order.Compare(test.b, test.a), "%s: %q vs %q", keySorting, test.b, test.a)
		}
	}
}
