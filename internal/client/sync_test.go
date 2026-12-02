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

package client

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAwait(t *testing.T) {
	ch := make(chan int, 1)
	ch <- 1
	result, ok := Await(t.Context(), ch)
	assert.True(t, ok)
	assert.Equal(t, 1, result)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, ok = Await(ctx, ch)
	assert.False(t, ok)
}

func TestCollect(t *testing.T) {
	results := func() <-chan int {
		ch := make(chan int, 2)
		ch <- 1
		ch <- 2
		close(ch)
		return ch
	}
	var collected []int
	collect := func(i int) error {
		collected = append(collected, i)
		return nil
	}
	assert.NoError(t, Collect(t.Context(), results(), collect))
	assert.Equal(t, []int{1, 2}, collected)

	failure := errors.New("failure")
	assert.Equal(t, failure, Collect(t.Context(), results(), func(int) error { return failure }))

	// Some results can have been dropped
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, Collect(ctx, results(), collect), context.Canceled)
}
