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

import "context"

// Await returns the result of an operation, or false if ctx is done first.
func Await[T any](ctx context.Context, ch <-chan T) (result T, ok bool) {
	select {
	case result = <-ch:
		return result, true
	case <-ctx.Done():
		return result, false
	}
}

// Collect passes the results of the shards to onResult, up to its first error.
func Collect[T any](ctx context.Context, ch <-chan T, onResult func(T) error) error {
	for result := range ch {
		if err := onResult(result); err != nil {
			return err
		}
	}
	// Once ctx is done, the shards drop the results they have left
	return ctx.Err()
}
