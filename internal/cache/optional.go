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

package cache

// Optional implements the Optional of the API.
type Optional[T any] struct {
	value   T
	present bool
}

func (o *Optional[T]) Present() bool {
	return o.present
}

func (o *Optional[T]) Empty() bool {
	return !o.present
}

func (o *Optional[T]) Get() (value T, ok bool) {
	return o.value, o.present
}

func (o *Optional[T]) MustGet() T {
	if o.Empty() {
		panic("optional empty on MustGet call")
	}
	return o.value
}

func OptionalOf[T any](t T) *Optional[T] {
	return &Optional[T]{
		present: true,
		value:   t,
	}
}

func EmptyOptional[T any]() *Optional[T] {
	return &Optional[T]{present: false}
}
