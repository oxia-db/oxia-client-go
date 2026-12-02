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

package shard

import (
	"time"
)

var _ Manager = &DizzyManager{}

type DizzyManager struct {
	Manager
	lookupAddress string
}

func (d *DizzyManager) Leader(int64) string {
	return d.lookupAddress
}

func NewDizzyManager(shardStrategy Strategy, rpcProvider AssignmentsProvider, serviceAddress string,
	namespace string, requestTimeout time.Duration, onShardsReplaced ShardsReplacedListener) (Manager, error) {
	manager, err := NewManager(shardStrategy, rpcProvider, serviceAddress, namespace, requestTimeout,
		onShardsReplaced)
	if err != nil {
		return nil, err
	}
	return &DizzyManager{manager, serviceAddress}, nil
}
