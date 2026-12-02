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

package proto

import (
	"errors"
	"strings"
)

const (
	ShardStatusUnknown     = ShardStatus_ShardStatusUnknown
	ShardStatusSteadyState = ShardStatus_SteadyState
	ShardStatusElection    = ShardStatus_Election
	ShardStatusDeleting    = ShardStatus_Deleting
)

// KeySortingType is how a namespace sorts its keys. See [Namespace.GetKeySortingType].
type KeySortingType int32

const (
	KeySortingType_UNKNOWN      KeySortingType = 0 //nolint:revive // The name that protoc generated.
	KeySortingType_NATURAL      KeySortingType = 1 //nolint:revive // The name that protoc generated.
	KeySortingType_HIERARCHICAL KeySortingType = 2 //nolint:revive // The name that protoc generated.
)

// String returns the name of the type.
func (t KeySortingType) String() string {
	switch t {
	case KeySortingType_NATURAL:
		return "NATURAL"
	case KeySortingType_HIERARCHICAL:
		return "HIERARCHICAL"
	default:
		return "UNKNOWN"
	}
}

func (ds *DataServerIdentity) GetNameOrDefault() string {
	if ds == nil {
		return ""
	}
	if ds.Name != nil {
		return ds.GetName()
	}
	return ds.GetInternal()
}

func (ds *DataServer) GetNameOrDefault() string {
	if ds == nil {
		return ""
	}
	return ds.GetIdentity().GetNameOrDefault()
}

func (ns *Namespace) NotificationsEnabledOrDefault() bool {
	if ns == nil || ns.NotificationsEnabled == nil {
		return true
	}
	return ns.GetNotificationsEnabled()
}

func (ns *Namespace) GetKeySortingType() (KeySortingType, error) {
	if ns == nil {
		return KeySortingType_UNKNOWN, nil
	}
	return ParseKeySortingType(ns.GetKeySorting())
}

func (ns *Namespace) SetKeySortingType(value KeySortingType) {
	if ns == nil {
		return
	}
	ns.KeySorting = formatKeySortingType(value)
}

func ParseKeySortingType(value string) (KeySortingType, error) {
	switch strings.ToLower(value) {
	case "", "unknown":
		return KeySortingType_UNKNOWN, nil
	case "natural":
		return KeySortingType_NATURAL, nil
	case "hierarchical":
		return KeySortingType_HIERARCHICAL, nil
	default:
		return KeySortingType_UNKNOWN, errors.New(`must be one of "natural" or "hierarchical"`)
	}
}

func formatKeySortingType(value KeySortingType) string {
	switch value {
	case KeySortingType_NATURAL:
		return "natural"
	case KeySortingType_HIERARCHICAL:
		return "hierarchical"
	default:
		return ""
	}
}

func ParseShardStatus(value ShardStatus) ShardStatus {
	switch value {
	case ShardStatusSteadyState:
		return ShardStatusSteadyState
	case ShardStatusElection:
		return ShardStatusElection
	case ShardStatusDeleting:
		return ShardStatusDeleting
	default:
		return ShardStatusUnknown
	}
}

func (sm *ShardMetadata) GetStatusOrDefault() ShardStatus {
	if sm == nil {
		return ShardStatusUnknown
	}
	return ParseShardStatus(sm.GetStatus())
}
