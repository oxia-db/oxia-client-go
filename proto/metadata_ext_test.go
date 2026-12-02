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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDataServerGetNameOrDefault(t *testing.T) {
	assert.Empty(t, (*DataServerIdentity)(nil).GetNameOrDefault())
	assert.Empty(t, (*DataServer)(nil).GetNameOrDefault())
	name := "server"
	assert.Equal(t, name, (&DataServer{Identity: &DataServerIdentity{Name: &name}}).GetNameOrDefault())
	assert.Equal(t, "internal", (&DataServer{Identity: &DataServerIdentity{Internal: "internal"}}).GetNameOrDefault())
}

func TestNamespaceNotificationsEnabledOrDefault(t *testing.T) {
	assert.True(t, (*Namespace)(nil).NotificationsEnabledOrDefault())
	disabled := false
	assert.False(t, (&Namespace{NotificationsEnabled: &disabled}).NotificationsEnabledOrDefault())
}

func TestNamespaceKeySortingType(t *testing.T) {
	(*Namespace)(nil).SetKeySortingType(KeySortingType_NATURAL)
	sorting, err := (*Namespace)(nil).GetKeySortingType()
	assert.NoError(t, err)
	assert.Equal(t, KeySortingType_UNKNOWN, sorting)

	for _, expected := range []KeySortingType{
		KeySortingType_UNKNOWN, KeySortingType_NATURAL, KeySortingType_HIERARCHICAL,
	} {
		ns := &Namespace{}
		ns.SetKeySortingType(expected)
		sorting, err := ns.GetKeySortingType()
		assert.NoError(t, err)
		assert.Equal(t, expected, sorting)
	}

	assert.Equal(t, "UNKNOWN", KeySortingType_UNKNOWN.String())
	assert.Equal(t, "NATURAL", KeySortingType_NATURAL.String())
	assert.Equal(t, "HIERARCHICAL", KeySortingType_HIERARCHICAL.String())

	_, err = ParseKeySortingType("other")
	assert.Error(t, err)
}

func TestShardMetadataGetStatusOrDefault(t *testing.T) {
	assert.Equal(t, ShardStatusUnknown, (*ShardMetadata)(nil).GetStatusOrDefault())
	for _, status := range []ShardStatus{
		ShardStatusUnknown, ShardStatusSteadyState, ShardStatusElection, ShardStatusDeleting,
	} {
		assert.Equal(t, status, (&ShardMetadata{Status: status}).GetStatusOrDefault())
	}
	for _, status := range []ShardStatus{-1, 4} {
		assert.Equal(t, ShardStatusUnknown, ParseShardStatus(status))
		assert.Equal(t, ShardStatusUnknown, (&ShardMetadata{Status: status}).GetStatusOrDefault())
	}
}
