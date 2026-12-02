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

// Package tests contains the integration tests of the client, which run against
// an Oxia server in a container.
package tests

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/oxia-db/testcontainers/testcontainers-go/pkg/oxia"
	"github.com/testcontainers/testcontainers-go"

	"github.com/oxia-db/oxia-client-go/proto"
)

const defaultImage = "oxia/oxia:0.18.0"

type standaloneConfig struct {
	NumShards              uint32
	KeySorting             proto.KeySortingType
	NotificationsEnabled   bool
	NotificationsRetention time.Duration
}

func newConfig() standaloneConfig {
	return standaloneConfig{NumShards: 1, NotificationsEnabled: true, NotificationsRetention: time.Hour}
}

type standalone struct {
	container *oxia.StandaloneContainer
}

func (s *standalone) ServiceAddr() string {
	return s.container.PublicAddress()
}

func (s *standalone) Close() error {
	return testcontainers.TerminateContainer(s.container)
}

func newStandalone(t *testing.T, config standaloneConfig) (*standalone, error) {
	t.Helper()

	image := os.Getenv("OXIA_IMAGE")
	if image == "" {
		image = defaultImage
	}

	cmd := []string{
		"bin/oxia", "standalone",
		"--shards", fmt.Sprint(config.NumShards),
		fmt.Sprintf("--notifications-enabled=%t", config.NotificationsEnabled),
		"--notifications-retention-time", config.NotificationsRetention.String(),
	}
	switch config.KeySorting {
	case proto.KeySortingType_NATURAL:
		cmd = append(cmd, "--key-sorting", "natural")
	case proto.KeySortingType_HIERARCHICAL:
		cmd = append(cmd, "--key-sorting", "hierarchical")
	default:
	}

	container, err := oxia.Run(context.Background(), oxia.WithImage(image), testcontainers.WithCmd(cmd...))
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	return &standalone{container: container}, nil
}

type shardRange struct {
	min, max uint32
}

func shardRanges(numShards uint32) []shardRange {
	ranges := make([]shardRange, numShards)
	bucketSize := math.MaxUint32/numShards + 1
	for i := range numShards {
		ranges[i] = shardRange{min: i * bucketSize, max: i*bucketSize + bucketSize - 1}
	}
	ranges[numShards-1].max = math.MaxUint32
	return ranges
}
