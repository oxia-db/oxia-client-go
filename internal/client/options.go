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
	"crypto/tls"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/oxia-db/oxia-client-go/auth"
	"github.com/oxia-db/oxia-client-go/internal/model"
	"github.com/oxia-db/oxia-client-go/proto"
)

// Options are the options of a client, which the root package sets and checks.
type Options struct {
	ServiceAddress         string
	Namespace              string
	BatchLinger            time.Duration
	MaxRequestsPerBatch    int
	MaxBatchSize           int
	RequestTimeout         time.Duration
	MeterProvider          metric.MeterProvider
	SessionTimeout         time.Duration
	Identity               string
	TLS                    *tls.Config
	Authentication         auth.Authentication
	SessionKeepAliveTicker time.Duration
	DizzyShardManager      bool
	Resolver               ServiceResolver
}

// PutOptions are the options of Put, which the root package sets and checks.
type PutOptions struct {
	PartitionKey       *string
	ExpectedVersionId  *int64
	Ephemeral          bool
	SequenceKeysDeltas []uint64
	SecondaryIndexes   []*proto.SecondaryIndex
	CallContext        *model.CallContext
}

type DeleteOptions struct {
	PartitionKey      *string
	ExpectedVersionId *int64
	CallContext       *model.CallContext
}

type DeleteRangeOptions struct {
	PartitionKey *string
	CallContext  *model.CallContext
}

type GetOptions struct {
	PartitionKey       *string
	SecondaryIndexName *string
	ComparisonType     proto.KeyComparisonType
	IncludeValue       bool
}

type ListOptions struct {
	PartitionKey       *string
	SecondaryIndexName *string
	ShowInternalKeys   bool
	EndInclusive       bool
}

type RangeScanOptions struct {
	PartitionKey       *string
	SecondaryIndexName *string
	ShowInternalKeys   bool
	EndInclusive       bool
	IncludeValue       bool
}

type GetSequenceUpdatesOptions struct {
	PartitionKey *string
}
