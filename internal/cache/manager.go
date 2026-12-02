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

import (
	"context"
	"io"
	"log/slog"
	"sync"

	"go.uber.org/multierr"

	"github.com/oxia-db/oxia-client-go/internal/common/failpoint"
	"github.com/oxia-db/oxia-client-go/internal/common/process"
)

// Notifications is a subscription to the notifications.
type Notifications[N any] interface {
	io.Closer
	Ch() <-chan N
}

// Event is what a notification tells the caches.
type Event struct {
	Type      any
	Key       string
	VersionId int64
	// All the records can have changed, rather than the one of Key
	All bool
}

type evictor interface {
	io.Closer
	handleEvent(e Event)
}

// Manager evicts from its caches the records that the notifications tell about.
type Manager struct {
	sync.Mutex

	failpoints    *failpoint.Failpoints
	notifications io.Closer
	caches        []evictor

	ctx    context.Context
	cancel context.CancelFunc
}

func NewManager[N any](notifications Notifications[N], toEvent func(N) Event, failpoints *failpoint.Failpoints) *Manager {
	m := &Manager{failpoints: failpoints, notifications: notifications}
	m.ctx, m.cancel = context.WithCancel(context.Background())

	go process.DoWithLabels(
		m.ctx,
		map[string]string{
			"oxia": "cache-manager",
		},
		func() { run(m, notifications.Ch(), toEvent) },
	)

	return m
}

func run[N any](m *Manager, ch <-chan N, toEvent func(N) Event) {
	for {
		select {
		case n, ok := <-ch:
			if !ok {
				return
			}
			m.handleEvent(toEvent(n))

		case <-m.ctx.Done():
			// Cache manager closed
			return
		}
	}
}

func (m *Manager) handleEvent(e Event) {
	m.Lock()
	defer m.Unlock()

	if slog.Default().Enabled(m.ctx, slog.LevelDebug) {
		slog.Debug(
			"Received notification",
			slog.String("key", e.Key),
			slog.Any("type", e.Type),
			slog.Int64("version-id", e.VersionId),
		)
	}

	for _, c := range m.caches {
		c.handleEvent(e)
	}
}

func (m *Manager) Close() error {
	m.cancel()

	m.Lock()
	defer m.Unlock()

	err := m.notifications.Close()

	for _, c := range m.caches {
		err = multierr.Append(err, c.Close())
	}

	return err
}
