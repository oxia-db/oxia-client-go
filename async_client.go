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

package oxia

import (
	"context"
	"unicode/utf8"

	"github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/internal/client"
	"github.com/oxia-db/oxia-client-go/proto"
)

type asyncClient struct {
	client *client.Client
}

func (c *asyncClient) Close() error {
	return c.client.Close()
}

// validateKey checks that a key, or a key range bound, that a write sends is
// valid UTF-8, as proto3 requires for strings. The server doesn't check it, and
// its key encoders store a key that isn't on another key: e.g. with the natural
// key sorting, "\xff\xffoxia/term" is stored on the internal key "__oxia/term".
func validateKey(key string) error {
	if !utf8.ValidString(key) {
		return errors.Wrapf(ErrInvalidOptions, "key %q is not valid UTF-8", key)
	}
	return nil
}

// completed returns the channel of an operation that has its result already.
func completed[T any](result T) <-chan T {
	ch := make(chan T, 1)
	ch <- result
	close(ch)
	return ch
}

func (c *asyncClient) Put(key string, value []byte, options ...PutOption) <-chan PutResult {
	if err := validateKey(key); err != nil {
		return completed(PutResult{Err: err})
	}
	opts, err := newPutOptions(options)
	if err != nil {
		return completed(PutResult{Err: err})
	}
	return client.Put(c.client, key, value, opts, toPutResult)
}

func (c *asyncClient) Delete(key string, options ...DeleteOption) <-chan error {
	if err := validateKey(key); err != nil {
		return completed(err)
	}
	return c.client.Delete(key, newDeleteOptions(options), toError)
}

func (c *asyncClient) DeleteRange(minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) <-chan error {
	for _, bound := range []string{minKeyInclusive, maxKeyExclusive} {
		if err := validateKey(bound); err != nil {
			return completed(err)
		}
	}
	return c.client.DeleteRange(minKeyInclusive, maxKeyExclusive, newDeleteRangeOptions(options), toError)
}

func (c *asyncClient) Get(key string, options ...GetOption) <-chan GetResult {
	return client.Get(c.client, key, newGetOptions(options), toGetResult)
}

func (c *asyncClient) List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) <-chan ListResult {
	return client.List(ctx, c.client, minKeyInclusive, maxKeyExclusive, newListOptions(options), toListResult)
}

func (c *asyncClient) RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult {
	return client.RangeScan(ctx, c.client, minKeyInclusive, maxKeyExclusive, newRangeScanOptions(options), toGetResult)
}

func (c *asyncClient) GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error) {
	opts := newGetSequenceUpdatesOptions(options)
	if opts.PartitionKey == nil {
		return nil, errors.Wrap(ErrInvalidOptions, "partitionKey is required")
	}
	return c.client.GetSequenceUpdates(ctx, prefixKey, *opts.PartitionKey), nil
}

func (c *asyncClient) GetNotifications() (Notifications, error) {
	notifications, err := client.GetNotifications(c.client, toNotification)
	if err != nil {
		return nil, err
	}
	return notifications, nil
}

func toPutResult(key string, r *proto.PutResponse, err error) PutResult {
	if err == nil {
		err = toError(r.Status)
	}
	if err != nil {
		return PutResult{Err: err}
	}
	pr := PutResult{Key: key, Version: toVersion(r.Version)}
	if r.Key != nil {
		pr.Key = r.GetKey()
	}
	return pr
}

func toGetResult(key string, r *proto.GetResponse, err error) GetResult {
	if err == nil {
		err = toError(r.Status)
	}
	if err != nil {
		return GetResult{Err: publicError(err)}
	}
	gr := GetResult{Key: key, Value: r.Value, Version: toVersion(r.Version)}
	if r.Key != nil {
		gr.Key = r.GetKey()
	}
	return gr
}

func toListResult(keys []string, err error) ListResult {
	return ListResult{Keys: keys, Err: publicError(err)}
}

func toVersion(version *proto.Version) Version {
	v := Version{
		VersionId:          version.VersionId,
		ModificationsCount: version.ModificationsCount,
		CreatedTimestamp:   version.CreatedTimestamp,
		ModifiedTimestamp:  version.ModifiedTimestamp,
		Ephemeral:          version.SessionId != nil,
	}
	if version.ClientIdentity != nil {
		v.ClientIdentity = *version.ClientIdentity
	}
	if version.SessionId != nil {
		v.SessionId = *version.SessionId
	}

	return v
}

func toNotification(key string, n *proto.Notification) *Notification {
	if n == nil {
		return &Notification{Type: NotificationsMissed, VersionId: -1}
	}
	versionId := int64(-1)
	if n.VersionId != nil {
		versionId = *n.VersionId
	}
	return &Notification{
		Type:        toNotificationType(n.Type),
		Key:         key,
		VersionId:   versionId,
		KeyRangeEnd: n.GetKeyRangeLast(),
	}
}

func toNotificationType(t proto.NotificationType) NotificationType {
	switch t {
	case proto.NotificationType_KEY_CREATED:
		return KeyCreated
	case proto.NotificationType_KEY_MODIFIED:
		return KeyModified
	case proto.NotificationType_KEY_DELETED:
		return KeyDeleted
	case proto.NotificationType_KEY_RANGE_DELETED:
		return KeyRangeRangeDeleted
	default:
		panic("Invalid notification type")
	}
}

func toError(status proto.Status) error {
	switch status {
	case proto.Status_OK:
		return nil
	case proto.Status_UNEXPECTED_VERSION_ID:
		return ErrUnexpectedVersionId
	case proto.Status_KEY_NOT_FOUND:
		return ErrKeyNotFound
	case proto.Status_INVALID_ARGUMENT:
		return ErrInvalidOptions
	default:
		return ErrUnknownStatus
	}
}

// publicError returns the error of the API for an error of the client.
func publicError(err error) error {
	if errors.Is(err, client.ErrEndInclusiveUnsupported) {
		return ErrEndInclusiveUnsupported
	}
	return err
}
