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

package auth

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTokenAuthentication(t *testing.T) {
	authentication := NewTokenAuthenticationWithToken("token", true)
	assert.True(t, authentication.RequireTransportSecurity())
	metadata, err := authentication.GetRequestMetadata(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, map[string]string{"authorization": "Bearer token"}, metadata)
}
