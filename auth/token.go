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
	"context"
)

type tokenAuthentication struct {
	requireTransportSecurity bool
	tokenGetFunc             func() string
}

func (tokenAuth *tokenAuthentication) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	token := tokenAuth.tokenGetFunc()
	return map[string]string{
		"authorization": "Bearer" + " " + token,
	}, nil
}

func (tokenAuth *tokenAuthentication) RequireTransportSecurity() bool {
	return tokenAuth.requireTransportSecurity
}

// NewTokenAuthenticationWithFunc creates an [Authentication] that sends the token
// that tokenGetFunc returns, as a bearer token in the "authorization" metadata.
//
// tokenGetFunc is called for each request, or once for a stream of requests, so
// that the token can be renewed. It can be called concurrently, and must return
// promptly: cache the token if it takes time to get.
//
// With requireTransportSecurity, the client refuses to send the token over a
// connection without TLS. Only disable it for tests or in a trusted network.
func NewTokenAuthenticationWithFunc(tokenGetFunc func() string, requireTransportSecurity bool) Authentication {
	return &tokenAuthentication{tokenGetFunc: tokenGetFunc, requireTransportSecurity: requireTransportSecurity}
}

// NewTokenAuthenticationWithToken creates an [Authentication] that sends a fixed
// token, as [NewTokenAuthenticationWithFunc] does. Use that function for a token
// that expires.
func NewTokenAuthenticationWithToken(token string, requireTransportSecurity bool) Authentication {
	return NewTokenAuthenticationWithFunc(func() string {
		return token
	}, requireTransportSecurity)
}
