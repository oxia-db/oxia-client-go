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

// Package auth provides the credentials that the Oxia clients send to the
// servers.
//
// Pass them to oxia.WithAuthentication, or to oxia.NewAdminClient:
//
//	authentication := auth.NewTokenAuthenticationWithToken(token, true)
//	client, err := oxia.NewSyncClient("tls://my-oxia-service:6648", oxia.WithAuthentication(authentication))
package auth

import "google.golang.org/grpc/credentials"

// Authentication is the credentials of a client.
//
// [NewTokenAuthenticationWithToken] and [NewTokenAuthenticationWithFunc] create
// the ones that use a token. Any implementation of the gRPC
// [credentials.PerRPCCredentials] can be used too. Its methods can be called
// concurrently.
type Authentication interface {
	// PerRPCCredentials provides the metadata that is sent with each request,
	// and tells whether it requires a secure connection.
	credentials.PerRPCCredentials
}
