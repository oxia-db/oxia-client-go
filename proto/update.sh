#!/usr/bin/env bash
# Copyright 2023-2026 The Oxia Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Copies the proto definitions of oxia, from the directory $1, and generates the
# Go code. The files and the proto packages are renamed, because registering the
# same names as the server panics in a program that links both. The gRPC services
# keep their names, which are part of the wire protocol.

set -euo pipefail
src=$1
cd "$(dirname "$0")"
for f in client metadata admin replication; do
  sed -E \
    -e 's#^package io\.oxia\.proto\.v1;#package oxia_client_go.v1;#' \
    -e 's#^package replication;#package oxia_client_go.replication;#' \
    -e 's#^import "(client|metadata|replication)\.proto"#import "oxia_client_go/\1.proto"#' \
    -e 's#^option go_package = .*#option go_package = "github.com/oxia-db/oxia-client-go/proto";#' \
    -e 's#\bio\.oxia\.proto\.v1\.([A-Z])#oxia_client_go.v1.\1#g' \
    -e 's#([ <(])replication\.([A-Z])#\1oxia_client_go.replication.\2#g' \
    "$src/$f.proto" > "oxia_client_go/$f.proto"
done
module=module=github.com/oxia-db/oxia-client-go
protoc -I . --go_out=.. --go_opt=$module --go-grpc_out=.. --go-grpc_opt=$module \
  --go-vtproto_out=.. --go-vtproto_opt=$module,features=marshal+unmarshal+unmarshal_unsafe+size+pool+equal+clone \
  oxia_client_go/*.proto
sed -i.bak -e 's#oxia_client_go\.v1\.Oxia#io.oxia.proto.v1.Oxia#g' -e 's#oxia_client_go\.replication\.Oxia#replication.Oxia#g' ./*_grpc.pb.go
rm -f ./*.bak
if command -v protoc-go-inject-tag >/dev/null; then protoc-go-inject-tag -input=metadata.pb.go -remove_tag_comment; else echo "protoc-go-inject-tag not found" >&2; exit 1; fi
