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
src=$(cd "$1" && pwd)
cd "$(dirname "$0")"
for f in client admin; do
  ./rename.sh < "$src/$f.proto" > "oxia_client_go/$f.proto"
done
{ cat "$src/metadata.proto"; ./feature.sh < "$src/replication.proto"; } | ./rename.sh > oxia_client_go/metadata.proto
module=module=github.com/oxia-db/oxia-client-go
protoc -I . --go_out=.. --go_opt=$module --go-grpc_out=.. --go-grpc_opt=$module \
  --go-vtproto_out=.. --go-vtproto_opt=$module,features=marshal+unmarshal+unmarshal_unsafe+size+pool+equal+clone \
  oxia_client_go/*.proto
sed -i.bak -e 's#oxia_client_go\.v1\.Oxia#io.oxia.proto.v1.Oxia#g' ./*_grpc.pb.go
rm -f ./*.bak
if command -v protoc-go-inject-tag >/dev/null; then protoc-go-inject-tag -input=metadata.pb.go -remove_tag_comment; else echo "protoc-go-inject-tag not found" >&2; exit 1; fi
