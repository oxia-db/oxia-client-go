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

# Renames the files and the proto packages of a proto definition of oxia, from
# the standard input to the standard output. The client only has the Feature of the
# replication protocol: see feature.sh.

set -euo pipefail
sed -E \
  -e 's#^package io\.oxia\.proto\.v1;#package oxia_client_go.v1;#' \
  -e '/^import "replication\.proto"/d' \
  -e 's#^import "(client|metadata)\.proto"#import "oxia_client_go/\1.proto"#' \
  -e 's#^option go_package = .*#option go_package = "github.com/oxia-db/oxia-client-go/proto";#' \
  -e 's#\bio\.oxia\.proto\.v1\.([A-Z])#oxia_client_go.v1.\1#g' \
  -e 's#([ <(])replication\.([A-Z])#\1\2#g'
