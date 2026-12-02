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

# Fails on the incompatible changes of the exported API since the checkout $1,
# with $2 as the directory for temporary files.
#
# The root package aliases types of internal/client, which apidiff identifies by
# their package: it doesn't see the changes of their fields and methods in the
# root package. They are compared in internal/client, or with the root package
# of a base that doesn't have internal/client yet.

set -euo pipefail
base=$1 tmp=$2
: > "$tmp/changes"

compare() {
  (cd "$base" && apidiff -allow-internal -w "$tmp/base.api" "$1")
  apidiff -allow-internal -w "$tmp/head.api" "$2"
  apidiff -allow-internal -incompatible "$tmp/base.api" "$tmp/head.api" | tee -a "$tmp/changes"
}

names() {
  go doc -short . | grep -oE '(func|type|const|var) [A-Z][A-Za-z0-9]*' | sort
}

compare ./auth ./auth
compare ./proto ./proto
if [ -d "$base/internal/client" ]; then
  compare . .
  compare ./internal/client ./internal/client
else
  compare . ./internal/client
  comm -23 <(cd "$base" && names) <(names) | sed 's/$/: removed/' | tee -a "$tmp/changes"
fi
test ! -s "$tmp/changes"
