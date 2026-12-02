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
# their package. A change that only differs by that package is not a change, and
# the changes of the fields and the methods of these types are looked for in
# internal/client, or in the root package of a base that doesn't have it yet.

set -euo pipefail
base=$1 tmp=$2
client=github.com/oxia-db/oxia-client-go/internal/client

changes() {
  (cd "$base" && apidiff -allow-internal -w "$tmp/base.api" "$1")
  apidiff -allow-internal -w "$tmp/head.api" "$2"
  apidiff -allow-internal -incompatible "$tmp/base.api" "$tmp/head.api"
}

# Drops the lines "X: changed from A to B" where A and B only differ by the
# package, or by the type parameters of a generic type.
moved() {
  awk -v pkg="$client." '{
    line = $0
    if (match(line, /: changed from /)) {
      split(substr(line, RSTART + RLENGTH), side, / to /)
      for (i = 1; i <= 2; i++) {
        while (p = index(side[i], pkg)) side[i] = substr(side[i], 1, p - 1) substr(side[i], p + length(pkg))
        sub(/^([A-Z][A-Za-z]*)\[.*\]$/, "&", side[i])
        gsub(/ any\]/, "]", side[i])
      }
      if (side[1] == side[2]) next
    }
    print
  }'
}

aliased=$(grep -hoE '^type [A-Za-z]+(\[[^]]*\])? = client\.[A-Za-z]+' ./*.go | sed -E 's/.*client\.//' | paste -sd'|' -)
before=.
if [ -d "$base/internal/client" ]; then before=./internal/client; fi
{
  changes ./auth ./auth
  changes ./proto ./proto
  changes . . | moved
  changes "$before" ./internal/client | { grep -E "^- ($aliased)([.:\[]|$)" || true; }
} | tee "$tmp/changes"
test ! -s "$tmp/changes"
