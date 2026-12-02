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

# Prints the Feature enum of replication.proto, from the standard input, to append
# it to metadata.proto: the client has no other part of the replication protocol.

set -euo pipefail
awk '
  /^\/\// { comment = comment $0 "\n"; next }
  /^enum Feature \{/ { printf "\n%s", comment; found = 1; copy = 1 }
  { comment = "" }
  copy { print }
  /^\}/ { copy = 0 }
  END { exit !found }
'
