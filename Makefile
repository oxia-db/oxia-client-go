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

.PHONY: build
build:
	go build ./...

.PHONY: test
test:
	go test -race -coverpkg=./... -coverprofile=coverage.out ./...

.PHONY: lint
lint:
	golangci-lint run ./...
	go vet -tags disable_trap -stdmethods=false ./...

.PHONY: license-check
license-check:
	@command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
	find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml --verify

.PHONY: license-format
license-format:
	@command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
	find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml
