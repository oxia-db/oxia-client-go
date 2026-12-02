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

# The integration tests run an Oxia server in a container: set OXIA_IMAGE to
# choose its image
.PHONY: test-integration
test-integration:
	cd tests && go test -race -coverpkg=github.com/oxia-db/oxia-client-go/... \
	 -coverprofile=../coverage-integration.out ./...

# The clock has blocks that depend on the CPU (coverage-ignore)
COVERAGE_EXCLUDE := \.pb\.go:|internal/common/metric/clock(_amd64)?\.go:

# Fails on any block that neither the unit nor the integration tests run
.PHONY: check-coverage
check-coverage:
	@grep -hv '^mode:' coverage.out coverage-integration.out | grep -vE '$(COVERAGE_EXCLUDE)' | awk '{ if ($$NF > 0) hit[$$1] = 1; \
	else if (!($$1 in hit)) hit[$$1] = 0 } \
	END { for (b in hit) if (!hit[b]) { print "not covered: " b; n++ } exit n > 0 }'

.PHONY: lint
lint:
	golangci-lint run ./...
	cd tests && golangci-lint run ./...
	go vet -tags disable_trap -stdmethods=false ./...

.PHONY: license-check
license-check:
	@command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
	find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml --verify

.PHONY: license-format
license-format:
	@command -v go-license > /dev/null || go install github.com/palantir/go-license@latest
	find . -type f -name '*.go' | grep -v '.pb.go' | xargs go-license --config=.github/license.yml

MODULE := github.com/oxia-db/oxia-client-go
# Generates the code of the proto package, with protoc in the PATH. The file names and the
# proto packages are not the ones of oxia, because registering the same names as the server
# panics in a program that links both. The gRPC services keep the names of oxia, which are
# part of the wire protocol.
.PHONY: proto
proto:
	cd proto && protoc -I . oxia_client_go/*.proto \
	  --go_out=.. --go_opt=module=$(MODULE) \
	  --go-grpc_out=.. --go-grpc_opt=module=$(MODULE) \
	  --go-vtproto_out=.. --go-vtproto_opt=module=$(MODULE),features=marshal+unmarshal+unmarshal_unsafe+size+pool+equal+clone
	sed -i.bak 's#oxia_client_go\.v1\.Oxia#io.oxia.proto.v1.Oxia#g' proto/*_grpc.pb.go
	rm proto/*_grpc.pb.go.bak
	protoc-go-inject-tag -input=proto/metadata.pb.go -remove_tag_comment

.PHONY: proto-tools
proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@v0.6.1-0.20240319094008-0393e58bdf10
	go install github.com/favadi/protoc-go-inject-tag@v1.4.0
