# Tooling for `make proto`:
#   go install github.com/bufbuild/buf/cmd/buf@v1.47.2
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.35.2
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

.PHONY: proto build test race

proto:
	buf lint
	buf generate

build:
	go build -o bin/quotad ./cmd/quotad
	go build -o bin/loadgen ./cmd/loadgen

# Starts a throwaway Redis in Docker on a random port when QUOTA_TEST_REDIS is unset.
race:
	go vet ./...
	go test -race -count=1 ./...
