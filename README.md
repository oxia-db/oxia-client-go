# Oxia Go client

[![CI](https://github.com/oxia-db/oxia-client-go/actions/workflows/ci.yaml/badge.svg)](https://github.com/oxia-db/oxia-client-go/actions/workflows/ci.yaml)
[![Go Reference](https://pkg.go.dev/badge/github.com/oxia-db/oxia-client-go.svg)](https://pkg.go.dev/github.com/oxia-db/oxia-client-go)

The Go client of [Oxia](https://oxia-db.github.io), a distributed metadata store and coordination system.

## Install

```bash
go get github.com/oxia-db/oxia-client-go
```

## Quick start

Start a server:

```bash
docker run -p 6648:6648 oxia/oxia:latest oxia standalone
```

Write and read a record:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/oxia-db/oxia-client-go"
)

func main() {
	client, err := oxia.NewSyncClient("localhost:6648")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	if _, _, err = client.Put(ctx, "/my-key", []byte("my-value")); err != nil {
		log.Fatal(err)
	}
	_, value, version, err := client.Get(ctx, "/my-key")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s (version %d)\n", value, version.VersionId)
}
```

## Documentation

- [User guide](https://oxia-db.github.io/docs/clients/go) of the Go client
- [API reference](https://pkg.go.dev/github.com/oxia-db/oxia-client-go)
- [Oxia website](https://oxia-db.github.io): [getting started](https://oxia-db.github.io/docs/getting-started), features, deployment and architecture
- [Migration](MIGRATION.md) from `github.com/oxia-db/oxia/oxia`

## Contributing

`make test` runs the unit tests, and `make test-integration` the integration tests, which need Docker. `make lint` runs
the linters.

Commits must be signed off (`git commit -s`): see the
[contribution guide](https://github.com/oxia-db/oxia/blob/main/CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE)
