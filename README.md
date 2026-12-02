# Oxia Go client SDK

The Go client SDK for [Oxia](https://github.com/oxia-db/oxia), a distributed metadata store and coordination system.

The client is being moved here from the [oxia](https://github.com/oxia-db/oxia) repository. Until the move is complete,
send the changes of the client there: see [oxia-db/oxia#1914](https://github.com/oxia-db/oxia/issues/1914).

## Usage

```go
import "github.com/oxia-db/oxia-client-go"

client, err := oxia.NewSyncClient("localhost:6648")
if err != nil {
	return err
}
defer client.Close()

_, _, err = client.Put(ctx, "/my-key", []byte("value"))
```

The package name is `oxia`. See the [user guide](https://oxia-db.github.io/docs/clients/go) for more.

## Development

```bash
make build
make test
make lint
make license-check
```

Commits must be signed off (`git commit -s`), see the
[contribution guide](https://github.com/oxia-db/oxia/blob/main/CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE)
