# Migrating from github.com/oxia-db/oxia/oxia

The client moved from the [oxia](https://github.com/oxia-db/oxia) repository. The package name is still `oxia`, so most
programs only change the import and `go.mod`:

```bash
go get github.com/oxia-db/oxia-client-go
find . -name '*.go' -exec sed -i 's#"github.com/oxia-db/oxia/oxia"#"github.com/oxia-db/oxia-client-go"#' {} +
go mod tidy
```

| Before | After |
|---|---|
| `github.com/oxia-db/oxia/oxia` | `github.com/oxia-db/oxia-client-go` |
| `github.com/oxia-db/oxia/oxia/batch` | none, it is internal since v0.20.0. `batch.ErrShuttingDown` is `oxia.ErrShuttingDown` |
| `github.com/oxia-db/oxia/common/auth` | `github.com/oxia-db/oxia-client-go/auth` |
| `github.com/oxia-db/oxia/common/proto`, for the admin client | `github.com/oxia-db/oxia-client-go/proto` |
| `constant.ErrNamespaceNotFound` and the other errors of `github.com/oxia-db/oxia/common/constant` | `oxia.ErrNamespaceNotFound`, ... |

- **Admin client**: its methods take and return the types of `oxia-client-go/proto`, which are not the ones of
  `oxia/common/proto`.
- **Authentication**: the values made with `oxia/common/auth` are still accepted.
- **Errors**: an error that the client returns doesn't match the errors of `oxia/common/constant` with `errors.Is`.
- **Metrics**: the `grpc_client_*` metrics move from the `oxia` instrumentation scope to `oxia_client`. Their names
  don't change.
- **Embedding**: a program can link this client and an embedded server.

Since `v0.18.0` of the old module, `AdminClient` has the new method `DrainedDataServer`, and `IncludeValue` returns a
`ReadOption`.

## Servers

The integration tests pass with the servers 0.18.0 and 0.18.1-rc3. With 0.16.13 and 0.17.1, the tests of the write
order, of missed notifications, of the key sorting and of the inclusive end of range fail, as they do with the client
before the move. With 0.16.13, the tests of the expired sessions and of a missing namespace fail too.
