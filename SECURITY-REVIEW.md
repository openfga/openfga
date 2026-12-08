# Security review summary

## Finding

| Severity | CWE | Finding | Status |
|---|---|---|---|
| Medium | CWE-829 | The release pre-hook ran `make generate-mocks`, whose Makefile recipe installed `mockgen@latest`. Two generated mocks were also in production packages and included in release builds. | Remediated in the working tree |

The unpinned generator ran in the release job, which has access to release and registry credentials. A compromised generator could execute code in that job and could alter generated code included in the signed release artifacts.

## Remediation

- Removed mock generation from the GoReleaser `before` hook so releases use checked-in mocks.
- Changed `make generate-mocks` to install the version selected for `go.uber.org/mock` in `go.mod` and invoke that installed binary.
- Moved the `internal/check` and `internal/graph` mocks to `_test.go` files. Added a separate `internal/graph/graphmocks` helper for other test packages that use the graph mock.

## Validation

- `make generate-mocks`
- `go test ./internal/check ./internal/graph ./internal/graph/graphmocks ./pkg/server/commands`
- `go build ./cmd/openfga`

The security reviewer reported no additional findings in its review.
