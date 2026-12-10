# Hatchet v0.123.4 protobuf API

The `.proto` files in this directory are copied unmodified from Hatchet's
release v0.123.4 (`api-contracts/` at
https://github.com/hatchet-dev/hatchet/tree/v0.123.4/api-contracts), which
ships under the repository's MIT license. `google/rpc/status.proto` comes
from Hatchet's `hack/proto/vendor`.

worker-daemon generates `internal/hatchetprotocol/` from these files, so the
worker talks to a live `hatchet-engine:v0.123.4` without depending on the
engine's Go module. To follow a new engine version, copy its `api-contracts`,
regenerate, and check `internal/hatchetprotocol/api_test.go`.
