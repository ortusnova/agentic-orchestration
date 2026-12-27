module github.com/ortusnova/agentic-orchestration/worker-daemon

go 1.26.1

require (
	github.com/ortusnova/agentic-orchestration/pkg/httpx v0.0.0
	github.com/ortusnova/agentic-orchestration/pkg/secret v0.0.0
	github.com/ortusnova/agentic-orchestration/pkg/workclass v0.0.0
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
)

replace (
	github.com/ortusnova/agentic-orchestration/pkg/httpx => ../pkg/httpx
	github.com/ortusnova/agentic-orchestration/pkg/secret => ../pkg/secret
	github.com/ortusnova/agentic-orchestration/pkg/workclass => ../pkg/workclass
)
