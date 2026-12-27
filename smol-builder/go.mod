module github.com/ortusnova/agentic-orchestration/smol-builder

go 1.26.1

require (
	github.com/BurntSushi/toml v1.6.0
	github.com/ortusnova/agentic-orchestration/pkg/secret v0.0.0
)

replace github.com/ortusnova/agentic-orchestration/pkg/secret => ../pkg/secret
