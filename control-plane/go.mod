module github.com/ortusnova/agentic-orchestration/control-plane

go 1.26.1

require (
	github.com/cucumber/godog v0.16.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/ortusnova/agentic-orchestration/pkg/httpx v0.0.0
	github.com/ortusnova/agentic-orchestration/pkg/openspec v0.0.0
	github.com/ortusnova/agentic-orchestration/pkg/secret v0.0.0
	github.com/ortusnova/agentic-orchestration/pkg/workclass v0.0.0
	go.yaml.in/yaml/v4 v4.0.0
	golang.org/x/crypto v0.62.0
	golang.org/x/tools v0.54.0
	modernc.org/sqlite v1.64.0
)

require (
	github.com/cucumber/gherkin/go/v42 v42.0.0 // indirect
	github.com/cucumber/messages/go/v34 v34.2.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-memdb v1.3.5 // indirect
	github.com/hashicorp/golang-lru v0.5.4 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/santhosh-tekuri/jsonschema/v6 v6.0.3 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

replace (
	github.com/ortusnova/agentic-orchestration/pkg/httpx => ../pkg/httpx
	github.com/ortusnova/agentic-orchestration/pkg/openspec => ../pkg/openspec
	github.com/ortusnova/agentic-orchestration/pkg/secret => ../pkg/secret
	github.com/ortusnova/agentic-orchestration/pkg/workclass => ../pkg/workclass
)
