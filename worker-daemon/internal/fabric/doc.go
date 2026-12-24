// Package fabric defines the least-privilege Compute Fabric, SandboxRuntime,
// and TieredCache contracts separating pure compute execution from domain
// stewards and Deliverable Adapters (PRODUCT.md Design Invariants #1, #2, #5).
//
// The JobClient and TieredCache contracts intentionally converge with the
// standalone bare-metal ai-workers compute fabric so workers can execute jobs
// either in-process (embedded worker-daemon) or remotely via a least-privilege
// JobClient without leaking domain logic into the compute substrate.
package fabric
