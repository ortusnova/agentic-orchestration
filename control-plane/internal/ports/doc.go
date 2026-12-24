// Package ports defines narrow, dependency-free extension-point interfaces
// between the control plane and pluggable external or domain adapters
// (Orchestrator, IdentityProvider, ForgeProvider, ObservabilityProvider).
//
// Keeping these interfaces in a pure leaf package enforces clean decoupled
// boundaries (PRODUCT.md Design Invariants #1, #2, #3, #12) and prevents
// third-party SDKs, HTTP transport details, or vendor protocols from leaking
// across control-plane modules.
package ports
