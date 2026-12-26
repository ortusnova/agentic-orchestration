# Agentic Orchestration — Product Overview, Glossary & Design Invariants

## 1. Executive Summary

**Agentic Orchestration** is a **multi-tenant and multi-player framework for building and operating AI-native companies**. It provides a flexible, extensible control and execution substrate on which organizations design and run autonomous and human-in-the-loop AI workflows across every business function—from the complete software development lifecycle (product ideation, architecture, coding, CI rehearsal, DevOps, release management) to operations, finance, marketing/content, and customer support.

Two strategic requirements shape every architectural decision:

1. **Both Hosted Multi-Tenant and Self-Hostable:** The platform is designed to run simultaneously as a **hosted multi-tenant service** serving many isolated companies and as a **self-hostable framework** that any organization can deploy on its own infrastructure (from a single workstation/server up to a distributed cluster). Nothing in the platform may couple to a specific operator's hosting infrastructure, cloud provider, or cluster topology.
2. **Framework-First Extensibility (Zero 3rd-Party Lock-In):** We are building a **framework**, not a closed vertical SaaS. Every boundary exposes clean interfaces, plugins, adapters, and middleware so organizations can integrate any UI, identity provider, LLM/model vendor, agent harness, sandbox runtime, knowledge store, or 3rd-party business tool without modifying core internals:
   - **Role-flexible workflows:** Any team defines its own stages, human-in-the-loop (HITL) approval gates, workspace mounts, and risk ceilings via composable **WorkstreamFlows**, **WorkClasses**, and **Deliverable Adapters**.
   - **Surface-agnostic (bring your own UI):** Headless API-first Control Plane consumed by a reference web SPA, CLI, IDEs/editors (ACP/MCP), 3rd-party adapters, or custom frontends.
   - **Provider-, model-, and harness-agnostic:** Centralized routing supports any LLM provider, billing mode (metered API, local inference, subscription), and ACP-compatible agent harness with unified failover, quotas, and telemetry.
   - **Heterogeneous compute:** Individual laptops, private workstations, bare-metal servers, cloud VMs, and Kubernetes pools join one capability-advertised **Worker** fleet executing workloads inside ephemeral **Sandboxes**.
   - **Zero-trust multi-tenant security:** Tenant data, RBAC identities, and credentials are strictly separated across explicit trust boundaries; Sandboxes hold zero raw credentials and zero database access.

---

## 2. How It Works (High-Level Architecture)

The architecture separates **surfaces & 3rd-party integrations**, **identity & access**, **governance & gateways**, **durable orchestration**, and **isolated compute** behind clean protocol and plugin boundaries so any layer's implementation can be swapped or extended independently:

```text
  1. SURFACES & 3RD-PARTY INTEGRATIONS (untrusted clients / pluggable adapters)
     Web UI │ CLI │ IDEs (ACP/MCP) │ Webhooks / Alerts │ Custom UIs │ 3rd-Party Plugins
                                           │
                                           ▼
  2. IDENTITY & CREDENTIAL PROVIDER (OIDC / Forward-Auth / mTLS — e.g. Pomerium + IdP)
     Authenticates humans & remote workers · Resolves tenant directory, creds & RBAC
                                           │
                                           ▼ (Authenticated Control API + Middleware)
  3. CONTROL PLANE (modular monolith, splittable by role: control │ egress │ acp)
     ┌──────────────────────────────────────────────────────────────────────────────────┐
     │ Control: Auth/RBAC · Multi-Tenant UoW Ledger · WorkClass Policy · Spec Sync      │
     │          Artifact/Bundle/Checkpoint Store · Read-Only Observability MCP (romcp)  │
     ├──────────────────────────────────────────────────────────────────────────────────┤
     │ Egress:  Attempt-Token Gate · Allowlist · LLM Metering/Quotas ──► Credential     │
     │                                                                    Proxy (vault) │
     ├──────────────────────────────────────────────────────────────────────────────────┤
     │ ACP:     Centralized Provider/Model Router · Circuit Breakers · Sandbox Tunnels  │
     └─────────────────────────────────────┬────────────────────────────────────────────┘
                                           │ (Durable Orchestration Interface)
                                           ▼
  4. ORCHESTRATOR (queues · DAGs · retries · timeouts · HITL waits · capability routing)
                                           │ (Capability-Matched Job / Lease Interface)
                                           ▼
  5. WORKER FLEET (laptops · workstations · servers · cloud VMs · K8s pools)
     └─ Worker (advertises live capabilities, caches & host headroom; runs Sandboxes)
         └─ Ephemeral Sandbox (built by Sandbox Factory) — ZERO raw credentials
             ├─ Policy-Validated Workspace (`git://`, `files://`, `scratch://`)
             ├─ Deliverable Adapter / Workflow Step
             └─ ACP Broker ──► Agent Harness (multiplexed stdio + canonical transcript)
```

### End-to-End Execution Flow (Tracked by a Workstream)

A **Workstream** captures and tracks everything across the full lifecycle of a Goal, Epic, Story, or ad-hoc request—including its stage progression, Sessions, ExecutionAttempts, approvals, Deliveries, and escalations:

1. **Identity & Intake:** A human principal, webhook, alert, or 3rd-party integration initiates a **Workstream** (for a Goal, Epic/Story, or interactive prompt) through the **Identity & Credential Provider** to the **Control Plane**, resolving a verified **Tenant** and **WorkstreamFlow**.
2. **Policy Admission & Human Governance:** Control Plane middleware authenticates the principal and evaluates the active **WorkClass** fail-closed (scope, budgets, protected paths, approval rules). When human approval is required, a verified RBAC `approver` decides and commits state plus an immutable audit record atomically.
3. **Capability-Routed Scheduling:** The **Control Plane** mints a short-lived, tenant-bound **Attempt Token** and submits durable work to the **Orchestrator** with declarative capability predicates (sandbox runtime, cached packs/baselines, GPU, nested virtualization)—never hardcoded hostnames.
4. **Isolated Sandboxed Execution:** An eligible **Worker** with healthy host headroom accepts the attempt, boots an ephemeral **Sandbox** from reproducible artifacts built by the **Sandbox Factory**, mounts validated workspaces (hydrating repositories via credential-free **Seed Bundles**), and runs the step or interactive **Session** via **ACP Broker**.
5. **Mediated Egress & Delivery:** Outbound LLM, forge, and 3rd-party API calls exit through **Control Plane Egress** (attempt-token auth, allowlist, token/USD quotas, OTLP telemetry) and terminate at the **Credential Proxy**, which injects real secrets only at the final hop outside the sandbox. Verified outputs become **Deliveries** or surface as **Attention Items**.

---

## 3. Glossary

### A. Major Runtime Components

Architectural boundaries are defined by the **Component** role below—never coupled to a specific backing implementation.

| Component | Architectural Role | Trust Boundary | Current Reference Implementation |
|---|---|---|---|
| **Identity & Credential Provider** | Fronts human and remote-worker access (OIDC / forward-auth / mTLS). Holds the authoritative link to each tenant company's identity directory, credentials, and RBAC group/role bindings. | **Identity perimeter** | Pomerium + OIDC IdP (e.g., Authentik) |
| **Control Plane** | Single-responsibility governance and gateway hub: RBAC enforcement, multi-tenant ledger, WorkClass admission, bundle/checkpoint storage, read-only MCP (`romcp`), egress allowlisting/metering, and centralized ACP/LLM routing. Deployable unified or split by role (`control`, `egress`, `acp`). | **Trusted control plane** | `ao-control` (Go) |
| **Orchestrator** | Durable workflow engine managing queues, DAGs, retries, timeouts, HITL waits, and capability-based placement onto the Worker fleet. | **Control infrastructure** | Hatchet |
| **Worker** | General-purpose compute-fabric daemon running on any machine (laptop, workstation, server, cloud VM, K8s pool). Enrolls capacity, advertises orthogonal capabilities and host headroom, manages tiered caches/checkpoints, and executes isolated Sandboxes—cleanly separated from domain workflow logic behind least-privilege job/lease interfaces. | **Untrusted compute host** (zero DB access, zero vault secrets) | `worker-daemon` (Go; evolving toward strict compute-fabric vs. domain-consumer separation) |
| **Sandbox** | Ephemeral, strongly isolated per-attempt execution environment (microVM, gVisor container, or other pluggable runtime) with fail-closed network egress and validated workspace mounts. | **Untrusted ephemeral boundary** (zero raw credentials) | `smolvm` microVMs, `k8s-sandbox` (gVisor) |
| **Sandbox Factory** | Offline build-time toolchain that compiles declarative environment specs into reproducible, cacheable Sandbox images and layers—decoupled from any single Sandbox runtime. | **Build-time tooling** (zero runtime coupling) | `smol-builder` (Go; currently targeting `smolvm`, extensible to other Sandbox backends) |
| **ACP Broker** | Tiny static in-sandbox binary multiplexing an Agent Client Protocol (ACP) agent's stdio for autonomous drivers, live human viewers/steering, and portable transcript recording. | **In-sandbox binary** (zero control-plane or worker coupling) | `acp-broker` (Go) |
| **Credential Proxy** | Isolated final-hop secret-injecting egress proxy sitting strictly behind Control Plane egress. Injects real forge/provider/API credentials only after egress policy and quota checks pass. | **Privileged egress vault** (unreachable directly from Workers/Sandboxes) | Unmodified upstream `nono` |
| **Thin Operator Surfaces** | Pure wire clients consuming the Control Plane API and OIDC auth—replaceable or extensible by any custom tenant frontend. | **Untrusted client surfaces** | `ao` CLI (Go), embedded Svelte SPA, IDE ACP/MCP proxies |
| **Org Context** | Optional, pluggable MCP knowledge retrieval service providing tenant-partitioned hybrid vector + full-text search. | **Optional edge** (zero core dependency) | `org-context` (Go + `pgvector`) |
| **Core Policy & Spec Leaves** | Pure, zero-infrastructure shared libraries defining canonical domain contracts, WorkClass policy evaluation, and optional declarative spec/DAG validation. | **Pure leaf libraries** | `pkg/workclass`, `pkg/openspec` (Go) |

### B. Framework Extension Points & Plugin Surfaces

Because this product is a **framework first**, 3rd-party integrations and custom behaviors attach through explicit extension points rather than core modifications:

| Extension Point | What Plugs In | Coupling Boundary |
|---|---|---|
| **Control-Plane Middleware** | Auth/OIDC verifiers, tenant context resolvers, RBAC/MFA guards, CSRF/rate-limit/audit hooks. | Composable HTTP/RPC middleware chains; never embedded inside domain repos. |
| **3rd-Party Event & Surface Adapters** | Chat bridges (Slack, Discord, Teams), issue/CRM/ticketing webhooks, custom portals, CI pollers. | Talk strictly over the Control API; core never imports optional adapters. |
| **WorkstreamFlows & WorkClasses** | Tenant-defined workflow templates, stage pipelines, approval policies, protected paths, and budgets. | Declarative schema + fail-closed policy evaluation (`pkg/workclass`). |
| **Deliverable Adapters** | Domain-specific execution drivers (`engineering`, `ci-rehearsal`, `ops`, `support`, `content`, finance, custom). | Narrow adapter interface consuming Sandboxes and Workspaces. |
| **Workspace Providers** | Pluggable mount schemes (`git://`, `files://`, `scratch://`, future data/doc mounts). | Validated fail-closed against `SessionProfile` and `WorkClass`. |
| **LLM & ACP Provider Drivers** | Any model API protocol, auth mode, local inference server, or ACP-compatible agent harness. | Centralized in Control Plane Egress / ACP Gateway and `acp-broker`. |
| **Sandbox Runtimes & Factory Targets** | MicroVMs (`smolvm`), gVisor (`k8s-sandbox`), or future container/VM/cloud sandbox backends. | Behind Worker Sandbox and Sandbox Factory interfaces. |
| **Cache, Artifact & Knowledge Backends** | Local reflink CAS, S3-compatible object stores, OCI registries, MCP knowledge servers (`org-context` or alternatives). | Standard storage/MCP protocols; tenant-prefixed and swappable. |
| **Observability Sinks** | Any OpenTelemetry-compatible backend (OpenObserve, Grafana/Tempo/Loki, Datadog, etc.). | Standard OTLP wire protocol. |

### C. Core Domain Concepts

| Term | Meaning |
|---|---|
| **Tenant** | An isolated company/organization account (`TenantID`). Root isolation key across all ledger records, policies, tokens, bundles, checkpoints, and quotas. |
| **Principal** | An authenticated human or service identity carrying a verified `TenantID`, tenant-scoped RBAC roles (`operator`, `planner`, `approver`), groups, and MFA claims. |
| **Project & Repository** | Tenant-owned organizational grouping (`Project`) and its bound source/artifact repositories (`Repository`), anchoring sync state and inbound webhook tenant resolution. |
| **WorkClass** | A fail-closed execution policy contract (built-in presets + tenant overlays) governing triggers, lifecycle stages, pre-execute and ship gates, protected path boundaries, concurrency, and spend budgets. |
| **WorkstreamFlow** | A built-in or tenant-defined workflow template (e.g., feature dev, bugfix, ops repair, finance triage, customer support, content creation, or custom) defining ordered stages, gates, WorkClasses, and Deliverable Adapters. |
| **Workstream** | The nestable temporal record that captures and tracks everything across the full lifecycle of a Goal, Epic, Story, or ad-hoc prompt as it progresses through a WorkstreamFlow—spanning its Sessions, ExecutionAttempts, approvals, Deliveries, HITL waits, and Attention Items. |
| **Epic, Story, Goal & PlanSpec** | Structured work items: **Epics** group a DAG of reviewable **Stories**; **Goals** track open-ended autonomous objectives; **PlanSpecs** are optional Git-versioned design/breakdown specs synced into the ledger. |
| **Session & Transcript** | A unified Sandbox/ACP execution (**Session**) supporting autonomous runs, live human interaction, and seamless handoff—captured in a portable, append-only **Transcript** journal for multi-viewer streaming and cross-worker resume. |
| **ExecutionAttempt** | A concrete Orchestrator run or lease binding a Workstream or Session to a capability-matched Worker, an ephemeral Sandbox, and a single scoped Attempt Token. |
| **Deliverable Adapter & Delivery** | A pluggable execution driver producing a concrete, verifiable **Delivery** (PR, commit, artifact, report, or external action). |
| **Workspace Binding, Seed Bundle & Checkpoint** | Policy-validated Sandbox mounts (`git://`, `files://`, `scratch://`). **Seed Bundles** hydrate repositories without exposing forge secrets; **Checkpoints** snapshot workspace state for cross-worker hibernation and resume. |
| **ApprovalRecord, HITLApproval & AttentionItem** | **ApprovalRecord** is an immutable, append-only RBAC audit record; **HITLApproval** represents a durable workflow gate wait; **AttentionItem** surfaces escalations, reviews, and blocked work in an operator's inbox. |
| **Boundary Proposal** | A tool-agnostic two-stage review pattern separating high-impact structural/specification PRs (Stage 1, CODEOWNERS-reviewed) from downstream implementation PRs (Stage 2). |
| **ProviderRoute, UsageRecord & QuotaWindow** | Centralized LLM/ACP routing and failover entries (`ProviderRoute`), append-only token/USD accounting (`UsageRecord`), and fail-closed rolling spend/subscription caps (`QuotaWindow`). |

---

## 4. Major Design Invariants (Architecture & Review Constitution)

Every design doc, refactor, and PR must uphold these twelve invariants. They exist so both human architects and coding/review agents can verify alignment and catch architectural drift early.

### 1. Framework-First Extensibility & Zero 3rd-Party Coupling
- **Invariant:** The core platform never couples to any specific 3rd-party service (chat platforms, issue trackers, Git forges, cloud storage, vector DBs, observability backends, or LLM vendors). Integrating any external system or custom workflow happens through clean **plugins, adapters, extension points, and middleware** that depend inward on core contracts—never the reverse.
- **Why:** First and foremost, this is a framework meant to grow into any company's stack without core bloat or vendor lock-in.
- **Reject if:** Core packages import an optional 3rd-party adapter, hardcode a single vendor's workflow/API semantics, or require modifying core control-plane code to integrate a new external system.

### 2. Clean, Extensible Interfaces & Zero Component Coupling
- **Invariant:** Every cross-component boundary (Control Plane ↔ Orchestrator, Orchestrator ↔ Worker, Worker ↔ Sandbox runtime, Sandbox Factory ↔ Sandbox target, Control Plane ↔ Credential Proxy, Control Plane ↔ Identity Provider, Surfaces ↔ Control Plane) is defined by a minimal, explicit, versioned interface or wire contract. Backing implementations (`Hatchet`, `smolvm`, `nono`, `Pomerium`, `PostgreSQL`, `Svelte`) are replaceable behind contracts.
- **Why:** Lets any runtime layer be upgraded, refactored, or swapped without cascading rewrites across the system.
- **Reject if:** Domain logic leaks concrete SDK/runtime types from a specific Sandbox, Orchestrator, Vault, or IdP, or a component reaches into another component's internals instead of using its interface.

### 3. DRY, Single Configuration Plane & Single Responsibility Principle (SRP)
- **Invariant:** Every component, module, and library owns **one cohesive responsibility** and serves as the **single source of truth** for it. Canonical rules (domain models, WorkClass policy evaluation, billing/quota math, spec parsing) live in zero-infrastructure pure leaf packages—never duplicated across components or languages. Runtime configuration follows **one configuration plane**: deployment flags/env configure infrastructure and bootstrap only (database, orchestrator, IdP, OTLP, platform admin identity), while all tenant/domain configuration (projects, repositories, quotas, provider routes, WorkClass overlays, memberships) lives exclusively in the database via the Control API. Local CLI installations declare their connection defaults once in `$XDG_CONFIG_HOME/ao/config.yml` (overridable via env/flags), never duplicated across wrapper scripts or services.
- **Why:** Prevents policy drift, split-brain static-vs-database state, and monolithic "god components" that mix compute, persistence, auth, and business rules.
- **Reject if:** Policy evaluation, validation, auth checks, or scheduling logic is copy-pasted across components/languages; a module mixes unrelated responsibilities; a PR maintains a parallel static-flag/ConfigMap fallback (`if !MultiTenant`) for tenant-scoped database state; or a repeated class of bug is patched locally instead of extracting a shared choke point.

### 4. Always Multi-Tenant, Pre-HTTP Bootstrap & Self-Hostable Neutrality (Zero Infra Coupling)
- **Invariant:** The platform is **always multi-tenant by construction**—there is no separate "single-tenant mode." Every component works cleanly in both a hosted SaaS deployment and a self-hosted single-org deployment, with zero coupling to any specific operator's infrastructure, cloud provider, Kubernetes distribution, private domains, or machine inventory. A single-org self-hosted install is simply a deployment with one tenant: the immutable **superadmin platform tenant**, which is the only tenant authorized to administer the platform itself and onboard additional tenants.
- **Install & Pre-HTTP Bootstrap Contract:** Schema migrations own **DDL only** (tables, indexes, constraints, RLS, triggers) and **never seed data rows**. Before the Control Plane is ever exposed to the network, installation runs a server-side admin CLI (`ao-control bootstrap`) with **domain services injected in-process** (zero HTTP calls) to atomically create the sole immutable superadmin platform tenant (`is_platform_admin = TRUE`, enforced by a database partial unique index and immutability trigger) and its initial admin identity binding. The Control Plane HTTP server fails closed on startup if no superadmin platform tenant exists, making unauthenticated first-caller hijack structurally impossible. Post-install, remote operator surfaces (`ao` CLI, Web UI, IDE proxies) remain thin wire clients over the Control API with zero database access.
- **Why:** Eliminates split-brain `if MultiTenant` code paths, separates DDL migrations from data, guarantees secure pre-network initialization without HTTP chicken-and-egg races, and lets any self-hosted install scale from 1 tenant to N tenants with zero mode migration.
- **Reject if:** Code assumes a specific hosting topology, embeds personal hostnames/private domains/fixed machine lists, relies on an operator's external infrastructure repo to locate CLI/control-plane config instead of standard XDG paths (`$XDG_CONFIG_HOME/ao/config.yml`), seeds tenant/user rows in SQL migrations, bootstraps the first platform tenant over unauthenticated/live HTTP instead of in-process `ao-control bootstrap`, or introduces a separate single-tenant mode or `if !MultiTenant` bypass.

### 5. Clean Separation of Compute Fabric vs. Domain Workflows
- **Invariant:** The **Worker** layer is a narrow, general-purpose compute fabric: enrolling capacity, advertising capabilities/headroom, managing tiered artifact caches/checkpoints, and running isolated Sandboxes safely. Domain workflow state, approval custody, and business-function semantics stay above the compute boundary behind least-privilege job/lease interfaces.
- **Why:** Keeps the Worker simple, reliable, and reusable across engineering, CI, ops, finance, support, and future workloads without turning the Worker into a second control plane.
- **Reject if:** Business-domain state machines, approval rules, or direct ledger logic are pushed down into the Worker runtime.

### 6. Zero-Credential Sandboxes & Fail-Closed Egress via Credential Proxy
- **Invariant:** Sandboxes and Workers hold **zero raw forge/LLM/API credentials** and **zero direct database access**. All credentialed outbound traffic routes through Control Plane Egress (validating short-lived attempt tokens, host allowlists, and token/USD quotas fail-closed) into an unmodified **Credential Proxy** for final-hop secret injection.
- **Why:** Untrusted agent code runs inside Sandboxes; credential exfiltration from a compromised Sandbox or Worker must be structurally impossible.
- **Reject if:** Raw secrets or PATs enter Sandbox environments, Workers connect directly to the Credential Proxy or database, the Credential Proxy is forked for business logic, or any allowlist fails open.

### 7. Separated Identity & Access Perimeter (Identity & Credential Provider)
- **Invariant:** Human and remote-worker authentication, tenant directory linkages, enterprise credentials, and RBAC group/role claims are anchored in the external **Identity & Credential Provider** (OIDC / forward-auth / mTLS) and verified by the Control Plane—never replaced by ad-hoc credential silos or custom Git-signing crypto.
- **Why:** Lets every tenant company manage its own users, SSO, MFA, and revocation natively while keeping the Control Plane clean and redistributable.
- **Reject if:** Custom identity silos bypass OIDC/mTLS verification, or unverified HTTP headers/params are trusted for principal identity, roles, or tenant membership.

### 8. Defense-in-Depth Multi-Tenant Isolation
- **Invariant:** Tenant data is isolated simultaneously across four layers: (1) verified `Principal.TenantID` resolved fail-closed from Identity Provider claims, tenant memberships, or introspected tokens; (2) a Unit-of-Work `Store` (`System` / `Read` / `WithTx`) handing per-entity repositories an unexported `TenantID` and shared transaction handle; (3) composite `(tenant_id, id)` primary/foreign keys and SQL `WHERE tenant_id` predicates; and (4) PostgreSQL `FORCE ROW LEVEL SECURITY` under a `NOBYPASSRLS` role.
- **Why:** A single missed predicate or handler bug must never cross tenant boundaries.
- **Reject if:** Non-store packages import SQL drivers or touch `*sql.DB`; per-entity repositories manage transactions directly; any tenant table lacks `tenant_id` / RLS; or handlers trust caller-supplied `tenant_id` without verified membership.

### 9. Fail-Closed Policy & Clean Custody Split (RBAC Ledger vs. Git Rulesets)
- **Invariant:** `WorkClass` overlays, unauthorized callers, protected-path unions, and spend ceilings **always fail closed**. Runtime approvals live in the Control Plane RBAC ledger with immutable, append-only audit records; code, architecture specs, policy definitions, and production release pins remain protected natively by Git forge branch rulesets and `CODEOWNERS`.
- **Why:** Protects both runtime actions and source-of-truth repositories cleanly without duplicating governance systems.
- **Reject if:** Invalid policy config falls back to permissive defaults, Workers/Sandboxes can hold `approver` privileges, audit tables allow `UPDATE`/`DELETE`, or runtime approvals bypass repository `CODEOWNERS`.

### 10. Single Durable Orchestrator & Capability-Gated Placement
- **Invariant:** All asynchronous workflows, stewards, interactive leases, and CI runs schedule through one **Orchestrator** interface and place onto **Workers** strictly via declared orthogonal capabilities (runtime type, cached packs/baselines, GPU, nested virtualization, host pressure headroom)—never hardcoded hostnames or sidecar schedulers.
- **Why:** Prevents split-brain scheduling, host-pinned bottlenecks, and host overload across heterogeneous compute inventories.
- **Reject if:** A PR introduces a parallel scheduler/cron daemon, hardcodes machine names or static host inventories, or bypasses headroom/pressure admission gating.

### 11. Lean Modular-Monolith Control Plane with Role Isolation
- **Invariant:** The Control Plane compiles as one lean deployable with strict internal module boundaries, runnable unified (`--role=all`) for lightweight self-hosting or split with zero shared memory (`control`, `egress`, `acp`) for production blast-radius isolation.
- **Why:** Avoids microservice sprawl and operational overhead while preserving hard runtime isolation where needed.
- **Reject if:** New control-plane features spawn unnecessary standalone services, or `egress`/`acp` modules import SQL persistence or UI handlers.

### 12. Headless API-First, Provider/Tool Agnosticism & Correlated Observability
- **Invariant:** Operator surfaces are thin wire clients of the Control API. Workflows reference logical model aliases and standard ACP/MCP protocols—never hardcoded LLM vendors or agent harnesses. Platform runtime binaries remain 100% agnostic of target repositories' internal tooling (e.g., never coupling `ao` runtime code to AEL). All Control Plane, Egress, Worker, and Broker operations emit correlated OpenTelemetry traces/metrics (`workstream.id`, `job.id`, `attempt`, `deploy.env`, `gen_ai.*`), with remote Workers forwarding telemetry strictly through the Control Plane.
- **Why:** Ensures UIs, models, harnesses, and target repos stay freely swappable while every token, dollar, tool call, and failure traces cleanly to one tenant and workstream.
- **Reject if:** Frontends import backend internals, adapters hardcode an LLM provider or target-repo tool, or new execution/egress paths drop correlation attributes or expose internal collectors directly to remote workers.

---

## 5. Agent & Architect Review Checklist

Run every RFC, OpenSpec proposal, and PR against this checklist before approval:

- [ ] **Framework Extensibility & Zero 3rd-Party Lock-In:** Is any new external integration implemented as a clean plugin, adapter, or middleware depending inward on core contracts—without coupling core to a 3rd party?
- [ ] **Clean, Decoupled Interfaces:** Are all cross-component boundaries defined by minimal, extensible interfaces with zero concrete runtime/vendor leakage (Orchestrator, Sandbox runtime, Credential Proxy, Identity Provider, UI, LLM vendor)?
- [ ] **DRY, Single Configuration Plane & SRP:** Does every touched module own one cohesive responsibility, with zero duplicated policy/auth/config logic and zero parallel `if !MultiTenant` static-flag fallbacks shadowing database-backed tenant state?
- [ ] **Always Multi-Tenant, Pre-HTTP Bootstrap & Self-Hostable Neutrality:** Does the change avoid coupling to any specific hosting infrastructure, private domain, external estate repo, or machine inventory, use standard XDG paths (`$XDG_CONFIG_HOME/ao/config.yml`), keep migrations strictly DDL-only, bootstrap the immutable superadmin platform tenant via in-process `ao-control bootstrap` before serving HTTP, and maintain one always-multi-tenant code path?
- [ ] **Compute vs. Domain Separation:** Does the Worker remain a narrow, capability-gated sandbox compute fabric rather than absorbing domain workflow or approval state?
- [ ] **Tenant Isolation:** Does every persisted entity, token, artifact, webhook, and API route bind to a verified `TenantID` fail-closed (UoW `Store.Read`/`WithTx`, composite keys, Postgres RLS)?
- [ ] **Zero-Credential Sandbox & Identity Split:** Are Sandboxes and Workers free of raw secrets and DB access? Does inbound auth/RBAC flow through the Identity & Credential Provider (OIDC/mTLS), and outbound secret injection strictly through Control Plane Egress → Credential Proxy?
- [ ] **Fail-Closed Policy & Custody:** Are `WorkClass` checks, protected paths, and budgets fail-closed, approvals immutably audited, and Git `CODEOWNERS` boundaries preserved?
- [ ] **Headless Surfaces, Tool Agnosticism & Observability:** Do frontends stay wire-only, runtime binaries stay target-repo-tool-agnostic, and all execution/egress paths emit correlated `workstream.id` / `job.id` / `attempt` / `gen_ai.*` telemetry?
