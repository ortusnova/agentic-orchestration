# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

A Vite build of a Svelte 5 and TypeScript frontend (`workbench/frontend/`)
embedded directly into the unified Go control plane (`ao-control`,
`control-plane/internal/web_ui`). `ao-control` is the browser's only server: it
authenticates operators via IdP RBAC (Authentik forward-auth, OIDC PKCE/JWKS,
local dev login, or scoped Bearer tokens), validates optional Git-versioned
OpenSpec stores via pure-Go `pkg/openspec`, stores authoritative workstreams,
stories, and append-only approval audit records in CNPG PostgreSQL (or SQLite in
dev), and dispatches durable workflows through Hatchet.

## Users

The primary user is a technical lead or operator who plans software work as a
dependency graph of epics and stories, approves ready stories and HITL gates
under IdP RBAC, and monitors autonomous coding agents and stewards dispatched
via Hatchet onto `worker-daemon` pools. They use this view to decide what to
plan next, see what is ready or blocked on human attention, and watch the graph
reach completion.

## Product Purpose

A plan and operations workbench presenting:

- **The project home:** milestone progress, ranked human-attention inbox
  (approvals, escalations, HITL gates, questions), worker pool health, and
  execution status.
- **The dependency graph (DAG):** reads left to right by dependency depth
  instead of a flat backlog or kanban board, combining:
  - **Optional OpenSpec store drafts** validated in pure Go by `pkg/openspec`
    (`plan.yaml`, `breakdown.yaml`, `goals.yaml`).
  - **The PostgreSQL work & approval ledger** in `ao-control`: stories,
    dependencies, forge PR delivery links, and RBAC-audited approval decisions.
  - **Live Hatchet & worker state:** active runs, retries, budget/quota holds,
    and interactive ACP sessions.

Success: the user can see at a glance which work is unblocked, what is in
flight, what needs human action, and how far each epic or milestone is from
done.

## Positioning

Planning, RBAC approvals, and live agent execution are shown in one unified UI
served directly by `ao-control` (with full CLI parity in the `ao` Go CLI), with
zero separate tracker or Python backend processes.

## Operating Context

- Hierarchy: Project > Epic > Story. A project can span several repositories.
- Dependencies exist between epics and between stories, including cross-epic
  story dependencies. `ao-control`'s dispatcher and Hatchet obey story-level
  dependencies to sequence parallel work safely.
- A story is **planned** when it covers requirements from an OpenSpec change
  (stored in Git alongside code or in a dedicated spec repository).
- Only authenticated `approver` principals may approve stories or settle HITL
  gates; code, `.ael/`, policy (`pkg/workclass/`), and production pins remain
  protected by forge branch rulesets and `CODEOWNERS`.

## Capabilities and Constraints

Confirmed:
- The graph flows left to right. Work with no unfinished dependencies sits at
  the left; horizontal position encodes dependency depth and readiness.
- Card border color encodes status (`done`, `in progress`, `todo`); fill encodes
  whether the item is planned (solid tint) or unplanned (hatch).
- Two levels of detail: a project view with the DAG of epics, and a drill-down
  into one epic showing the DAG of its stories.
- Embedded single-binary delivery: the compiled Svelte SPA is served directly by
  `ao-control` with zero runtime Node.js or Python backend dependency.

## Product Principles

1. The graph is the plan. What the user sees at the epic level must agree with
   what `ao-control` and Hatchet enforce at the story level.
2. Readiness first. "What can start now" and "what needs a human now" must be
   the easiest things to find.
3. One source, one picture. Never make the user reconcile separate tools in
   their head.
4. Hide detail, never facts. A view may collapse detail, but it must not show a
   state that the underlying data contradicts.
