Feature: Write-to-Effect dataplane, governance, sessions, webhooks, and two-tenant isolation
  Every persisted control-plane entity (flows, user_provider_connections,
  usage_records, acp_gateway routes/breakers, RBAC/MFA story approvals,
  interactive sessions, and forge webhooks) must drive live runtime behavior
  while remaining strictly isolated across tenants under PostgreSQL FORCE RLS.

  Background:
    Given a real multi-tenant control plane with isolated tenants "tenant-a" and "tenant-b"

  Scenario: WorkstreamFlow created and updated via Control API drives live gate-decision stage advancement and stays tenant-isolated
    When tenant "tenant-a" creates WorkstreamFlow "feature-delivery" with stages "plan,build" via the Control API
    Then reading WorkstreamFlow "feature-delivery" for tenant "tenant-a" returns stages "plan,build"
    When tenant "tenant-a" updates WorkstreamFlow "feature-delivery" to stages "plan,verify,ship" via the Control API
    Then reading WorkstreamFlow "feature-delivery" for tenant "tenant-a" returns stages "plan,verify,ship"
    When tenant "tenant-b" creates WorkstreamFlow "release-flow" with stages "draft,publish" via the Control API
    And tenant "tenant-a" has running workstream "ws-flow-a" on WorkstreamFlow "feature-delivery" at stage "plan" with pending gate "gate-flow-a"
    And tenant "tenant-b" has running workstream "ws-flow-b" on WorkstreamFlow "release-flow" at stage "draft" with pending gate "gate-flow-b"
    Then approving gate "gate-flow-a" as an MFA-verified approver in tenant "tenant-b" is rejected with HTTP 404
    When an MFA-verified approver in tenant "tenant-a" approves gate "gate-flow-a" via the Control API
    Then live workstream "ws-flow-a" in tenant "tenant-a" advances to stage "verify" with status "running" and queues an execution attempt
    And live workstream "ws-flow-b" in tenant "tenant-b" remains at stage "draft" with status "running" and 0 execution attempts
    And WorkstreamFlow "feature-delivery" owned by tenant "tenant-a" is strictly isolated from tenant "tenant-b"

  Scenario: Provider connections enforce org vs personal scope isolation across users and tenants
    When user "alice" in tenant "tenant-a" connects personal provider "personal-sub" with credential "secret-alice-a" via the Control API
    Then live provider catalog for user "alice" in tenant "tenant-a" reports "org-llm" available and "personal-sub" available
    And live provider catalog for user "bob" in tenant "tenant-a" reports "org-llm" available and "personal-sub" unavailable
    And live provider catalog for user "alice" in tenant "tenant-b" reports "org-llm" available and "personal-sub" unavailable
    And provider connections for user "alice" in tenant "tenant-b" are empty

  Scenario: Live egress LLM requests meter tokens and record tenant-scoped usage_records isolated from sibling tenants
    When tenant "tenant-a" creates a provider route for alias "metered" targeting provider "backend-a" model "model-a" via the Control API
    And tenant "tenant-a" executes a live metered egress LLM request for alias "metered"
    Then live egress metering for tenant "tenant-a" records positive tokens while tenant "tenant-b" remains at zero
    And querying metering usage via the Control API for tenant "tenant-a" includes model "model-a" with positive token counts
    And querying metering usage via the Control API for tenant "tenant-b" is strictly isolated from tenant "tenant-a"

  Scenario: ACP gateway provider routing and real circuit-breaker trips isolate across tenants
    When tenant "tenant-a" creates a provider route for alias "acp-smart" targeting provider "backend-a" model "model-a" via the Control API
    And tenant "tenant-b" creates a provider route for alias "acp-smart" targeting provider "backend-b" model "model-b" via the Control API
    Then live ACP gateway provider catalog for tenant "tenant-a" exposes tenant route "acp-smart" for model "model-a" and omits "model-b"
    And live ACP gateway provider catalog for tenant "tenant-b" exposes tenant route "acp-smart" for model "model-b" and omits "model-a"
    When a live ACP gateway session for tenant "tenant-a" on provider "org-llm" hits an upstream 429 quota error
    Then live ACP gateway status reports an open breaker for tenant "tenant-a" and no open breaker for tenant "tenant-b"
    And a subsequent live ACP gateway session for tenant "tenant-a" fast-fails with HTTP 503 while tenant "tenant-b" succeeds

  Scenario: Story approvals enforce RBAC approver role, MFA step-up, immutable approval_audit, and tenant isolation
    When tenant "tenant-a" creates story "S-AUTH-1" titled "Ship hardened auth" via the Control API
    Then approving story "S-AUTH-1" as a planner without approver role in tenant "tenant-a" is rejected with HTTP 403 and code "role_required"
    And approving story "S-AUTH-1" as an approver without MFA in tenant "tenant-a" is rejected with HTTP 403 and code "mfa_required"
    When an MFA-verified approver in tenant "tenant-a" approves story "S-AUTH-1" via the Control API
    Then story "S-AUTH-1" in tenant "tenant-a" has status "approved" and an immutable approval_audit entry
    And story "S-AUTH-1" owned by tenant "tenant-a" is strictly isolated from tenant "tenant-b"

  Scenario: Interactive sessions are strictly isolated across tenants on read, mutation, delete, and list
    When tenant "tenant-a" creates an interactive session via the Control API
    Then the interactive session owned by tenant "tenant-a" is strictly isolated from tenant "tenant-b"

  Scenario: Forge webhooks verify per-tenant HMAC secrets, persist forge_webhook_events, and reject cross-tenant signatures
    When a GitHub pull_request webhook for tenant "tenant-a" repository "acme/app-a" is signed with tenant "tenant-b" webhook secret
    Then the webhook request is rejected with HTTP 401
    When a GitHub pull_request webhook for tenant "tenant-a" repository "acme/app-a" is signed with tenant "tenant-a" webhook secret
    Then the webhook request is accepted with HTTP 202
    And tenant "tenant-a" has recorded webhook event and delivery while tenant "tenant-b" sees none
