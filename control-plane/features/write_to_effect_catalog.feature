Feature: Write-to-Effect control-plane catalog wiring and multi-tenant isolation
  Every persisted tenant catalog or policy entity exposed through the Control API
  must alter live runtime behavior for the owning tenant without leaking into
  sibling tenants.

  Background:
    Given a real multi-tenant control plane with isolated tenants "tenant-a" and "tenant-b"

  Scenario: Repository registered via Control API drives live ForgeSync polling for that tenant only
    When tenant "tenant-a" creates project "core-a" via the Control API
    And tenant "tenant-a" registers repository "acme/app-a" in project "core-a" via the Control API
    And tenant "tenant-b" creates project "core-b" via the Control API
    And tenant "tenant-b" registers repository "beta/app-b" in project "core-b" via the Control API
    And ForgeSync runs a live tenant-catalog poll for tenant "tenant-a"
    Then ForgeSync polls repository "acme/app-a"
    And ForgeSync does not poll repository "beta/app-b"
    And listing projects via the Control API for tenant "tenant-a" includes "core-a"
    And listing projects via the Control API for tenant "tenant-b" does not include "core-a"

  Scenario: WorkClass overlay configured via Control API changes live policy evaluation for that tenant only
    When tenant "tenant-a" configures WorkClass "autonomous-feature" with extra protected path "secrets-a/**" via the Control API
    Then live WorkClass policy evaluation for tenant "tenant-a" blocks diff path "secrets-a/key.pem" on "autonomous-feature"
    And live WorkClass policy evaluation for tenant "tenant-b" allows diff path "secrets-a/key.pem" on "autonomous-feature"

  Scenario: Quota configured via Control API blocks live workstream spawn admission for that tenant only
    When tenant "tenant-a" sets an exhausted monthly quota of 42.5 USD via the Control API
    Then live workstream spawn admission for tenant "tenant-a" is blocked with reason "quota_window_exceeded"
    And live workstream spawn admission for tenant "tenant-b" is allowed

  Scenario: Provider route configured via Control API steers live egress LLM routing for that tenant only
    When tenant "tenant-a" creates a provider route for alias "smart" targeting provider "backend-a" model "model-a" via the Control API
    And tenant "tenant-b" creates a provider route for alias "smart" targeting provider "backend-b" model "model-b" via the Control API
    Then live egress LLM routing for alias "smart" by tenant "tenant-a" hits backend "backend-a" with model "model-a"
    And live egress LLM routing for alias "smart" by tenant "tenant-b" hits backend "backend-b" with model "model-b"
