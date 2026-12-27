Feature: Pre-HTTP superadmin platform tenant install and immutability
  Fresh databases start with zero seeded tenants and refuse HTTP startup
  fail-closed until `ao-control install` provisions the sole immutable
  is_platform_admin=true superadmin platform tenant in-process via core services.

  Scenario: Unbootstrapped database fails closed until ao-control install runs in-process
    Given a fresh unbootstrapped control-plane database
    Then verifying control-plane bootstrap fails closed
    When I run in-process ao-control install for platform tenant "platform" with admin issuer "https://idp.example.test" and subject "root-admin"
    Then verifying control-plane bootstrap succeeds with platform admin tenant "platform"
    And running in-process ao-control install again for tenant "platform-2" fails with conflict
