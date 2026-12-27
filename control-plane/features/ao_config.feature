Feature: Declarative XDG ao CLI configuration
  The ao workstation CLI reads installation defaults from $XDG_CONFIG_HOME/ao/config.yml
  with zero infrastructure-repo coupling and strict flag > env > config.yml precedence.

  Scenario: ao resolves control_plane_url, tenant, and derived telemetry proxy URL from config.yml with zero flags
    Given an XDG ao config.yml with control_plane_url "https://ao.example.test", tenant "acme", and telemetry listen "127.0.0.1:4399"
    When I run "ao --json config show" with no URL or tenant flags
    Then the resolved ao config has control_plane_url "https://ao.example.test"
    And the resolved ao config has tenant "acme"
    And the resolved ao config has telemetry proxy_url "http://127.0.0.1:4399"

  Scenario: Environment variables and CLI flags override declarative config.yml defaults
    Given an XDG ao config.yml with control_plane_url "https://from-file.example.test", tenant "file-tenant", and telemetry listen "127.0.0.1:4318"
    When I run "ao --json config show" with env AO_URL="https://from-env.example.test"
    Then the resolved ao config has control_plane_url "https://from-env.example.test"
    When I run "ao --json --url https://from-flag.example.test config show" with env AO_URL="https://from-env.example.test"
    Then the resolved ao config has control_plane_url "https://from-flag.example.test"
