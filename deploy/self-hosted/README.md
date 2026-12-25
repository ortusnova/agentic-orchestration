# Self-Hosted Single-Box Reference Kit (`ao-control --role=all`)

Zero-cluster, single-host deployment kit running the unified `ao-control --role=all` modular monolith backed by local SQLite and unmodified upstream `nono` (`v0.84.0`) as the isolated Credential Proxy, plus reference configurations for an external Pomerium OIDC / forward-auth & remote-worker mTLS perimeter.

## Architecture

```text
  Human Browser / `ao` CLI / Remote Workers
                     │
                     ▼ (OIDC / Forward-Auth / mTLS)
             Pomerium (pomerium.yaml)
                     │
                     ▼ (loopback :8793 / :7691 / :7692)
         ao-control --role=all (SQLite)
                     │ (internal egress-net only)
                     ▼
        nono v0.84.0 (Credential Proxy :7690)
```

- **`ao-control --role=all`** runs Control API + embedded Svelte SPA (`:8793`), attempt-token Egress + LLM metering gate (`:7691`), and ACP provider gateway (`:7692`) in a single non-root container (`10001:10001`, `read_only: true`) with local SQLite (`/var/lib/ao-control/ao.db`).
- **`nono`** runs on a strictly internal Docker/Podman network (`egress-internal`, `internal: true` from host exposure) with zero published host ports so Sandboxes and Workers can never bypass `ao-control`'s egress gate.

## Quickstart

1. Generate local secrets (never committed to Git):

   ```bash
   mkdir -p secrets data
   chmod 700 secrets
   openssl rand -hex 32 > secrets/control-token
   openssl rand -hex 32 > secrets/session-secret
   openssl rand -hex 32 > secrets/nono-pass
   # Optional local dev password hash (scrypt) or configure OIDC env vars below:
   chmod 600 secrets/*
   ```

2. Generate a local CA keypair for `nono` TLS interception:

   ```bash
   openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:prime256v1 -out secrets/ca.key
   openssl req -x509 -new -nodes -key secrets/ca.key -sha256 -days 365 \
     -subj "/CN=ao-self-hosted-ca" \
     -addext "basicConstraints=critical,CA:TRUE" \
     -addext "keyUsage=critical,keyCertSign,cRLSign" \
     -out secrets/ca.crt
   chmod 600 secrets/ca.key
   ```

3. Build the `ao-control` image from the repository root and launch:

   ```bash
   make -C control-plane images IMAGES=ao-control TAG=local
   cd deploy/self-hosted
   AO_OIDC_ISSUER="https://idp.example.com/application/o/ao/" \
   AO_OIDC_CLIENT_ID="ao-workbench" \
   AO_OIDC_CLIENT_SECRET="replace-me" \
   CP_EGRESS_ANTHROPIC="sk-ant-replace-me" \
   docker compose up -d
   ```

4. Verify health and sign in:

   ```bash
   curl -fsS http://127.0.0.1:8793/readyz
   export AO_URL="http://127.0.0.1:8793"
   ao login
   ```

## External Perimeter (Pomerium OIDC + Remote-Worker mTLS)

See [`pomerium.yaml`](pomerium.yaml) for a reference reverse-proxy configuration that:

- Enforces OIDC SSO + MFA for browser and CLI traffic to `ao.example.com` and forwards verified identity headers (`X-authentik-*` / `X-Pomerium-*`) strictly from a trusted proxy CIDR (`-trust-proxy-headers -trusted-proxy-cidrs=127.0.0.1/32`).
- Terminates remote-worker client-certificate mTLS on `workers.ao.example.com` for `/v1/events/intake`, `/api/v1/telemetry/otlp/v1/traces`, and `/api/v1/bundles/*` so remote workers never connect directly to internal observability collectors or databases.
