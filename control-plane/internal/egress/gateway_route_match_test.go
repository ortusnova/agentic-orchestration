package egress

import (
	"context"
	"log/slog"
	"testing"
)

func TestResolveTenantGatewayAliasMatchesUpstreamModelID(t *testing.T) {
	t.Parallel()

	gwCfg, err := ParseLLMGatewayConfig([]byte(`{
		"backends": {
			"deepinfra": {
				"base_url": "https://api.deepinfra.com/v1/openai",
				"protocol": "openai-chat",
				"transport": "direct",
				"billing_mode": "api"
			}
		},
		"aliases": {
			"default": [{"backend": "deepinfra", "model": "deepseek-ai/DeepSeek-V4.1-Flash-1214"}]
		}
	}`))
	if err != nil {
		t.Fatalf("ParseLLMGatewayConfig: %v", err)
	}

	routes := []TenantProviderRoute{
		{
			Alias:       "build",
			Provider:    "deepinfra",
			Model:       "deepseek-ai/DeepSeek-V4.1-Flash-1214",
			BillingMode: "api",
			Priority:    10,
			Enabled:     true,
		},
	}
	g := &Gate{
		cfg: Config{
			LLMGateway: gwCfg,
			ProviderRouteLookupFunc: func(_ context.Context, tenantID, alias string) ([]TenantProviderRoute, error) {
				if tenantID != "ortus-nova" {
					return nil, nil
				}
				if alias == "" {
					return routes, nil
				}
				var out []TenantProviderRoute
				for _, r := range routes {
					if r.Alias == alias {
						out = append(out, r)
					}
				}
				return out, nil
			},
		},
		log: slog.New(slog.DiscardHandler),
	}

	for _, reqModel := range []string{
		"build",
		"deepseek-ai/DeepSeek-V4.1-Flash-1214",
		"deepinfra/deepseek-ai/DeepSeek-V4.1-Flash-1214",
	} {
		_, tgt, ok, err := g.resolveTenantGatewayAlias(context.Background(), "ortus-nova", reqModel)
		if err != nil || !ok || tgt == nil {
			t.Fatalf("model %q: expected resolved target, got ok=%v tgt=%v err=%v", reqModel, ok, tgt, err)
		}
		if tgt.Backend != "deepinfra" || tgt.Model != "deepseek-ai/DeepSeek-V4.1-Flash-1214" {
			t.Fatalf("model %q: unexpected target %+v", reqModel, tgt)
		}
	}

	// Unconfigured model and other tenant remain fail-closed.
	if _, _, ok, err := g.resolveTenantGatewayAlias(context.Background(), "ortus-nova", "unconfigured-model"); err != nil || ok {
		t.Fatalf("expected unconfigured model rejected, got ok=%v err=%v", ok, err)
	}
	if _, _, ok, err := g.resolveTenantGatewayAlias(context.Background(), "other-tenant", "deepseek-ai/DeepSeek-V4.1-Flash-1214"); err != nil || ok {
		t.Fatalf("expected cross-tenant model rejected, got ok=%v err=%v", ok, err)
	}
}
