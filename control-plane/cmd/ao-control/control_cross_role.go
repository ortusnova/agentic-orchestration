package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/acpgateway"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	apihttp "github.com/ortusnova/agentic-orchestration/control-plane/internal/api/http"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/egress"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/romcp"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/workstream"
)

func buildCrossRoleClients(
	cfg Config,
	st *store.Store,
	resolvedControlToken string,
	egressGate *egress.Gate,
	acpGW *acpgateway.Gateway,
) (
	apihttp.EgressUsageClient,
	apihttp.ACPStatusClient,
	apihttp.ACPGatewayClient,
	workstream.BudgetProvider,
	romcp.EgressUsageProvider,
	romcp.TenantEgressUsageProvider,
	error,
) {
	var (
		egClient           apihttp.EgressUsageClient
		acpStatus          apihttp.ACPStatusClient
		acpGWClient        apihttp.ACPGatewayClient
		budgetProv         workstream.BudgetProvider
		roEgressProv       romcp.EgressUsageProvider
		roTenantEgressProv romcp.TenantEgressUsageProvider
	)

	if egressGate != nil {
		egClient = &inProcessEgressClient{
			gate: egressGate,
		}
		budgetProv = &inProcessBudgetProvider{
			gate:  egressGate,
			store: st,
		}
		roTenantEgressProv = func(_ context.Context, tenantID, job, workstreamID string) (any, error) {
			return egressGate.UsageSnapshotForTenant(tenantID, job, workstreamID), nil
		}
		roEgressProv = func(ctx context.Context, job, workstreamID string) (any, error) {
			tid := strings.TrimSpace(romcp.TenantIDFromContext(ctx))
			return egressGate.UsageSnapshotForTenant(tid, job, workstreamID), nil
		}
	} else if strings.TrimSpace(cfg.SplitEgressURL) != "" {
		tok := resolvedControlToken
		if strings.TrimSpace(cfg.SplitEgressTokenFile) != "" {
			s, err := readTrimmedSecret(cfg.SplitEgressTokenFile)
			if err != nil {
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("read egress token file: %w", err)
			}
			tok = s
		}
		hc, err := apihttp.NewHTTPEgressUsageClient(cfg.SplitEgressURL, tok, nil)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("split egress client: %w", err)
		}
		egClient = hc
		budgetProv = &httpBudgetProvider{
			baseURL: cfg.SplitEgressURL,
			token:   tok,
			store:   st,
		}
		roTenantEgressProv = func(ctx context.Context, tenantID, job, workstreamID string) (any, error) {
			return hc.Usage(apihttp.ContextWithTenantID(ctx, domain.TenantID(tenantID)), job, workstreamID)
		}
		roEgressProv = func(ctx context.Context, job, workstreamID string) (any, error) {
			tid := strings.TrimSpace(romcp.TenantIDFromContext(ctx))
			if tid != "" {
				ctx = apihttp.ContextWithTenantID(ctx, domain.TenantID(tid))
			}
			return hc.Usage(ctx, job, workstreamID)
		}
	} else if st != nil {
		budgetProv = &inProcessBudgetProvider{
			store: st,
		}
	}

	if acpGW != nil {
		inProc := &inProcessACPClient{gw: acpGW, controlToken: resolvedControlToken}
		acpStatus = inProc
		acpGWClient = inProc
	} else if strings.TrimSpace(cfg.SplitACPURL) != "" {
		tok := resolvedControlToken
		if strings.TrimSpace(cfg.SplitACPTokenFile) != "" {
			s, err := readTrimmedSecret(cfg.SplitACPTokenFile)
			if err != nil {
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("read acp token file: %w", err)
			}
			tok = s
		}
		stClient, err := apihttp.NewHTTPACPStatusClient(cfg.SplitACPURL, tok, nil)
		if err != nil {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("split acp status client: %w", err)
		}
		gwClient, err := apihttp.NewHTTPACPGatewayClient(apihttp.HTTPACPGatewayConfig{
			BaseURL:      cfg.SplitACPURL,
			ControlToken: tok,
		})
		if err != nil {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("split acp gateway client: %w", err)
		}
		acpStatus = stClient
		acpGWClient = gwClient
	}

	return egClient, acpStatus, acpGWClient, budgetProv, roEgressProv, roTenantEgressProv, nil
}

type inProcessResponseRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newInProcessResponseRecorder() *inProcessResponseRecorder {
	return &inProcessResponseRecorder{
		header: make(http.Header),
		status: http.StatusOK,
	}
}

func (r *inProcessResponseRecorder) Header() http.Header         { return r.header }
func (r *inProcessResponseRecorder) WriteHeader(code int)        { r.status = code }
func (r *inProcessResponseRecorder) Write(p []byte) (int, error) { return r.body.Write(p) }

func buildHatchetReader(cfg Config) (apihttp.HatchetReader, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" || strings.TrimSpace(cfg.HatchetTenant) == "" {
		return nil, nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken.Expose())
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return newHTTPHatchetReader(cfg.HatchetURL, cfg.HatchetTenant, tok), nil
}

func buildRemoteTaskDispatcher(cfg Config) (apihttp.TaskDispatcher, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" || strings.TrimSpace(cfg.HatchetTenant) == "" {
		return nil, nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken.Expose())
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return newHTTPHatchetTaskDispatcher(cfg.HatchetURL, cfg.HatchetTenant, tok), nil
}

func buildHatchetLeaseClient(cfg Config) (apihttp.HatchetLeaseClient, error) {
	if strings.TrimSpace(cfg.HatchetURL) == "" {
		return apihttp.NewLocalHatchetLeaseClient(), nil
	}
	tok := strings.TrimSpace(cfg.HatchetToken.Expose())
	if tok == "" && strings.TrimSpace(cfg.HatchetTokenFile) != "" {
		s, err := readTrimmedSecret(cfg.HatchetTokenFile)
		if err != nil {
			return nil, fmt.Errorf("read hatchet token file: %w", err)
		}
		tok = s
	}
	return apihttp.NewHTTPHatchetLeaseClient(apihttp.HTTPHatchetLeaseConfig{
		BaseURL:   cfg.HatchetURL,
		Tenant:    cfg.HatchetTenant,
		Token:     tok,
		DeployEnv: cfg.DeployEnv,
	})
}
