package domain

import "testing"

func TestPersistedDomainEntitiesValidateFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		valid   interface{ Validate() error }
		invalid interface{ Validate() error }
	}{
		{
			name:    "Tenant",
			valid:   Tenant{ID: "acme", Slug: "acme", Name: "Acme Corp", Status: TenantStatusActive},
			invalid: Tenant{ID: "acme", Slug: "", Name: "Acme Corp"},
		},
		{
			name:    "TenantMembership",
			valid:   TenantMembership{Issuer: "https://idp.example", Subject: "sub-1", TenantID: "acme", Roles: []Role{RoleOperator}},
			invalid: TenantMembership{Issuer: "https://idp.example", Subject: "sub-1", TenantID: "acme", Roles: []Role{"bogus"}},
		},
		{
			name:    "Epic",
			valid:   Epic{ID: "epic-1", Title: "Core Epic", Source: StorySourceNative},
			invalid: Epic{ID: "epic-1", Title: ""},
		},
		{
			name:    "Story",
			valid:   Story{ID: "story-1", Title: "Ship feature", Source: StorySourceNative, Status: StoryStatusDraft},
			invalid: Story{ID: "story-1", Title: "Ship feature", Status: "invalid"},
		},
		{
			name:    "StoryDependency",
			valid:   StoryDependency{BlockerID: "story-1", BlockedID: "story-2", Kind: DependencyBlocks},
			invalid: StoryDependency{BlockerID: "story-1", BlockedID: "story-1", Kind: DependencyBlocks},
		},
		{
			name:    "ApprovalRecord",
			valid:   ApprovalRecord{StoryID: "story-1", Principal: "alice", Decision: DecisionApprove},
			invalid: ApprovalRecord{Principal: "alice", Decision: DecisionApprove},
		},
		{
			name:    "Session",
			valid:   Session{ID: "sess-1", Mode: SessionModeInteractive, Status: SessionStatusRunning},
			invalid: Session{ID: "sess-1", IdleTimeoutSeconds: -1},
		},
		{
			name:    "SessionGrant",
			valid:   SessionGrant{ID: "grant-1", SessionID: "sess-1", GrantKind: SessionGrantScope, Target: "repo/a"},
			invalid: SessionGrant{ID: "grant-1", SessionID: "sess-1", GrantKind: "bad", Target: "repo/a"},
		},
		{
			name:    "SessionEvent",
			valid:   SessionEvent{SessionID: "sess-1", EventType: "turn.completed"},
			invalid: SessionEvent{SessionID: "sess-1", EventType: ""},
		},
		{
			name:    "UserProviderConnection",
			valid:   UserProviderConnection{Principal: "alice", Provider: "anthropic", Status: ProviderConnectionConnected},
			invalid: UserProviderConnection{Principal: "alice", Provider: ""},
		},
		{
			name:    "Workstream",
			valid:   Workstream{ID: "ws-1", Status: WorkstreamStatusRunning},
			invalid: Workstream{ID: "ws-1", Status: "bogus"},
		},
		{
			name:    "ExecutionAttempt",
			valid:   ExecutionAttempt{ID: "att-1", AttemptNumber: 1, Status: ExecutionAttemptRunning},
			invalid: ExecutionAttempt{ID: "att-1", AttemptNumber: -1},
		},
		{
			name:    "Delivery",
			valid:   Delivery{Repository: "org/repo", ForgeKind: ForgeKindGitHub, Attribution: AttributionBranch, Source: DeliverySourceWebhook},
			invalid: Delivery{Repository: ""},
		},
		{
			name:    "AttentionItem",
			valid:   AttentionItem{ID: "att-1", Title: "Review PR", Kind: AttentionKindHITLGate, Status: AttentionStatusPending},
			invalid: AttentionItem{ID: "att-1", Title: ""},
		},
		{
			name:    "Escalation",
			valid:   Escalation{ID: "esc-1", Kind: AttentionKindEscalation, Status: AttentionStatusPending},
			invalid: Escalation{},
		},
		{
			name:    "Goal",
			valid:   Goal{ID: "goal-1", Title: "Reduce latency", Status: GoalStatusActive},
			invalid: Goal{ID: "goal-1", Title: ""},
		},
		{
			name:    "GateAudit",
			valid:   GateAudit{GateID: "gate-1", Decision: DecisionApprove},
			invalid: GateAudit{GateID: "gate-1", Decision: "bogus"},
		},
		{
			name:    "ForgeSyncState",
			valid:   ForgeSyncState{ForgeKind: ForgeKindGitHub, Repository: "org/repo"},
			invalid: ForgeSyncState{ForgeKind: "unknown", Repository: "org/repo"},
		},
		{
			name:    "ForgeWebhookEvent",
			valid:   ForgeWebhookEvent{ForgeKind: ForgeKindForgejo, DeliveryID: "deliv-1"},
			invalid: ForgeWebhookEvent{ForgeKind: ForgeKindForgejo, DeliveryID: ""},
		},
		{
			name:    "HITLApproval",
			valid:   HITLApproval{ID: "hitl-1", Status: HITLApprovalPending},
			invalid: HITLApproval{ID: "hitl-1", ChildSpawnDepth: -1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.valid.Validate(); err != nil {
				t.Fatalf("expected valid %s to pass Validate(), got: %v", tc.name, err)
			}
			if err := tc.invalid.Validate(); err == nil {
				t.Fatalf("expected invalid %s to fail Validate(), got nil", tc.name)
			}
		})
	}
}
