// Package domain defines the canonical control-plane domain types, RBAC
// authorization rules, and state-transition invariants for ao-control.
//
// This package is strictly decoupled from SQL storage (api_store) and wire
// transports (api_http, MCP, WebSocket): it must never import database/sql,
// SQL drivers, net/http, or encoding/json.
package domain
