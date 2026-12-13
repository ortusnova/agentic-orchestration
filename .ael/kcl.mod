[package]
name = "agentic_orchestration"
edition = "v0.13.3"
version = "0.1.0"

[dependencies]
ael = { path = ".gen/ael" }
packs = { path = ".gen/packs" }

[ael]
ignore = ["workbench/frontend/vite.config.ts"]
