[package]
name = "agentic_orchestration"
edition = "v0.13.3"
version = "0.1.0"

[dependencies]
ael = { path = ".gen/ael" }
packs = { path = ".gen/packs" }
onto = { path = ".vendor/kernel" }
arch_packs = { path = ".vendor/packs" }

[ael]
packs = ["security"]
ignore = ["workbench/frontend/vite.config.ts"]
track_assets = [
    "**/*.sql",
    "**/*.svelte",
    "**/*.sh",
    "**/Dockerfile",
    "**/*.Dockerfile",
    "**/Makefile",
    "deploy/**",
    "control-plane/images/**",
    "pkg/workclass/presets/*.json",
    ".opengrep/**",
    "**/*.feature",
]
