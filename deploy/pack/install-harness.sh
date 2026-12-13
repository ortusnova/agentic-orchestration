#!/bin/sh
# Installs the stage-0 agent harness in a pack build, for the user the
# pack's agent runs as: Claude Code behind ACP, the agent-acp launcher and its
# usage command agent-usage, opencode's usage plugin, both
# harnesses' policy files, and opencode's plugins. Shared by the stage-0 pack (agent.Dockerfile,
# as root) and the homelab pack (homelab-pack/Dockerfile, as builder), so the
# harness and its pin live in one place. It also gives git a credential
# helper for GitHub (git-credential-sortie-github).
#
#   install-harness.sh USER HOME
#
# The token is a credential binding's placeholder (CLAUDE_CODE_OAUTH_TOKEN),
# never in the image. Policy only: the VM is the sandbox, so neither harness
# asks before it acts.
set -eu
user=$1 home=$2
group=$(id -g "$user")
dir=$(dirname "$0")
npm install -g --no-fund --no-audit @agentclientprotocol/claude-agent-acp@0.99.1
command -v claude-agent-acp
install -m 0755 "$dir/agent-acp" "$dir/agent-usage" /usr/local/bin/
# Git over HTTPS to GitHub: one placeholder per owner the job is granted,
# which the egress gate replaces with that owner's token (spec store
# job-scoped-github-tokens, design D6). System-wide, for any user.
install -m 0755 "$dir/git-credential-sortie-github" /usr/local/bin/
install -m 0644 "$dir/gitconfig-github" /etc/sortie-github.gitconfig
printf '[include]\n\tpath = /etc/sortie-github.gitconfig\n' >> /etc/gitconfig
install -d -o "$user" -g "$group" "$home/.claude" "$home/.config" "$home/.config/opencode" "$home/.config/opencode/plugins"
install -m 0644 -o "$user" -g "$group" "$dir/claude-settings.json" "$home/.claude/settings.json"
install -m 0644 -o "$user" -g "$group" "$dir/opencode.json" "$home/.config/opencode/opencode.json"
# The run's token usage, for agent-usage: opencode loads every plugin in this directory.
install -m 0644 -o "$user" -g "$group" "$dir/sortie-usage.js" "$home/.config/opencode/plugins/sortie-usage.js"
"$dir/install-opencode-plugins.sh" "$user" "$home" "$home/.config/opencode/opencode.json"
agent-acp --which
