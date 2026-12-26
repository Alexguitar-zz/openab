# Multi-Agent Setup

You can run multiple agents in a single Helm release. Each agent key in the `agents` map creates its own Deployment, ConfigMap, Secret, and PVC.

## Example: Kiro + Claude Code

```bash
cat > config-kiro.toml <<'EOF'
[discord]
bot_token = "${DISCORD_BOT_TOKEN}"
allowed_channels = ["KIRO_CHANNEL_ID"]

[agent]
command = "kiro-cli"
args = ["acp", "--trust-all-tools"]
working_dir = "/home/agent"
EOF

cat > config-claude.toml <<'EOF'
[discord]
bot_token = "${DISCORD_BOT_TOKEN}"
allowed_channels = ["CLAUDE_CHANNEL_ID"]

[agent]
command = "claude-agent-acp"
args = []
working_dir = "/home/node"
EOF

helm install openab openab/openab \
  --set-file agents.kiro.configToml=./config-kiro.toml \
  --set-literal agents.kiro.discord.botToken="$KIRO_BOT_TOKEN" \
  --set-file agents.claude.configToml=./config-claude.toml \
  --set-literal agents.claude.discord.botToken="$CLAUDE_BOT_TOKEN" \
  --set agents.claude.command=claude-agent-acp \
  --set agents.claude.workingDir=/home/node
```

## How It Works

- Each `agents.<name>` entry creates an independent set of Kubernetes resources (Deployment, ConfigMap, Secret, PVC)
- Each agent gets its own Discord bot token and allowed channels
- Agents run in separate pods and don't share state
- Set `agents.<name>.enabled: false` to skip creating resources for an agent

## Example: All Four Agents

Create one config file per agent, using the same shape as the two-agent example above:

- `config-kiro.toml` — `command = "kiro-cli"`, `args = ["acp", "--trust-all-tools"]`, `working_dir = "/home/agent"`
- `config-claude.toml` — `command = "claude-agent-acp"`, `args = []`, `working_dir = "/home/node"`
- `config-codex.toml` — `command = "codex-acp"`, `working_dir = "/home/node"`
- `config-gemini.toml` — `command = "gemini"`, `args = ["--acp"]`, `working_dir = "/home/node"`

Each file contains its own `[discord]` section with `bot_token = "${DISCORD_BOT_TOKEN}"` and that agent's `allowed_channels`. Then deploy:

```bash
helm install openab openab/openab \
  --set-file agents.kiro.configToml=./config-kiro.toml \
  --set-literal agents.kiro.discord.botToken="$KIRO_BOT_TOKEN" \
  --set-file agents.claude.configToml=./config-claude.toml \
  --set-literal agents.claude.discord.botToken="$CLAUDE_BOT_TOKEN" \
  --set agents.claude.command=claude-agent-acp \
  --set agents.claude.workingDir=/home/node \
  --set-file agents.codex.configToml=./config-codex.toml \
  --set-literal agents.codex.discord.botToken="$CODEX_BOT_TOKEN" \
  --set agents.codex.command=codex-acp \
  --set agents.codex.workingDir=/home/node \
  --set-file agents.gemini.configToml=./config-gemini.toml \
  --set-literal agents.gemini.discord.botToken="$GEMINI_BOT_TOKEN" \
  --set agents.gemini.command=gemini \
  --set agents.gemini.workingDir=/home/node
```

`agents.<name>.command` is chart-notes metadata only. Runtime commands, args, channel allowlists, pool sizing, and bot-turn policy belong in the corresponding `configToml` file.

See individual agent docs for authentication steps:
- [Kiro CLI](kiro.md)
- [Claude Code](claude-code.md)
- [Codex](codex.md)
- [Kimi Code CLI](kimi.md)
- [Gemini](gemini.md)

## Bot-to-Bot Communication

> 📖 Full config options: [docs/config-reference.md](config-reference.md)

By default, each agent ignores messages from other bots. To enable multi-agent collaboration in the same channel (e.g. a code review bot handing off to a deploy bot), configure `allow_bot_messages` in each agent's `config.toml`:

```toml
[discord]
allow_bot_messages = "mentions"  # recommended
```

### Modes

| Value | Behavior | Loop risk |
|---|---|---|
| `"off"` (default) | Ignore all bot messages | None |
| `"mentions"` | Only respond to bot messages that @mention this bot | Very low — bots must explicitly @mention each other |
| `"all"` | Respond to all bot messages | Mitigated by the configurable soft cap and compiled-in 1000-turn hard cap |

### Which mode should I use?

**`"mentions"` is recommended for most setups.** It enables collaboration while acting as a natural loop breaker — Bot A only processes Bot B's message if Bot B explicitly @mentions Bot A. Two bots won't accidentally ping-pong.

Use `"all"` only when bots need to react to each other's messages without explicit mentions (e.g. monitoring bots). Loop protection comes from `max_bot_turns` (default 100) plus the compiled-in hard cap of 1000 consecutive bot turns; with opt-in admissions accounting, `max_bot_turns` instead caps consecutive no-progress model admissions.

> **💡 User messages in multi-bot threads:** The default `allow_user_messages = "multibot-mentions"` already handles the user→bot side — once multiple bots are in a thread, users must @mention the specific bot they want to respond. No extra config needed.

### Example: Code Review → Deploy handoff

```
┌──────────────────────────────────────────────────────────┐
│ Discord Channel #dev                                     │
│                                                          │
│  👤 User: "Review this PR and deploy if it looks good"   │
│       │                                                  │
│       ▼                                                  │
│  🤖 Kiro (allow_bot_messages = "off"):                   │
│       "LGTM — tests pass, no security issues.            │
│        @DeployBot please deploy to staging."             │
│       │                                                  │
│       ▼                                                  │
│  🤖 Deploy Bot (allow_bot_messages = "mentions"):        │
│       "Deploying to staging... ✅ Done."                  │
└──────────────────────────────────────────────────────────┘
```

Note: the review bot doesn't need `allow_bot_messages` enabled — only the bot that needs to *receive* bot messages does.

### Helm values

Chart v0.10+ does not render adapter behavior fields such as `allowBotMessages`
from Helm values. Put them in `configToml` using the same snake_case keys as
`config.toml`:

```yaml
agents:
  kiro:
    secretEnv:
      - name: KIRO_BOT_TOKEN
        secretName: discord-tokens
        secretKey: kiro-bot-token
    configToml: |
      [discord]
      bot_token = "${KIRO_BOT_TOKEN}"
      allow_bot_messages = "off"

      [agent]
      command = "kiro-cli"

  deploy:
    secretEnv:
      - name: DEPLOY_BOT_TOKEN
        secretName: discord-tokens
        secretKey: deploy-bot-token
    configToml: |
      [discord]
      bot_token = "${DEPLOY_BOT_TOKEN}"
      allow_bot_messages = "mentions"

      [agent]
      command = "deploy-bot-acp"
```

### Safety

- The bot's own messages are **always** ignored, regardless of setting
- `"mentions"` mode is a natural loop breaker — no rate limiter needed
- `"all"` mode is bounded by `max_bot_turns` (default 100) and the compiled-in 1000 consecutive bot-turn hard cap
- Channel and user allowlists still apply to bot messages
- `trusted_bot_ids` further restricts which bots are allowed through

### Restricting to specific bots

If you only want to accept messages from specific bots (e.g. your own deploy bot), add their Discord user IDs:

```toml
[discord]
allow_bot_messages = "mentions"
trusted_bot_ids = ["123456789012345678"]  # only this bot's messages pass through
```

When `trusted_bot_ids` is empty (default), any bot can pass through (subject to the mode check). When set, only listed bots are accepted — all others are silently ignored.
