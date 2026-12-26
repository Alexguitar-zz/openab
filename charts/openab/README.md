# openab Helm Chart

This chart deploys one or more OpenAB agents on Kubernetes.

## Common Values

This page highlights commonly used values and deployment patterns. For the complete list of supported options and defaults, run `helm show values openab/openab` or inspect [`values.yaml`](values.yaml).

### Release naming

| Value | Description | Default |
|-------|-------------|---------|
| `nameOverride` | Override the chart name portion used in generated resource names. For per-agent resource names, use `agents.<name>.nameOverride`. | `""` |
| `fullnameOverride` | Override the full generated release name for chart resources. Useful when deploying multiple instances with predictable names. | `""` |
| `serviceAccountName` | Chart-global ServiceAccount name attached to every agent pod that doesn't define its own. Empty = cluster `default` SA. Per-agent `agents.<name>.serviceAccountName` fully overrides this. Chart references an existing SA only — does not create one. Required for workload identity and pod-level RBAC. | `""` |
| `imagePullSecrets` | Chart-global image pull secrets attached to every agent pod that doesn't define its own. Per-agent `agents.<name>.imagePullSecrets` fully overrides this. | `[]` |

### Agent values

Each agent lives under `agents.<name>`. Chart v0.10+ separates **runtime config**
from **Kubernetes wiring**:

- Runtime `config.toml` content must be supplied with `configToml` or `configUrl`.
- Adapter behavior keys (`allowed_channels`, `allow_bot_messages`,
  `trusted_bot_ids`, `allow_user_messages`, bot-turn settings, pool, reactions,
  STT behavior, cron, hooks, etc.) belong inside `configToml` in snake_case.
- The small set of camelCase adapter values below is only used by the chart to
  inject secrets/environment variables. It is not serialized into `config.toml`.

| Value | Description | Default |
|-------|-------------|---------|
| `configToml` | Verbatim `config.toml` content mounted into the pod. Required unless `configUrl` is set. Prefer `--set-file agents.<name>.configToml=./config.toml` for real files. | `""` |
| `configUrl` | Remote config URL passed to `openab run -c`; skips the ConfigMap mount. Required unless `configToml` is set. | `""` |
| `agentsMd` | Contents of `AGENTS.md` mounted into the working directory (not used with `configUrl`). | `""` |
| `discord.enabled` | Enables chart-side Discord token env wiring. The `[discord]` adapter itself must still be configured in `configToml`. | `true` |
| `discord.botToken` | Discord bot token used to create/mount the `discord-bot-token` secret key. Prefer external secret management for production. | `""` |
| `slack.enabled` | Enables chart-side Slack token env wiring. The `[slack]` adapter itself must still be configured in `configToml`. | `false` |
| `slack.botToken` | Slack Bot User OAuth token. | `""` |
| `slack.appToken` | Slack App-Level token for Socket Mode. | `""` |
| `slack.existingSecret` | Existing Secret containing `slack-bot-token` and `slack-app-token`; when set, inline Slack tokens are ignored. | `""` |
| `stt.enabled` | Enables chart-side STT API-key env wiring. STT behavior belongs in `[stt]` inside `configToml`. | `false` |
| `stt.apiKey` | API key injected as `STT_API_KEY`. | `""` |
| `gateway.enabled` | Enables chart-side gateway token env wiring and, when `deploy=true`, the gateway Deployment/Service. Gateway adapter behavior belongs in `configToml`. | `false` |
| `gateway.deploy` | Deploy the gateway Deployment and Service. | `true` |
| `gateway.serviceAccountName` | Existing ServiceAccount attached to the gateway pod. Empty preserves the Kubernetes default identity and does not inherit per-agent or chart-global values. | `""` |
| `secretEnv` | Additional `{name, secretName, secretKey}` env injections, typically for API keys referenced as `${VAR}` in `configToml`. | `[]` |
| `image` | Optional per-agent image override. Empty auto-resolves to `ghcr.io/openabdev/openab:<appVersion>-<agent>`. | `""` |
| `nameOverride` | Override this agent's generated resource name. | `""` |
| `workingDir` | Working directory and HOME inside the container. | `"/home/agent"` |
| `env` | Inline environment variables passed to the OpenAB process. | `{}` |
| `envFrom` | Additional environment sources from existing Secrets or ConfigMaps. | `[]` |
| `persistence.enabled` | Enable persistent storage for auth and settings. | `true` |
| `persistence.existingClaim` | Reuse an existing PVC instead of creating one. | `""` |
| `serviceAccountName` | Per-agent ServiceAccount name; fully overrides chart-global `serviceAccountName`. | `""` |
| `imagePullSecrets` | Per-agent image pull secrets; fully overrides chart-global `imagePullSecrets`. | `[]` |
| `extraInitContainers` | Additional init containers for the agent pod. | `[]` |
| `extraContainers` | Additional sidecar containers for the agent pod. | `[]` |
| `extraVolumeMounts` | Additional volume mounts for the main agent container. | `[]` |
| `extraVolumes` | Additional volumes for the agent pod. | `[]` |

The chart intentionally fails fast when bot-turn keys such as `maxBotTurns`,
`botTurnAccounting`, or their snake_case spellings are placed under
`agents.<name>.discord` or `agents.<name>.slack`: those keys would be dead.
Write `max_bot_turns`, `bot_turn_accounting`, and `max_bot_admissions_per_hour`
inside `configToml` instead.

## Examples

### Override generated names

```bash
helm install prod openab/openab \
  --set fullnameOverride=my-openab \
  --set-literal agents.kiro.discord.botToken="$DISCORD_BOT_TOKEN" \
  --set-file agents.kiro.configToml=./config.toml
```

This makes generated resource names use `my-openab` (for example `my-openab-kiro`) instead of the default `prod-openab`.

### Load credentials with `envFrom`

```yaml
agents:
  kiro:
    envFrom:
      - secretRef:
          name: openab-agent-secrets
      - configMapRef:
          name: openab-agent-config
```

This is useful for credentials such as `GH_TOKEN` without storing them directly in Helm values.

### Provide `AGENTS.md` with `--set-file`

```bash
helm install openab openab/openab \
  --set-literal agents.kiro.discord.botToken="$DISCORD_BOT_TOKEN" \
  --set-file agents.kiro.configToml=./config.toml \
  --set-file agents.kiro.agentsMd=./AGENTS.md
```

### Provide `config.toml` as-is with `--set-file`

`configToml` accepts a raw TOML string, which can be pasted inline into `values.yaml`
or loaded verbatim from a standalone file. Keeping `config.toml` as a real file gives
you full IDE syntax highlighting and TOML schema validation, instead of an indented
YAML block scalar:

```bash
helm upgrade openab openab/openab \
  --set-file agents.kiro.configToml=./config.toml
```

See [`docs/migrate-to-configtoml.md`](../../docs/migrate-to-configtoml.md) for a full before/after guide, and
[`docs/adr/configurl-over-helm-rendering.md`](../../docs/adr/configurl-over-helm-rendering.md) for when to prefer `configUrl` instead
(platform-agnostic — works identically on Kubernetes, ECS, Zeabur, and AgentCore).

### Discord ID precision warning

Discord channel/user/role IDs belong in `configToml` as TOML strings. If you
still pass any numeric-looking value through Helm itself, use `--set-string`,
not `--set`; otherwise Helm may coerce it into a number and lose precision.
