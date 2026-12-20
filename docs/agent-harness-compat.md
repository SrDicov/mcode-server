# Auditoría de compatibilidad de M-Code-Server con harnesses y TUI/GUI

Fecha: 2026-12-18.
Nota (2026-12-20): el contrato de `mcode-http` se actualizó a OpenCode **2.6.6** (`OPENCODE_COMPAT_VERSION = "2.6.6"`, ver `docs/opencode-compat.md` §0, incluido TIER 1 de GETs reales/vacíos honestos y 501 con `hint`); las referencias a 2.5.1 en este documento corresponden a la auditoría original del 2026-12-18.
Alcance: `mcode-server` (solo lectura sobre el código) frente a OpenCode 2.5.1, Pi, Fx 0.0.20, Claude Code, Antigravity y DeepSeek Harness (DSH).
Estado: **auditoría de solo lectura; no se ha modificado código Rust ni configuración**. El árbol de trabajo ya tenía 9 archivos modificados antes de esta auditoría y no se han tocado: `crates/mcode-core/MCD_SCHEMA.md`, `crates/mcode-core/src/mcd.rs`, `crates/mcode-core/src/model_caps.rs`, `crates/mcode-daemon/src/config.rs`, `crates/mcode-daemon/src/discover.rs`, `crates/mcode-daemon/src/reactor.rs`, `crates/mcode-http/src/main.rs`, `crates/mcode-http/src/types.rs`, `crates/mcode-http/tests/http.rs`.

Baseline: commit `88850aa` (`git log --oneline -1`). No se ha ejecutado `cargo test` en esta fase porque no se tocó código; los gates aplicables a la implementación futura están en el plan (§7).

Cada afirmación lleva fuente: `archivo:línea` local o URL de documentación. Cuando no hay documentación, se indica explícitamente.

---

## 1. Resumen ejecutivo

1. **Solo OpenCode tiene una superficie que `mcode` puede suplantar hoy**: HTTP REST + SSE bajo `/api/*` (v2) y `/...` (v1), implementada parcialmente por `mcode-http` (`docs/opencode-compat.md:7-45`, `crates/mcode-http/src/main.rs:1422-1999`).
2. **Pi, Fx, Claude Code, Antigravity y DeepSeek Harness son harnesses completos, no clientes de un backend OpenCode**. Ninguno consume la API HTTP de OpenCode en su documentación consultada; cada uno tiene su propio protocolo/entorno:
   - Pi: CLI/TUI + `--mode json`/`--mode rpc` (JSONL) + SDK Node/Bun (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/rpc.md`, `sdk.md`, `cli.md`).
   - Fx: binario Zig con `fx ask --json/--stream-events`, servidor ACP stdio `fx acp`, libfx embebido (`https://fx.sh/docs/using-fx/acp.md`, `fx-ask.md`; `/mnt/disk-c/Proyectos/fx/src/acp/server.zig:116-138`).
   - Claude Code: CLI/TUI + `-p` headless con `--output-format`/`stream-json` + Agent SDK + IDE/desktop/web/Remote Control (`https://code.claude.com/docs/en/headless.md`, `sessions.md`, `agent-sdk/overview.md`).
   - Antigravity: App/IDE/CLI + SDK Python `google-antigravity` + servidor ACP `agy acp` (`https://antigravity.google/docs/ide/extensions/acp.md`, `sdk/overview.md`, `cli/headless.md`).
   - DSH: CLI/TUI/Web/Desktop con perfiles `web|headless|acp|sdk|...`; servidor ACP `dsh acp`; SDK JSON-RPC 2.0 NDJSON; Web UI con Typert RPC + WebSocket `/api/remote.mux` en puerto 3080, no API OpenCode (`/mnt/disk-c/Proyectos/deepseek-harness/packages/util/official-bundles/README.md:31`, `packages/acp/acp/README.md:12,64-84`, `packages/sdk/protocol/README.md:12,34-57`, `docs/api-gateway.md:5,60`, `docs/user/develop/basic/index.md:64`).
3. **`mcode` no expone hoy**: API OpenAI-compatible, servidor ACP, servidor MCP, ni RPC JSONL tipo Pi/Claude/DSH. `mcode-daemon` solo es cliente MCP stdio (`crates/mcode-daemon/src/mcp.rs:310-380`) y cliente LLM `POST /chat/completions` (`crates/mcode-daemon/src/provider.rs:233-290`). `mcode-core` es `#![no_std]` sin dependencias (`crates/mcode-core/Cargo.toml:1-13`).
4. **Superficie estándar con mayor retorno**: implementar en `mcode` un **servidor ACP** sobre `mcd/1`. Fx, Antigravity y DSH ya exponen ACP como servidores; además DSH trae un cliente ACP out-of-process (`dsh-subagent-acp`) que podría lanzar a `mcode` como subagente (`/mnt/disk-c/Proyectos/deepseek-harness/packages/subagent/subagent-acp/src/index.ts:2-4`, `packages/acp/acp/README.md:12`). ACP no convierte a Fx/Antigravity/DSH en clientes de `mcode`, pero sí da a `mcode` una interfaz estándar consumible por editores ACP y por DSH.
5. **Compatibilidad de formatos actual**: skills en `.agents/skills` y `~/.agents/skills` sí son compartidas por `mcode`, Pi y Antigravity (`crates/mcode-daemon/src/tools.rs:126-139`, docs Pi `skills.md`, docs Antigravity `skills.md`); las sesiones (WAL propio `events.wal`) no son interoperables con JSONL/tree de Pi, JSONL de Claude, `~/.fx/sessions/` ni JSONL versionado de DSH.

---

## 2. Lo que `mcode` expone y soporta hoy (base de comparación)

### 2.1 `mcd/1` (socket Unix, contrato congelado)

- Métodos activos: `hello`, `health`, `logs.tail`, `audit.tail`, `metrics.snapshot`, `mcp.list`; `session.open/create/list/remove/close/rename/compact/undo/undo_to/clear/messages/fork/queue.list`; `turn.send/cancel`; eventos `turn.delta/reset/done`; `model.list/get/set`, `effort.set`; `permissions.get/reply`; `media.ingest/fetch` (`crates/mcode-core/MCD_SCHEMA.md`).
- **No existe** `session.shell`, `session.revert`, `worktree`, `shell/pty`, `jobs`, listado de skills/commands/plugins, runtime MCP add/remove/connect/disconnect, ni credentials/integrations (`crates/mcode-core/MCD_SCHEMA.md`; `docs/opencode-compat.md:97-100`).
- `turn.delta` declara `block.kind` `text|reasoning|code|tool_status|notice` (`crates/mcode-core/MCD_SCHEMA.md:40`), pero el reactor actualmente solo emite `Reasoning` y `Text`, no `ToolStatus` (`docs/opencode-compat.md:102-104`).
- `plan.get/set` y `permissions.get/reply` figuran como reservados/fail-closed en el documento de esquema (`crates/mcode-core/MCD_SCHEMA.md:50-51`), aunque el reactor ya tiene `handle_permissions_get/reply` y `send_permissions_prompt` (`crates/mcode-daemon/src/reactor.rs:1237-1331`). [Nota: el árbol de trabajo tiene cambios sin commitear en `MCD_SCHEMA.md`, `mcd.rs` y `reactor.rs`; este estado es el observado, no el del commit `88850aa`.]
- Límites: `MAX_SESSIONS = 32` en `crates/mcode-daemon/src/session.rs:23`; `MAX_QUEUE = 4` y WAL append-only con compactación/undo (`crates/mcode-core/MCD_SCHEMA.md:26-33`, `crates/mcode-daemon/src/session.rs:552-591`).

### 2.2 Herramientas y extensiones de `mcode-daemon`

- Built-ins: `bash`, `read_file`, `list_dir`, `grep`, `write_file`, `edit_file`, `skill`, `subagent` (`crates/mcode-daemon/src/tools.rs:20-29`).
- `skill` carga `SKILL.md` y busca en `.mcode/skills`, `.agents/skills`, `$XDG_CONFIG_HOME/mcode/skills` o `~/.config/mcode/skills` (`crates/mcode-daemon/src/tools.rs:126-139,172-200,560-584`).
- `subagent` está declarado en el catálogo de herramientas, pero **no está implementado**: devuelve `E_UNSUPPORTED` de facto con el mensaje “subagent unavailable in mcode-daemon headless mode (no nested process)” (`crates/mcode-daemon/src/tools.rs:618-656`).
- Plugins: herramientas de plugin por proceso externo con JSON por stdin/stdout (`crates/mcode-daemon/src/tools.rs:586-614`).
- MCP: cliente stdio, máx. 8 servidores y 16 herramientas por servidor, protocolo `2025-06-18` (`crates/mcode-daemon/src/mcp.rs:20-25,310-380`). **No hay servidor MCP**.
- Permisos: `allow`/`ask`/`deny` con reglas `tool:subject*`; `deny` gana siempre; config global y overlay de proyecto limitado a permisos/timeout (`crates/mcode-daemon/src/config.rs:20-75,383-426`).
- Hooks: solo `hooks.pre_tool` global (lista de comandos shell) (`crates/mcode-daemon/src/config.rs:142-147`; `crates/mcode-daemon/src/tools.rs:690-735`).
- Provider LLM: solo `POST /chat/completions` con body estilo OpenAI (`crates/mcode-daemon/src/provider.rs:233-290`); descubrimiento best-effort de `/v1/models` y `/api/public/models` (`crates/mcode-daemon/src/discover.rs:157-185`).

### 2.3 `mcode-http` (adaptador OpenCode)

- Auth HTTP Basic (`opencode` / `MCODE_HTTP_PASSWORD` o `MCODE_HTTP_PASSWORD_FILE`), `?auth_token=`, pairing HMAC con TTL; fail-closed si no es loopback sin password (`crates/mcode-http/src/auth.rs:65-140`; `crates/mcode-http/src/main.rs:1392-1440,3747-3842`).
- SSE en `/event`, `/global/event`, `/api/event` (`crates/mcode-http/src/main.rs:1422,1508-1532`); eventos emitidos en `crates/mcode-http/src/sse.rs:115-896` (incluye `server.connected`, `session.created/deleted/execution.*/status/step.*/text.*/reasoning.*/tool/tool.*`, `message.*`, `permission.asked/replied`).
- Rutas implementadas: `/api/info`, `/api/project`, `/api/location`, `/api/config`, `/api/provider`, `/api/integration`, `/api/agent`, `/api/fs/*`, `/api/model*`, `/api/session*` con subrutas de mensaje/prompt/agent/model/inbox/diff/abort/permission (`crates/mcode-http/src/main.rs:1440-2010,2011-2317`).
- Sin stubs con éxito vacío: `GET /api/command` lista `compact/undo/clear/rename` y `session.command` los implementa; `GET /api/session/:id/inbox` devuelve la cola real y `DELETE inbox/:id` cancela el turno; `POST /api/session/:id/agent` valida y responde `204` solo para el agente por defecto. Los listados P2-A implementados en 2026-12-20 son reales (`GET /api/vcs`, `/api/worktree`, `/api/skill`) o vacíos honestos (`GET /api/shell|pty|form|reference|plugin|permission/saved|experimental/job|mcp/resource`, `GET /api/experimental/migration/v1` → `{"status":"completed"}`, ver `docs/opencode-compat.md` §0.1); las mutaciones y el resto de P2-A devuelven `501` con `{"error":"E_UNSUPPORTED","message","hint"}` (`send_unsupported` + `unsupported_surface`), nunca `{data: []}` ni `204` falsos.
- Rutas de sesión atendidas por P1-A/P2-A: `revert stage/clear/commit`, `fork`, `inbox/:id` (delete), `command`, `compact`, `context`; `shell`, `synthetic`, `environment`, `view`, `background`, `move`, `form*`, `context/usage|raw`, `log`, `diff` y `steer` devuelven `501 E_UNSUPPORTED` tipado.

---

## 3. Fichas por herramienta

## 3.1 OpenCode 2.5.1 (TUI, CLI, Web Rune, móvil, SDK)

**Interfaz y protocolo**
- HTTP con dos generaciones: v2 bajo `/api/*` y v1 clásico sin prefijo; SSE `/api/event` y `/event`/`/global/event`; auth Basic + `?auth_token` + pairing (`docs/opencode-compat.md:7-37`).
- Web UI es Rune Web (WASM) y no se sirve desde `mcode-http` en el MVP; se asume proxy inverso (`docs/opencode-compat.md:39-42`).
- El TUI 2.5 usa masivamente `client.api.*`: 83 llamadas observadas en `packages/tui/src` (conteo propio sobre `/mnt/disk-c/Proyectos/opencode/packages/tui/src`), entre ellas chat, sesiones, revert, inbox, command, shell, worktree, shell output, persistent PTY, MCP connect/disconnect, jobs, migración, credential/integration (`packages/tui/src/routes/session/index.tsx:863-866,1408-1425,1618-1644,1678,2672`; `packages/tui/src/component/prompt/index.tsx:440-463,1420,1453-1528`; `packages/tui/src/component/dialog-mcp.tsx:130`; `packages/tui/src/component/migration-overlay.tsx:29`; `packages/tui/src/context/session-terminals.tsx:37,104`; `packages/tui/src/component/dialog-workspaces.tsx:83,107,244,270,318`).
- Grupos de protocolo (conteo de `HttpApiEndpoint` por archivo): `session` 46, `message` 2, `permission` 9, `command` 2, `skill` 3, `mcp` 11, `worktree` 5, `shell` 6, `credential` 6, `integration` 13, `server` 4, `project` 3, `provider` 3, `model` 3, `agent` 3, `config` 4, `fs` 7, `pty` 8, `job` 3 (`/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/*.ts`).
- Endpoints relevantes de sesión con línea: `session.list` `:146`, `session.create` `:195`, `session.get` `:278`, `session.remove` `:291`, `session.fork` `:304`, `session.switchAgent` `:319`, `session.switchModel` `:333`, `session.update` `:347`, `session.move` `:369`, `session.prompt` `:383`, `session.command` `:416`, `session.skill` `:440`, `session.synthetic` `:459`, `session.shell` `:493`, `session.compact` `:513`, `session.wait` `:531`, `session.revert.stage/clear/commit` `:545/:561/:570`, `session.diff` `:639`, `session.inbox.list/cancel/update` `:664/:678/:691`, `session.interrupt` `:802`, `session.background` `:826`, `session.message` `:840`, `session.form.*` `:853-915`, `session.environment` `:935`, `session.view` `:949` (`/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/session.ts`).

**Funciones esperadas y cobertura por `mcd/1` + `mcode-http`**
- Chat/prompt/streaming, historial, interrupción, permisos, modelos/effort, adjuntos, provider/model/agent/fs: cubiertos en el MVP con las limitaciones de `docs/opencode-compat.md:93-113,115-120,122-127,129-178`.
- Superficies avanzadas P2-A: `GET /api/session/:id/context` (WAL activo), `GET /api/mcp` (`mcp.list`), `GET /api/vcs`, `GET /api/worktree?projectID=`, `GET /api/skill`, `GET /api/experimental/migration/v1` y los listados vacíos honestos (`GET /api/shell|pty|form|reference|plugin|permission/saved|experimental/job|mcp/resource`) son reales; el resto (`worktree` mutaciones, `shell/pty` POST, `experimental.persistentPty*`, `/api/mcp/resource*`, `experimental.mcp*` gestión runtime, `experimental.job.cancel`, `automation*`, `migration.v1`, `credential*`, `integration*` connect/wellknown, `form*` mutaciones, `context/usage|raw`, `log`, `export`, `background`, `view` v1, `environment`, `move`, `synthetic`, `diff`, `steer`, `session/shell`) devuelven `501 E_UNSUPPORTED` con `message` + `hint` (ver §5 P2-A); nunca éxito falso.
- Eventos que el TUI consume y que `mcode-http` no emite hoy o solo sintetiza parcialmente: `session.tool.*`, `session.compaction.*`, `session.inbox.*`, `session.renamed/moved`, `session.skill.activated`, `form.*` (observado en `packages/tui/src/mini/stream-v2.transport.ts:1068-1118`, `packages/tui/src/mini/stream-v2.subagent.ts:653,786,966`, `packages/tui/src/routes/session/rows.ts:269-270`, `packages/tui/src/app.tsx:1403`; emisión actual en `crates/mcode-http/src/sse.rs:115-896`, `docs/opencode-compat.md:102-104`).

**Gaps**
- Paridad TUI incompleta (ver §5 P1/P2).
- Web UI Rune no embebida: decisión de proxy inverso (`docs/opencode-compat.md:39-42`, `:118`).
- `session.messages` existe en `mcd/1` (P1-B); `mcode-http` sigue leyendo el WAL en solo lectura para historial y `/context` (`docs/opencode-compat.md:97-100`).

**Fuentes**: `docs/opencode-compat.md` completo; `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/*.ts`; `/mnt/disk-c/Proyectos/opencode/packages/tui/src/**`.

## 3.2 Pi

**Interfaz y protocolo**
- Harness standalone (TUI/CLI) con modos `--mode text|json|rpc` y `--print`; no hay documento de un servidor HTTP local (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/cli.md`; `rpc.md`).
- `--mode rpc` = proceso hijo de larga vida, comandos JSONL por stdin y respuestas/eventos JSONL por stdout; comandos: `prompt`, `steer`, `follow_up`, `abort`, `clear_queue`, `new_session`, `get_state`, `get_messages`, `set_model`, `cycle_model`, `get_available_models`, `set_thinking_level`, `compact`, `bash`, `switch_session`, `fork`, `clone`, `get_fork_messages`, `get_entries`, `get_tree`, `set_session_name`, `get_commands` (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/rpc-commands.md`).
- Eventos JSONL: `session`, `agent_start`, `turn_start`, `message_start/end/update`, `text_delta`, `turn_end`, `agent_end`, `agent_settled`, `tool_execution_start/update/end`, `compaction_start/end`, `auto_retry_start/end`, `bash_execution_update`, `extension_error` (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/json.md`).
- SDK para Node/Bun: `createAgentSession`, `SessionManager`, `ResourceLoader`, `AgentSession`, `fork`, `newSession`, `switchSession`, `steer`, `followUp`, `abort`, `subscribe` (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/sdk.md`).
- Sesiones: JSONL en `~/.pi/agent/sessions/--<path>--/<timestamp>_<session-id>.jsonl`, árbol `id/parentId`, versiones v1/v2/v3; fork/clone por copia/rama (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/session-format.md`, `sessions.md`).
- Modelos: `models.json` con `baseUrl`, `apiKey`, `api` (`openai-completions`, `openai-responses`, `anthropic-messages`, `google-generative-ai`), `headers`, `compat` (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/models-configuration.md`).
- Extensiones TypeScript en `~/.pi/agent/extensions/` o `.pi/extensions/`; skills en `~/.agents/skills/` y `.agents/skills/` (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/extensions.md`, `skills.md`).

**Cobertura por `mcode`**
- No hay backend HTTP que `mcode-http` pueda suplantar; Pi no consulta un servidor local de agentes. `mcode` tampoco expone el protocolo RPC JSONL de Pi ni el SDK Node. El punto de contacto real es formato: `.agents/skills` coincide con `crates/mcode-daemon/src/tools.rs:126-139`.
- Los endpoints de proveedor de Pi son hacia APIs LLM; `mcode-daemon` no expone una API LLM (`crates/mcode-daemon/src/provider.rs:233-290` solo consume).

**Gaps**: sesiones/formato propietario JSONL tree, RPC JSONL, SDK, extensiones TS y proveedores múltiples no cubiertos por `mcode`.

**Fuentes**: docs Pi `rpc.md`, `rpc-commands.md`, `json.md`, `cli.md`, `sdk.md`, `session-format.md`, `sessions.md`, `models-configuration.md`, `extensions.md`, `skills.md`, `message-types.md`, `compaction.md` (https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/).

## 3.3 Fx (0.0.20)

**Interfaz y protocolo**
- Binario Zig; CLI/TUI; `fx ask --json` devuelve `final_output`, `--stream-events` emite JSONL, `--resume` continúa sesión, `--no-save` (`https://fx.sh/docs/using-fx/fx-ask.md`; `/mnt/disk-c/Proyectos/fx/README.md:67-79,101-111`).
- Servidor ACP stdio con `fx acp`: métodos `initialize`, `session/cancel`, `session/new`, `session/load`, `session/resume`, `session/close`, `session/list`, `session/remove`, `session/prompt`, `session/set_config_option`, `session/set_mode`, `libfx/checkpoint`, `libfx/restore`, `libfx/new`, `libfx/steer`, `libfx/withdraw`, `libfx/handoff`, `libfx/yield`, `libfx/follow_up`, `libfx/snapshot`, `libfx/journal_open`, `libfx/journal_images`, `mcp/message` (`/mnt/disk-c/Proyectos/fx/src/acp/server.zig:116-138`; `https://fx.sh/docs/using-fx/acp.md`).
- `cwd` por sesión ACP; bind de workspace (`/mnt/disk-c/Proyectos/fx/src/acp/workspace_binding.zig:1-13,50-80`).
- Permisos: `ask`, `auto` (por defecto), `full-access`; reglas configurables (`https://fx.sh/docs/configure-fx/permissions.md`, `https://fx.sh/docs/using-fx/acp.md`).
- Sesiones en `~/.fx/sessions/`; `fx -r`/`--resume`/`fx session fork` (`https://fx.sh/docs/using-fx/sessions.md`); skills del repo en `.fx/skills/` (`/mnt/disk-c/Proyectos/fx/.fx/skills/`); libfx JS/Node/WASM (`/mnt/disk-c/Proyectos/fx/README.md:142-148`).
- Nota de versión: la página ACP advierte que lo marcado “dev channel only, ships in v0.0.21” no está en v0.0.20 (`https://fx.sh/docs/using-fx/acp.md`).

**Cobertura por `mcode`**
- Fx es servidor ACP, no cliente; no documenta backend HTTP (los proveedores son gateway/google/codex/grok/conexiones propias, `https://fx.sh/docs/using-fx/acp.md`). `mcode` no habla ACP con Fx ni ofrece HTTP compatible con Fx.
- Solapamiento de skills: Fx usa `.fx/skills/`; `mcode` solo escanea `.mcode/skills` y `.agents/skills` (`crates/mcode-daemon/src/tools.rs:126-139`).

**Gaps**: ACP server de `mcode` (para que clientes ACP genéricos, no Fx, consuman `mcode`), adaptador/lectura de sesiones Fx, skills `.fx/skills`.

**Fuentes**: `https://fx.sh/llms.txt`, `https://fx.sh/docs/using-fx/acp.md`, `https://fx.sh/docs/using-fx/sessions.md`, `https://fx.sh/docs/using-fx/fx-ask.md`, `https://fx.sh/docs/configure-fx/permissions.md`; `/mnt/disk-c/Proyectos/fx/README.md`, `src/acp/server.zig`, `src/acp/workspace_binding.zig`.

## 3.4 Claude Code

**Interfaz y protocolo**
- Harness CLI/TUI + `claude -p` headless; `--output-format` estructurado (`stream-json`), `--input-format stream-json`, `--continue`, `--resume <name|id|path>`, `--fork-session`, `--session-id` (`https://code.claude.com/docs/en/headless.md`, `sessions.md`).
- Sesiones guardadas como JSONL en `~/.claude/projects/<project>/<session-id>.jsonl`; `CLAUDE_CONFIG_DIR`; `/resume`; transcripts con `transcript_path` en hooks (`https://code.claude.com/docs/en/sessions.md`, `hooks.md`).
- Hooks: comandos shell, HTTP, herramientas MCP, prompts o subagentes en eventos de ciclo de vida; configuración en `.claude/settings.json` / proyecto y global (`https://code.claude.com/docs/en/hooks.md`, `claude-directory.md`).
- Subagentes en `~/.claude/agents/` y `.claude/agents/`; skills/commands en `.claude/skills/` y `.claude/commands/` (`https://code.claude.com/docs/en/sub-agents.md`, `skills.md`).
- MCP en `.mcp.json` y settings (`https://code.claude.com/docs/en/mcp.md`); Agent SDK TypeScript/Python con sesiones, streaming y hooks (`https://code.claude.com/docs/en/agent-sdk/overview.md`, `agent-sdk/sessions.md`, `agent-sdk/streaming-output.md`).
- Superficies adicionales: IDE, desktop, web, Remote Control (`https://code.claude.com/docs/en/vs-code-guide.md`, `remote-control.md` en `llms.txt`).

**Cobertura por `mcode`**
- No se encontró documentación de un servidor HTTP local de Claude Code que `mcode` pueda suplantar; sus interfaces programáticas son CLI headless y Agent SDK. `mcode` no implementa ninguno.
- `.claude/skills` no está en `skill_roots` de `mcode` (`crates/mcode-daemon/src/tools.rs:126-139`); formato de sesión JSONL distinto del WAL.
- Ambos son clientes MCP (`crates/mcode-daemon/src/mcp.rs`; docs Claude `mcp.md`).

**Gaps**: protocolo Agent SDK/CLI, importación de transcripts JSONL, skills `.claude/skills`, hooks lifecycle Claude.

**Fuentes**: `https://code.claude.com/docs/llms.txt`; páginas citadas arriba.

## 3.5 Antigravity (Google)

**Interfaz y protocolo**
- Superficies: Desktop App, IDE extensions, CLI `agy`, Python SDK, Remote Agents (`https://antigravity.google/docs/overview.md`, `sdk/overview.md`).
- CLI headless: `agy -p`, `--output-format text|json|stream-json` (NDJSON), `--json-schema`, continuación/`--resume` (secciones “Continue a conversation”/“Resume a specific conversation” en `https://antigravity.google/docs/cli/headless.md`); modos `default`, `accept-edits`, `auto`, `plan` (`https://antigravity.google/docs/cli/modes.md`).
- ACP: `agy acp` habla JSON-RPC por stdin/stdout; hooks desde `.agents/hooks.json` y `~/.gemini/config/hooks.json`; permisos Allow/Deny/Ask con presets Request Review/Auto/Turbo (`https://antigravity.google/docs/ide/extensions/acp.md`, `hooks.md`, `permissions.md`).
- Settings en `~/.gemini/antigravity-cli/settings.json`; permisos con reglas `permissions.allow` (`https://antigravity.google/docs/cli/using.md`, `cli/headless.md`).
- Subagentes en `.agents/agents/` y `~/.gemini/config/agents/`; skills en `.agents/skills/` (estándar abierto, SKILL.md); MCP local stdio/HTTP con `agy mcp` y `~/.gemini/config/mcp_config.json`; plugins con `agy plugin` (`https://antigravity.google/docs/subagents.md`, `skills.md`, `mcp.md`, `plugins.md`).
- SDK Python `google-antigravity` ejecuta un `localharness` Go incluido; requiere Gemini API key aunque se apunte a un endpoint compatible (`https://antigravity.google/docs/sdk/overview.md`; evidencia local `/mnt/disk-c/Proyectos/openbot/agent-antigravity/src/main.py:1-23`). El harness llama a `/v1beta/models/<model>:streamGenerateContent` sobre la raíz de la URL (`main.py:14-23`); `CapabilitiesConfig(enable_subagents=False, enabled_tools=[])` desactiva tools/subagents del harness (`main.py:41-45,54-69`).

**Cobertura por `mcode`**
- Antigravity no consume `mcode-http`; es servidor ACP/SDK/CLI, no cliente de un backend local genérico documentado. `mcode` no implementa ACP ni SDK Antigravity.
- Solapamiento de skills `.agents/skills` con `mcode` (`crates/mcode-daemon/src/tools.rs:126-139`, docs Antigravity `skills.md`).
- Ambos son clientes MCP; `mcode` solo stdio (`crates/mcode-daemon/src/mcp.rs:20-25`), Antigravity admite stdio y Streamable HTTP (`https://antigravity.google/docs/mcp.md`).

**Gaps**: ACP server en `mcode` (estándar compartido), hooks `.agents/hooks.json`, subagentes `.agents/agents/`, MCP HTTP, skills `.agents/skills` ya compatible.

**Fuentes**: `https://antigravity.google/docs/llms.txt`; páginas citadas; `/mnt/disk-c/Proyectos/openbot/agent-antigravity/src/main.py`.

## 3.6 DeepSeek Harness (DSH)

**Interfaz y protocolo**
- Perfiles: `web`, `headless`, `acp`, `sdk`, `sdk-preset`, `sdk-minimal`, `cua-mcp` (`/mnt/disk-c/Proyectos/deepseek-harness/packages/util/official-bundles/README.md:31`).
- `dsh acp`: servidor ACP v1 de automatización; métodos `initialize`, `session/new`, `session/list`, `session/resume`, `session/close`, `session/set_config_option`, `session/prompt`, `session/cancel`, `$/cancel_request`, `session/update`, `session/request_permission`; soporta MCP stdio/Streamable HTTP; **no soporta** `session/load`, borrado, fork, additional dirs, SSE/ACP-transport MCP, modos, commands, plans, terminales, filesystem del cliente, elicitation (`/mnt/disk-c/Proyectos/deepseek-harness/packages/acp/acp/README.md:12,64-84,175`).
- `dsh headless`: `--json` (NDJSON de eventos), `--session-id`, `--permission-mode`, `--add-dir` (`/mnt/disk-c/Proyectos/deepseek-harness/docs/cli-help.md:130-154`).
- SDK: JSON-RPC 2.0 por líneas NDJSON; cliente→servidor `initialize`, `session/prompt`, `session/query`, `session/resume`, `session/wait`, `session/working-directory/get|set`, `shutdown`; servidor→cliente `approval/request` (opt-in), `user-question/ask`, `user-question.cancelled`, `session.event`, `session.status`, `session.query.completed`, `subagent.started/finished` (`packages/sdk/protocol/README.md:12,34-57`).
- Web UI: RPC propio Typert Gateway sobre `/api` y WebSocket multiplexado `/api/remote.mux`; puerto por defecto 3080 (`docs/api-gateway.md:5,60`; `docs/user/develop/basic/index.md:64`). No es la API HTTP/SSE de OpenCode.
- Sesiones: log append-only de `SessionEvent`; formato JSONL versionado `session.vN.jsonl[.zstd]` (v0 `session.jsonl[.zstd]`) con migraciones adyacentes (`docs/architecture.md:53,67,108,126-132,167`).
- Subagent ACP cliente: `dsh-subagent-acp` es backend de subagente out-of-process que habla ACP como cliente (`packages/subagent/subagent-acp/src/index.ts:2-4`).
- MCP: cliente MCP (`packages/mcp/mcp-client`), y perfil `cua-mcp` como servidor MCP stdio (`packages/computer-use/cua-mcp/README.md:12,150`).
- Skills: el repositorio y su tooling usan `.agents/skills/<name>/SKILL.md` (p. ej. `docs/cookbook/reviewing-ui-design.md:11`; `packages/skill/skill-filesystem`).

**Cobertura por `mcode`**
- DSH Web/TUI hablan con su host Cordis vía RPC propio; `mcode-http` no puede ser backend de esa UI sin reimplementar el gateway Typert y el contrato de eventos DSH (`docs/api-gateway.md:5,60,128`). No hay evidencia de que DSH consuma OpenCode API.
- `mcode` no implementa ACP ni SDK JSON-RPC de DSH. Un servidor ACP en `mcode` sí sería consumible por `dsh-subagent-acp`.
- Skills `.agents/skills` coinciden; MCP client/stdio compatible parcialmente; sesiones incompatibles (WAL vs JSONL versionado).

**Gaps**: ACP server (P1), SDK JSON-RPC server (P2), `cua-mcp`/MCP server no aplica a `mcode`, formatos de sesión.

**Fuentes**: `/mnt/disk-c/Proyectos/deepseek-harness/**` citado; `https://github.com/deepseek-ai/deepseek-harness` (repo local).

---

## 4. Matriz herramienta × función

Leyenda: ✅ cubierto por `mcode` hoy; 🟡 parcial, sintetizado o posible con adaptador; ❌ no cubierto o no documentado (requiere protocolo distinto). La celda resume el estado de `mcode` frente a la interfaz de cada herramienta; los detalles y fuentes están en §2, §3 y §5.

| Función / dimensión | OpenCode 2.5.1 | Pi | Fx | Claude Code | Antigravity | DSH |
|---|---|---|---|---|---|---|
| `mcode-http` como backend directo (HTTP+SSE) | 🟡 TUI P1 (chat, revert, compact, fork, inbox, títulos); P2-A: `/context`, `GET /api/mcp`, `GET /api/vcs|worktree|skill` reales y listados vacíos honestos, resto 501 `E_UNSUPPORTED` + `hint` | ❌ no consume HTTP | ❌ no consume HTTP | ❌ sin servidor HTTP documentado | ❌ sin servidor HTTP documentado | ❌ Web usa Typert RPC/WS propio |
| Consumo de `mcd/1` por la herramienta | ❌ socket interno | ❌ | ❌ | ❌ | ❌ | ❌ |
| `mcode` como servidor ACP | ✅ `mcode-acp` v1 (P1-B) | ❌ | ❌ (Fx es servidor ACP) | ❌ no documentado | ❌ (Antigravity es servidor ACP) | 🟡 `mcode-acp` configurable en `subagent-acp` (documentado, no ejecutado con DSH) |
| `mcode` como servidor RPC/SDK de la herramienta | ❌ (ya usa HTTP) | ❌ RPC JSONL/SDK Node | ❌ ACP/libfx | ❌ CLI stream-json/Agent SDK | ❌ ACP/SDK Python | ❌ SDK JSON-RPC NDJSON |
| Chat/prompt + streaming | ✅ v1/v2 + SSE | ❌ | ❌ | ❌ | ❌ | ❌ |
| Sesiones list/get/delete/rename | ✅ rename persiste en `<state_dir>/titles/` y emite evento | ❌ | ❌ | ❌ | ❌ | ❌ |
| Historial/mensajes | ✅ `session.messages` en `mcd/1` + lectura WAL RO | ❌ JSONL tree | ❌ `~/.fx/sessions` | ❌ JSONL | ❌ | ❌ JSONL versionado |
| Modelos/effort | ✅ provider/model/variant→effort | ❌ | ❌ | ❌ | ❌ | ❌ |
| Interrupción/cancelación | ✅ `turn.cancel` | ❌ | ❌ | ❌ | ❌ | ❌ |
| Permisos `ask`/reply | ✅ `permissions.ask/reply` | ❌ | ❌ | ❌ | ❌ | ❌ |
| Adjuntos/media | ✅ `media.ingest/fetch` (imagen/PDF/audio) | ❌ | ❌ | ❌ | ❌ | ❌ |
| Tool progress en streaming | 🟡 solo sintético por permisos/WAL; reactor no emite `ToolStatus` | ❌ | ❌ | ❌ | ❌ | ❌ |
| Compact/undo/clear | ✅ HTTP compact/revert/undo/clear (P1-A) | ❌ | ❌ | ❌ | ❌ | ❌ |
| Revert/checkpoints | ✅ revert stage/clear/commit en `mcode-http` (P1-A) | 🟡 ramas/compaction propios | 🟡 `libfx/checkpoint/restore` propios | 🟡 checkpointing propio | ❌ no verificado | ❌ ACP sin replay/fork |
| Fork de sesión | ✅ `session.fork` en `mcd/1` + `POST /api/session/:id/fork` (P1-A) | 🟡 tree propio | ❌ ACP lista pero no fork | 🟡 `--fork-session` | ❌ | ❌ ACP sin fork |
| Inbox/cola de mensajes | ✅ GET/PATCH/DELETE inbox sobre `session.queue.list`/`turn.cancel` (P1-A); `steer` 501 tipado | ❌ | ❌ | ❌ | ❌ | ❌ |
| Comandos slash / skills list | 🟡 `session.command` compact/undo/clear/rename (P1-A); `GET /api/skill` real (scan `SKILL.md` bajo `--workdir`, ETag); mutaciones 501 tipado | ❌ | ❌ | ❌ | ❌ | ❌ |
| Shell/PTY/terminal | 🟡 `GET /api/shell|pty` vacío honesto; POSTs y `persistent-pty*` 501 `E_UNSUPPORTED` + `hint`; `session/shell` 501 remite a prompt + tool `bash` | ❌ | ❌ | ❌ | ❌ | ❌ |
| Worktrees / mover sesión | 🟡 `GET /api/worktree?projectID=` real (raíz + `.git/worktrees`); mutaciones y `session/move` 501 `E_UNSUPPORTED` + `hint` | ❌ | ❌ | ❌ | ❌ | ❌ |
| MCP (mcode cliente stdio) | 🟡 solo stdio | 🟡 docs MCP; stdio no verificado | 🟡 | 🟡 | 🟡 solo stdio vs HTTP | 🟡 solo stdio |
| Panel MCP en `mcode-http` | 🟡 `GET /api/mcp` real (`mcp.list`, estado connected/pending/failed); connect/disconnect runtime 501 `E_UNSUPPORTED` (config estática) | ❌ | ❌ | ❌ | ❌ | ❌ |
| Skills `.agents/skills` | 🟡 grupo `skill` existe; ruta no verificada | ✅ | 🟡 `.fx/skills` distinto | ❌ `.claude/skills` | ✅ | 🟡 repo usa `.agents/skills`; discovery no verificada |
| Hooks lifecycle | ❌ `mcode` solo `pre_tool` | ❌ extensiones TS | ❌ | ❌ | ❌ | ❌ |
| Subagentes | ❌ tool `subagent` stub; TUI jobs 404 | ✅ propio | ✅ propio | ✅ propio | ✅ propio | ✅ propio + `subagent-acp` |
| Web UI assets | 🟡 no embebidos; proxy inverso | ❌ TUI propia | ❌ TUI propia | ❌ desktop/web propios | ❌ App/IDE propios | ❌ Web propia |
| Auth/pairing | ✅ Basic/token/pairing | ❌ | ❌ | ❌ | ❌ | ❌ |
| Context/usage/export/log | 🟡 `/api/session/:id/context` real (WAL activo); `context/usage`, `export`, `log` 501 `E_UNSUPPORTED` | ❌ | ❌ | ❌ | ❌ | ❌ |
| Persistencia/import de sesiones ajenas | ❌ solo WAL propio | ❌ | ❌ | ❌ | ❌ | ❌ |

Notas de la matriz:
- En las columnas Pi/Fx/Claude/Antigravity/DSH, “✅ propio” en subagentes indica que la herramienta lo tiene, no que `mcode` lo herede; la pregunta de compatibilidad es si `mcode` puede servirla, y no hay superficie para ello salvo MCP/skills/ACP.
- El detalle de lo que OpenCode TUI necesita y `mcode-http` no tiene está en §3.1 y §5.

---

## 5. Gaps priorizados (con fuente por ítem)

Criterio: **P1** = bloquea el uso real de `mcode` con una TUI/GUI objetivo o impide una integración estándar segura; **P2** = amplía cobertura a flujos avanzados o a otra interfaz estándar; **P3** = interoperabilidad de formatos/ecosistema, alto coste y bajo retorno inmediato.

### P1

- **P1-01 — Falta servidor ACP en `mcode`.**
  - Fuente: métodos ACP en Fx `/mnt/disk-c/Proyectos/fx/src/acp/server.zig:116-138`; Antigravity `https://antigravity.google/docs/ide/extensions/acp.md`; DSH `/mnt/disk-c/Proyectos/deepseek-harness/packages/acp/acp/README.md:12,64-84`; DSH cliente ACP `packages/subagent/subagent-acp/src/index.ts:2-4`; `mcode` solo tiene `mcd/1` (`crates/mcode-core/MCD_SCHEMA.md:13-55`) y `mcode-http` (`crates/mcode-http/src/main.rs:1422-1999`).
- **P1-02 — `mcode-http`: faltan revert/undo, compact y borrado de turnos por mensaje.**
  - Fuente: TUI llama `session.revert.stage/clear/commit` (`/mnt/disk-c/Proyectos/opencode/packages/tui/src/routes/session/index.tsx:1410,1425`; `packages/tui/src/component/prompt/index.tsx:460-463`; `packages/tui/src/routes/session/dialog-message.tsx:44`); protocolo `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/session.ts:545-570`; `mcode-http` no atiende esas rutas (`crates/mcode-http/src/main.rs:2035-2317`); `mcd/1` solo tiene `session.undo` (`crates/mcode-core/MCD_SCHEMA.md:32`).
- **P1-03 — `mcode-http`: `session.fork` ausente.**
  - Fuente: `/mnt/disk-c/Proyectos/opencode/packages/tui/src/routes/session/dialog-fork.tsx:33`; `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/session.ts:304`; `mcd/1` sin fork (`crates/mcode-core/MCD_SCHEMA.md:25-33`); `mcode-http` 404 (`crates/mcode-http/src/main.rs:2317`).
- **P1-04 — `mcode-http`: inbox update/cancel no existe.**
  - Fuente: `/mnt/disk-c/Proyectos/opencode/packages/tui/src/routes/session/index.tsx:863-866`; `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/session.ts:678-691`; `mcode-http` solo `GET inbox` vacío (`crates/mcode-http/src/main.rs:2280-2282`); `mcd/1` solo `turn.cancel` (`crates/mcode-core/MCD_SCHEMA.md:38`).
- **P1-05 — `mcode-http`: comandos slash, shell, synthetic, environment, view, background y move no existen.**
  - Fuente: `/mnt/disk-c/Proyectos/opencode/packages/tui/src/component/prompt/index.tsx:1420,1491,1501,1528`; `/mnt/disk-c/Proyectos/opencode/packages/tui/src/routes/session/index.tsx:1678,3466`; `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/session.ts:416,459,493,826,935,949`; stubs `/api/command` y `/api/shell` (`crates/mcode-http/src/main.rs:1727-1734`); `mcode-http` 404 (`:2317`); `mcd/1` sin métodos (`crates/mcode-core/MCD_SCHEMA.md:25-55`).
- **P1-06 — Eventos SSE incompletos para el TUI: tool progress, compaction, inbox, rename/move, skill.**
  - Fuente: TUI escucha `session.tool.called`, `session.compaction.started`, `session.inbox.enqueued`, `session.renamed`, `session.moved`, `session.skill.activated` (`/mnt/disk-c/Proyectos/opencode/packages/tui/src/mini/stream-v2.transport.ts:1068-1118,1305`; `packages/tui/src/mini/stream-v2.subagent.ts:653,786,966`; `packages/tui/src/app.tsx:1403`; `packages/tui/src/routes/session/rows.ts:269-270`); `mcode-http` emite solo los eventos de `crates/mcode-http/src/sse.rs:115-896`; reactor no emite `ToolStatus` (`docs/opencode-compat.md:102-104`).
- **P1-07 — `mcode-http`: switchAgent es no-op y rename no persiste ni emite evento.** *(Resuelto en P1-A + fix de título 2026-12-18: rename persiste en `<state_dir>/titles/` y emite `session.renamed`.)*
  - Fuente: `/mnt/disk-c/Proyectos/opencode/packages/tui/src/component/prompt/index.tsx:1453`; `packages/protocol/src/groups/session.ts:319`; `mcode-http` responde 204 sin estado (`crates/mcode-http/src/main.rs:2211-2224`); `PATCH /api/session/:id` solo guarda título en memoria (`:2060-2086`); existe `session.rename` en `mcd/1` (`crates/mcode-core/MCD_SCHEMA.md:30`).
- **P1-08 — `mcode-http`: stubs con éxito falso (`data: []`) en vez de implementación o error tipado.**
  - Fuente: `/api/skill|reference|command|plugin|mcp|form|pty|shell` (`crates/mcode-http/src/main.rs:1727-1745`), `/api/experimental/job|automation` (`:1749-1754`), `/api/config/shell` (`:1793-1795`), `inbox`/`diff` (`:2280-2286`). El TUI interpreta listas vacías como “no hay nada” y luego falla al invocar la acción (`packages/tui/src/component/dialog-mcp.tsx:130`; `packages/tui/src/routes/session/composer/shell-tab.tsx:104`).
- **P1-09 — `mcd/1` no expone historial de mensajes; un servidor ACP/SDK tendría que leer el WAL fuera del contrato.**
  - Fuente: `crates/mcode-core/MCD_SCHEMA.md:25-33` (sin `session.messages/history`); `docs/opencode-compat.md:97-100` documenta el rodeo de `mcode-http` leyendo `events.wal`; ACP `session/load` replay en Fx (`https://fx.sh/docs/using-fx/acp.md`) y DSH omite `session/load` por falta de replay (`/mnt/disk-c/Proyectos/deepseek-harness/packages/acp/acp/README.md:12,84,175`).

### P2

- **P2-01 — `mcode-http`: superficies avanzadas de OpenCode TUI.** *(Parcial 2026-12-20: `/api/session/:id/context`, `GET /api/mcp`, `GET /api/vcs`, `GET /api/worktree?projectID=`, `GET /api/skill`, `GET /api/experimental/migration/v1` reales y listados vacíos honestos `GET /api/shell|pty|form|reference|plugin|permission/saved|experimental/job|mcp/resource`; mutaciones y resto P2-A `501` con `message` + `hint` — nunca éxito falso — con tests `opencode_v264_tier1_readonly_surfaces` y matriz en `crates/mcode-http/tests/http.rs`; ver bloque P2-A y `docs/opencode-compat.md` §0.1.)*
  - Worktree (`/mnt/disk-c/Proyectos/opencode/packages/tui/src/component/dialog-workspaces.tsx:83,107,244,270,318`; `packages/protocol/src/groups/worktree.ts`), shell/PTY (`packages/tui/src/routes/session/index.tsx:3466`; `packages/tui/src/context/session-terminals.tsx:37,104`; `packages/protocol/src/groups/shell.ts`, `pty.ts`, `persistent-pty.ts`), MCP panel (`packages/tui/src/component/dialog-mcp.tsx:130`; `packages/protocol/src/groups/mcp.ts`), jobs/automation (`packages/tui/src/routes/session/composer/scripts-tab.tsx:115`; `packages/protocol/src/groups/job.ts`, `automation.ts`), migración v1 (`packages/tui/src/component/migration-overlay.tsx:29`), credentials/integrations (`packages/protocol/src/groups/credential.ts`, `integration.ts`), forms/user questions (`packages/protocol/src/groups/form.ts`; `session.form.*` en `session.ts:853-915`), context/usage (`session.ts:577-639`), export/log/background (`session.ts:248,778,826`). `mcode-http` no los atiende (`crates/mcode-http/src/main.rs:2011-2317`).
- **P2-02 — Servidor SDK JSON-RPC de DSH en `mcode`.**
  - Fuente: `/mnt/disk-c/Proyectos/deepseek-harness/packages/sdk/protocol/README.md:12,34-57,84`; `docs/cli-help.md:130-154`; `packages/sdk/server/tests/plugin-apply.spec.ts:192-347` (ejemplos de métodos). No hay implementación en `mcode` (`crates/mcode-core/MCD_SCHEMA.md:13-55`, `crates/mcode-http/src/main.rs`).
- **P2-03 — Skills: ampliar raíces y exponer listado real.**
  - Fuente: `skill_roots` solo `.mcode/skills`, `.agents/skills`, `$XDG_CONFIG_HOME/mcode/skills`, `~/.config/mcode/skills` (`crates/mcode-daemon/src/tools.rs:126-139`); Claude usa `.claude/skills` (`https://code.claude.com/docs/en/skills.md`); Fx usa `.fx/skills/` (`/mnt/disk-c/Proyectos/fx/.fx/skills/fx-cli-shape/`); OpenCode expone `skill` (`/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/skill.ts`) pero `mcode-http` devuelve `[]` (`crates/mcode-http/src/main.rs:1727-1745`).
- **P2-04 — Subagentes reales en `mcode` y jobs en OpenCode.**
  - Fuente: `run_subagent` devuelve error “no nested process” (`crates/mcode-daemon/src/tools.rs:618-656`); TUI subagents/scripts tabs (`packages/tui/src/routes/session/composer/subagents-tab.tsx:197-198`; `scripts-tab.tsx:115`); DSH `subagent-acp` como cliente ACP (`packages/subagent/subagent-acp/src/index.ts:2-4`).
- **P2-05 — Hooks lifecycle/permisos ricos y formatos de configuración de proyecto.**
  - Fuente: `mcode` solo `hooks.pre_tool` global (`crates/mcode-daemon/src/config.rs:142-147`); hooks Claude (`https://code.claude.com/docs/en/hooks.md`), Antigravity `.agents/hooks.json` (`https://antigravity.google/docs/hooks.md`), DSH hooks/experimental (`/mnt/disk-c/Proyectos/deepseek-harness/packages/experimental/hook-protocol`).
- **P2-06 — Compact/undo vía HTTP y auto-compact events.**
  - Fuente: `mcd/1` tiene `session.compact` y `session.undo` (`crates/mcode-core/MCD_SCHEMA.md:31-32`); `mcode-http` no expone `/api/session/:id/compact` (`crates/mcode-http/src/main.rs:2035-2317`); auto-compact en `crates/mcode-daemon/src/session.rs:539-591`; eventos de compactación ausentes en `crates/mcode-http/src/sse.rs`.

### P3

- **P3-01 — Importación/exportación de sesiones ajenas** (Pi JSONL tree, Claude JSONL, Fx `~/.fx/sessions`, DSH `session.vN.jsonl`; el formato propio WAL no es compatible). Fuentes: `https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/session-format.md`; `https://code.claude.com/docs/en/sessions.md`; `https://fx.sh/docs/using-fx/sessions.md`; `/mnt/disk-c/Proyectos/deepseek-harness/docs/architecture.md:126-132`.
- **P3-02 — `mcode` como servidor MCP** (exponer herramientas de `mcode` a clientes MCP). Hoy solo es cliente stdio (`crates/mcode-daemon/src/mcp.rs:310-380`); los demás son clientes MCP y DSH tiene `cua-mcp` como servidor (`/mnt/disk-c/Proyectos/deepseek-harness/packages/computer-use/cua-mcp/README.md:12`). Coste/seguridad altos, retorno bajo para chat.
- **P3-03 — `mcode` como endpoint LLM compatible OpenAI/Anthropic/Gemini** para que Pi/Fx/Claude/Antigravity lo usen como “provider”. Descartado: `mcode-daemon` solo consume `/chat/completions` (`crates/mcode-daemon/src/provider.rs:233-290`) y no es un servidor de inferencia; Pi/Fx/Antigravity esperan APIs de modelo (`https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/models-configuration.md`; `https://fx.sh/docs/using-fx/acp.md`; `https://antigravity.google/docs/sdk/overview.md`).
- **P3-04 — Web UI Rune embebida, push/voice/Remote Control/plugins marketplaces**. Fuentes: `docs/opencode-compat.md:39-42`; `/mnt/disk-c/Proyectos/opencode/packages/tui/src/component/dialog-mcp.tsx:130`; `https://code.claude.com/docs/en/remote-control.md`; `https://antigravity.google/docs/plugins.md`; `https://antigravity.google/docs/voice-mode/` (ruta detectada en `llms.txt`).
- **P3-05 — Hooks/plugins compatibles con Claude/Antigravity/DSH**. Requiere un modelo de ciclo de vida que `mcode` no tiene; hoy solo `pre_tool` (`crates/mcode-daemon/src/config.rs:142-147`).

---

## 6. Hallazgos de compatibilidad por superficie estándar

1. **OpenCode HTTP/SSE**: `mcode-http` es el único adaptador existente; cubre chat MVP y auth/pairing/media/FS/modelos/permisos, pero la TUI 2.5 supera ampliamente ese MVP (`docs/opencode-compat.md:115-120`; §3.1).
2. **ACP**: estándar común de Fx, Antigravity y DSH (como servidores) y de editores (Zed/JetBrains/Android Studio/VS Code con extensión, `https://antigravity.google/docs/ide/extensions/acp.md`; `https://fx.sh/docs/using-fx/acp.md`; `/mnt/disk-c/Proyectos/deepseek-harness/packages/acp/acp/README.md:12`). `mcode` no tiene servidor ACP; es el mayor hueco de interoperabilidad.
3. **MCP**: todos son clientes MCP en distinto grado; `mcode` solo cliente stdio; `mcode` no ofrece servidor MCP. No hay una ruta MCP para que una TUI use el loop de `mcode` (MCP sirve herramientas, no el agente completo).
4. **Skills**: `.agents/skills` es el único formato compartido directamente (Pi, Antigravity, DSH repo, `mcode`). Claude `.claude/skills` y Fx `.fx/skills` no están en `skill_roots` (`crates/mcode-daemon/src/tools.rs:126-139`).
5. **Sesiones**: ningún formato es interoperable; `mcode-http` lee su propio WAL para OpenCode (`docs/opencode-compat.md:97-100`), pero Pi/Claude/Fx/DSH tienen formatos propios.
6. **Web UI**: ninguna TUI/GUI de terceros puede montarse directamente sobre `mcode-http`; la Web Rune de OpenCode requiere proxy y no embebido (`docs/opencode-compat.md:39-42`); DSH Web habla Typert RPC (`docs/api-gateway.md:5,60`); Pi/Fx son TUI de terminal; Claude tiene desktop/web propios; Antigravity App/IDE propios.

---

## 7. Plan de implementación propuesto (P1/P2)

Sin código todavía. Cada bloque es independiente y tiene criterios de aceptación verificables. Restricciones permanentes: `mcode-core` `#![no_std]` sin dependencias (`crates/mcode-core/Cargo.toml`), sin `tokio`/`reqwest`/`hyper`/`async-trait`/`wasmtime`/OCR/embeddings/`serde_json::Value` en `mcode-daemon`, sin `git push`, sin tocar `clarkode` ni Fase 5. Todo cambio de contrato `mcd/1` actualiza `crates/mcode-core/MCD_SCHEMA.md` en el mismo cambio; los campos nuevos aditivos no rompen clientes antiguos (`crates/mcode-core/MCD_SCHEMA.md:45`).

### Bloque P1-A — Paridad de la TUI OpenCode en `mcode-http` (y cambios mínimos en `mcd/1`)

Alcance:
1. **Revert/undo y compact**: exponer `POST /api/session/:id/revert/stage|commit` y `DELETE /api/session/:id/revert`, y `POST /api/session/:id/compact`; mapear stage/commit/clear al `session.undo` existente (o a un método aditivo `session.undo_to` si el mensaje objetivo no es el último turno; leer límites del WAL antes de decidir). Emitir evento de sesión/compactación si aplica.
2. **Inbox**: `PATCH /api/session/:id/inbox/:inboxID` (delivery `steer|queue`) y `DELETE /api/session/:id/inbox/:inboxID`; si `mcd/1` no puede mover/cancelar elementos individuales de la cola (`MAX_QUEUE=4`), añadir métodos aditivos o devolver `E_UNSUPPORTED`/501 explícito, nunca `200` falso.
3. **Sesión**: `POST /api/session/:id/fork` con `session.fork` aditivo en `mcd/1` (copia del prefijo WAL hasta el timestamp/mensaje indicado); persistir `PATCH` título con `session.rename` y emitir `session.renamed`; `POST /api/session/:id/agent` validar el único agente soportado o devolver 404/400 explícito; añadir `GET /api/session/:id/compact`? No: usar el contrato OpenCode exacto de `groups/session.ts`.
4. **Eventos**: que el reactor emita `ToolStatus` (ya previsto en `MCD_SCHEMA.md:40`) o eventos `turn.tool_start/tool_done` aditivos; que `mcode-http` sintetice `session.tool.called/success/failed`, `session.compaction.*`, `session.inbox.*`, `session.skill.activated`, `session.renamed/moved` en el formato v2 y v1; no inventar eventos que OpenCode no define.
5. **Stubs honestos**: sustituir `data: []` en `/api/skill|reference|command|plugin|mcp|form|pty|shell` y `/api/experimental/job|automation` por implementación o error tipado documentado; `/api/config/shell` igual; `inbox`/`diff` igual. Evitar que el TUI muestre éxito vacío.
6. **Compact/undo/commando**: exponer `/api/command` real con los comandos soportados por `mcode` (`compact`, `undo`, `clear`, `rename` si se implementan) y mapear `session.command` a `mcd/1`; shell/PTY quedan para P2 salvo que se decida incluirlos aquí.

Criterios de aceptación:
- Pruebas en `crates/mcode-http/tests/http.rs` para cada ruta nueva: v2 y alias v1 donde aplique; códigos 200/204/400/404/501 tipados; eventos SSE esperados con `types` filter.
- Prueba de flujo TUI simulada: crear sesión, prompt, streaming, permission ask/reply, revert, inbox, compact, rename, fork; sin 404/500 inesperados.
- `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `tear-mbt` (reconstruir binarios), `measure_mem.sh` con `mcode-http` ≤ 8 MiB USS.
- No añadir dependencias; `cargo check --lib -p mcode-core` y los dos cross-checks `no_std` si se toca `mcode-core`.

Estado de implementación: **P1-A y P1-B implementados** (2026-12-18). Detalle P1-A:
- `mcd/1` aditivo: `session.messages`, `session.undo_to`, `session.fork`, `session.queue.list` (`crates/mcode-core/src/mcd.rs`, `crates/mcode-core/MCD_SCHEMA.md`).
- `mcode-http`: `POST /api/session/:id/fork|compact|command|revert/stage|revert/commit`, `DELETE /api/session/:id/revert`, `GET/PATCH/DELETE /api/session/:id/inbox[/:inboxID]`, `POST /api/session/:id/agent` (solo `build`), `GET /api/command` real; `move|synthetic|shell` y stubs `skill|reference|plugin|mcp|form|pty|shell|job|automation|diff` devuelven 501 tipado.
- SSE v2 nuevos: `session.renamed`, `session.revert.staged|cleared|committed`, `session.compaction.started|ended`.
- Títulos persistentes (fix 2026-12-18): `PATCH /api/session/:id`, `command rename`, creación y fork escriben `<state_dir>/titles/<name>.title` (atómico `0600`, máx. 4096 B; Landlock RW solo en `titles/`); se cargan al reiniciar sin cambiar el ID `ses_<name>`. `DELETE` borra el sidecar. Ver `docs/opencode-compat.md` y `SECURITY.md`.
- Tests: `crates/mcode-http/tests/http.rs` (flujo TUI: compact, revert stage/clear/commit, inbox patch/delete, fork, command, rename, agent 404, stubs 501).

### Bloque P1-B — Servidor ACP de `mcode` (`mcode-acp`) sobre `mcd/1`

Alcance:
- Nuevo binario (o modo) `mcode-acp` stdio JSON-RPC ACP; sin `tokio`/`async-trait`; reutilizar `mcode-core` framing si aplica.
- Métodos mínimos: `initialize` (protocolo 1, capabilities reales), `session/new`, `session/list`, `session/load` (replay desde historial; depende de P1-09), `session/resume`, `session/close`, `session/prompt`, `session/cancel`, `session/set_config_option` (model/effort), `session/set_mode` (mapeo a modo plan/permisos `mcode`), `session/update` (texto/razonamiento/tool_call/tool_call_update/usage), `session/request_permission` (vía `permissions.ask/reply` de `mcd/1`).
- `cwd` por sesión con validación de ruta absoluta y workspace (como Fx `workspace_binding.zig:1-13`); una o varias sesiones por conexión según se decida; cerrar fail-closed en errores.
- Añadir a `mcd/1` método aditivo de historial (`session.messages`/`session.history`) o documentar lectura WAL de solo lectura; preferible método en el contrato para no duplicar lógica.
- No implementar extensiones propietarias ACP (`libfx/*`, `session/load` replay de MCP identities) fuera del estándar; anunciar solo lo soportado (principio de DSH ACP README:101).

Criterios de aceptación:
- Test de integración con un cliente ACP mínimo (script propio en `tear-mbt` o test de `mcode-acp`): `initialize` → `session/new` → `session/prompt` con streaming → `session/request_permission` → allow/deny → `session/cancel` → `session/list` → `session/load`/`resume` → `session/close`.
- Verificación de que `dsh-subagent-acp` puede lanzar `mcode-acp` como subagente (si DSH está disponible en el entorno) o, si no, dejar el script de interoperabilidad documentado.
- `MCD_SCHEMA.md` actualizado con métodos/eventos nuevos; tests de codec/`no_std` verdes; gates completos y `measure_mem.sh` si es binario nuevo (objetivo de memoria a fijar; no debe superar el presupuesto del daemon).

**Estado: implementado (2026-12-18).** Detalle:
- Binario `crates/mcode-acp` (stdio NDJSON JSON-RPC 2.0, `protocolVersion = 1`, reactor `poll(2)` sin `tokio`/`async-trait`; deps `mcode-core`, `libc`, `serde`, `serde_json`). Una conexión `mcd/1` persistente por sesión ACP (eventos + `turn.send/cancel` + `permissions.reply`); conexiones temporales bloqueantes (timeout 2 s) para `session.list`, `session.close`, `model.list`, `session.messages`, `plan.*`, `model.set`, `effort.set`.
- `mcd/1` aditivo: `session.close` (descarga de memoria sin borrar WAL; turno activo `E_BUSY`; nombre desconocido `closed:false`) en `mcode-core`, `mcode-daemon` y `MCD_SCHEMA.md`.
- `initialize` anuncia `loadSession`, `sessionCapabilities.{list,resume,close}`, `promptCapabilities` solo texto (`image:false`, `audio:false`, `embeddedContext:false`), `authMethods:[]`.
- `session/new` (`acp-<pid>-<n>` → `session.create`), `session/list`, `session/load` (replay WAL paginado en 100, tope 10.000 mensajes), `session/resume`, `session/close`, `session/prompt`, `session/cancel`, `session/set_mode` (`default|plan`), `session/set_config_option` (`model|effort`).
- Eventos: `session/update` (`user_message_chunk`, `agent_message_chunk`, `agent_thought_chunk`, `tool_call_update`, `current_mode_update`, `config_option_update`) y request servidor→cliente `session/request_permission` (opciones `allow_once`/`allow_session`/`deny` con kinds `allow_once`/`allow_always`/`reject_once`).
- Errores JSON-RPC tipados: `-32700` parse, `-32600` request inválida, `-32601` método no soportado, `-32602` params inválidos (incluye `cwd` no absoluto, `mcpServers`/`additionalDirectories` no vacíos, prompt no-texto), `-32002` sesión ocupada/cerrando, `-32004` sesión desconocida, `-32000` fallo del daemon.
- Test de cliente ACP con daemon Unix mock multi-conexión: `crates/mcode-acp/tests/acp.rs` (initialize, new, prompt con streaming, permiso allow, cancel, list, load, resume, close, mode, config, busy, método desconocido y errores de params). No se ejecutó DSH real (requiere runtime Node/DSH); la interoperabilidad queda documentada: configurar el backend ACP out-of-process de DSH con comando `mcode-acp` y `MCODE_SOCK=/run/mcode/control.sock` (`MCODE_WORKDIR` si el daemon no se arranca con el workdir esperado).
- `session/load` y `session/resume` comprueban la existencia con `session.list` antes de `session.open`, porque el daemon recrea sesiones inexistentes al abrirlas (`E_NOT_FOUND` → `-32004` sin crear una vacía).
- `session/load` pagina `session.messages` en bloques de 100 y reduce el bloque (hasta 1) si una página excede el frame inline de 64 KiB por tool-calls densas; un único mensaje mayor de 64 KiB sigue fallando con `-32000` (el daemon no hace spill en `session.messages`).
- Límites: el daemon tiene un único `--workdir` global; el `cwd` ACP se valida absoluto y se guarda por sesión, pero las herramientas siguen confinadas al workdir del daemon. `session/list` devuelve `cwd` como `MCODE_WORKDIR`/directorio actual para sesiones no abiertas. Prompts limitados por `MAX_MCD_LINE = 64 KiB` inline. EOF en stdin cierra las sesiones abiertas (para no agotar `MAX_SESSIONS = 32`).
- Memoria: `acp_elf_bytes=190592`, `acp_idle` USS `216 KiB` (gate `8192 KiB`); ver `BENCH.md` §8.

**Matriz ACP ↔ `mcd/1`:**

| ACP (cliente → `mcode-acp`) | `mcd/1` | Notas |
|---|---|---|
| `initialize` | — | local; `protocolVersion=1`, capabilities reales |
| `session/new` | `hello` + `session.create` + `model.list` (caché) | `sessionId` = nombre `acp-<pid>-<n>`; devuelve `modes` y `configOptions` |
| `session/list` | `session.list` | filtro local por `cwd`; título = nombre de sesión |
| `session/load` | `hello` + `session.open` + `session.messages` (paginado, 100) + `plan.get` | replay `user_message_chunk`/`agent_message_chunk`; tope 10.000 mensajes |
| `session/resume` | `hello` + `session.open` + `plan.get` | sin replay |
| `session/close` | `session.close` (o `turn.cancel` → `session.close` si hay turno activo) | respuesta diferida hasta confirmar |
| `session/prompt` | `turn.send` (conexión persistente) | respuesta al `turn.done`: `ok`→`end_turn`, `length`→`max_tokens`, `content_filter`→`refusal`, `cancelled`→`cancelled`; error → JSON-RPC error |
| `session/cancel` (notificación o request) | `turn.cancel` | no bloqueante |
| `session/set_mode` | `plan.set` | `default`→`on:false`, `plan`→`on:true`; emite `current_mode_update` |
| `session/set_config_option` | `model.set` / `effort.set` | emite `config_option_update` y devuelve `configOptions` |
| cliente → `session/request_permission` response | `permissions.reply` | `allow_once`/`allow_session`/`deny`; error o cancelado → `deny` |
| `session/update` (servidor → cliente) | `turn.delta`, `turn.done`, `permissions.prompt` | `turn.delta` texto/razón → chunks; `tool_status` → `tool_call_update`; `permissions.prompt` → `session/request_permission` |

### Bloque P2-A — Superficies avanzadas de OpenCode

Alcance: worktree (`/api/worktree*`), shell/PTY (`/api/shell*`, `/api/pty*`, `experimental.persistentPty*`), MCP panel (`experimental.mcp.connect/disconnect`), jobs/automation (`experimental.job.cancel`), migración v1 status, credentials/integrations, forms/user questions (`/api/session/:id/form*`), context/usage/export/log/background/view/move. Cada ruta: implementar con `mcd/1` o devolver `E_UNSUPPORTED` tipado; nunca éxito falso. Priorizar por uso real de TUI: worktree + shell/PTY + forms antes que credentials/integrations.

Criterios: tests por endpoint; matriz actualizada a ✅/🟡; gates completos; sin deps nuevas.

**Estado: implementado como bloque honesto (2026-12-18; completado MCP list 2026-12-18).**
- **Implementado real:** `GET /api/session/:id/context` (`mcode-http`) reutiliza la lectura WAL de `GET /api/session/:id/message` (el daemon compacta el WAL en sitio, así que el transcript almacenado es el contexto activo). `GET /api/mcp` devuelve `{"location":{"directory":...},"data":[{"name","status":{"status":"connected"|"pending"|"failed","error"?}}]}` desde el método aditivo `mcp.list` de `mcd/1` (solo metadatos de configuración global; nunca command/env). El estado se refresca en cada consulta con `try_wait()` del hijo MCP, así que un servidor muerto en reposo aparece como `failed` (no `connected`).
- **Actualización 2026-12-20:** los `GET /api/vcs`, `/api/worktree?projectID=`, `/api/skill` son reales y `/api/shell|pty|form|reference|plugin|permission/saved|experimental/job` devuelven listados vacíos honestos; ver §0.1 de `docs/opencode-compat.md`. Las mutaciones y el resto siguen `501` con `{"error":"E_UNSUPPORTED","message":"<motivo>","hint":"<ruta soportada>"}`, nunca éxito falso ni 404 engañoso:
  - Globales: `/api/worktree*`, `/api/shell*`, `/api/pty*`, `/api/experimental/persistent-pty*`, `/api/mcp/resource*`, `/api/experimental/mcp*` (gestión runtime con mensaje específico), `/api/experimental/job*`, `/api/experimental/automation*`, `/api/credential*`, `/api/integration/:id/*`, `/api/form*`, `/api/experimental/migration*`, `/api/experimental/usage*`, `/api/config/shell`, `/api/experimental/session/*` (export/import/stats/context-usage/context-raw/log/skill; `wait` sí funciona), `/api/experimental/integration*` y `/api/experimental/client-mcp*`.
  - De sesión: `form*`, `context/usage|raw`, `log`, `background`, `view`, `environment`, `generate`, `move`, `shell`, `synthetic`, `diff`, `steer`. `POST /api/session/:id/shell` responde 501 con mensaje explícito: usar `POST /api/session/:id/prompt` con la tool `bash`.
- **Por qué 501 y no implementación:** worktree requiere escritura git en `--workdir` (hoy Landlock RO); shell/PTY requiere un gestor de procesos/PTY nuevo y `session/shell` un método de ejecución directa de shell confinado; MCP runtime add/remove/connect/disconnect no existe porque `config.json` es estática y los servidores se arrancan por contexto de herramientas de sesión (reconectar exige reiniciar sesión/daemon); credentials/forms necesitarían métodos `mcd/1` nuevos. Ninguna es una dependencia añadida ni un stub con éxito falso. Quedan listadas como trabajo futuro real (no bloquean el uso P1/TUI).
- **Test:** `p2a_surfaces_are_typed_unsupported_and_context_reads_wal` en `crates/mcode-http/tests/http.rs` crea sesión, verifica `/context` 200 y `GET /api/mcp` 200 (3 estados), recorre las rutas P2-A 501 + `PATCH inbox` con `steer` exigiendo `501` + `E_UNSUPPORTED`, y comprueba que el mensaje de `session/shell` menciona la tool `bash`.

### Bloque P2-B — Servidor SDK JSON-RPC de DSH y skills/subagentes

Alcance:
- `mcode-sdk` NDJSON JSON-RPC 2.0 con `initialize`, `session/prompt`, `session/query`, `session/resume`, `session/wait`, `session/working-directory/get|set`, `shutdown`, y notificaciones `session.event`, `session.status`, `approval/request` opt-in (`packages/sdk/protocol/README.md:34-57`). Solo si ACP P1 no cubre la necesidad; compartir capa de sesión/eventos con `mcode-acp`.
- Skills: añadir `.claude/skills` y `.fx/skills` a `skill_roots` (`crates/mcode-daemon/src/tools.rs:126-139`) si el usuario quiere paridad de formatos; exponer `GET /api/skill` real y `skill.list` si hace falta para ACP/SDK.
- Subagentes: implementar `run_subagent` real (proceso hijo/aislado, profundidad 1, timeout, sin bloquear reactor; `crates/mcode-daemon/src/tools.rs:618-656`), o retirar la herramienta del catálogo si no se va a implementar (evita mentir al modelo).
- Hooks: no copiar formatos; documentar que `mcode` solo tiene `pre_tool` hasta que se defina un modelo de eventos común.

Criterios: tests de protocolo con cliente JSONL; prueba de dos clientes/sesiones; `cargo test --workspace`, `tear-mbt`, `measure_mem.sh`; sin dependencias.

### Bloque P3 — Formatos, MCP server y ecosistema

- Import/export de sesiones Pi/Claude/Fx/DSH con validación y pérdida explícita de campos no soportados; no tocar `mcd/1` WAL sin migración/versión.
- Servidor MCP de `mcode` solo si hay caso de uso concreto; evaluar riesgo de seguridad y coste de memoria.
- Web UI Rune: mantener fuera del binario; documentar proxy inverso (`docs/opencode-compat.md:39-42`).

---

## 8. Descartado y preguntas abiertas

- **Descartado como “compatibilidad directa”**: Pi RPC, Fx ACP/libfx, Claude Agent SDK/CLI, Antigravity SDK y DSH Web RPC no son clientes de `mcode-http`; no documentan un backend local común que `mcode` pueda suplantar. Cualquier plan que prometa “usar la TUI de Pi/Claude/Antigravity/DSH contra `mcode-http`” sería falso con la documentación consultada.
- **Descartado por coste/riesgo**: `mcode` como proxy/endpoint de modelos, servidor MCP completo, embebido de Web UI en `mcode-http`, cliente ACP para Fx/Antigravity/DSH (no necesario para que `mcode` sirva a editores; sería otra feature).
- **Documentación ausente declarada**: no se encontró documentación de servidor HTTP local de backend en Pi, Fx, Claude Code ni Antigravity; de DSH el servidor HTTP es Typert RPC propio, no OpenCode. Si existe un protocolo no documentado en las fuentes consultadas, queda fuera de esta auditoría.
- **Pendiente de decisión del usuario antes de codificar**:
  1. ¿Priorizar P1-A (paridad TUI OpenCode) o P1-B (servidor ACP de `mcode`) o ambos en este orden?
  2. ¿Se acepta añadir métodos aditivos a `mcd/1` (`session.fork`, `session.messages`, inbox/revert) actualizando `MCD_SCHEMA.md` en el mismo cambio?
  3. ¿Se requiere `mcode-http` fail-closed (501 tipado) en rutas no implementadas en lugar de `data: []` actual, aunque cambie respuestas existentes?

---

## 9. Fuentes principales

- `mcode`: `crates/mcode-core/MCD_SCHEMA.md`, `crates/mcode-core/Cargo.toml`, `crates/mcode-daemon/src/tools.rs`, `config.rs`, `mcp.rs`, `provider.rs`, `session.rs`, `reactor.rs`, `crates/mcode-http/src/{main,auth,sse}.rs`, `docs/opencode-compat.md`, `AGENTS.md`.
- OpenCode: `/mnt/disk-c/Proyectos/opencode/packages/protocol/src/groups/*.ts`, `packages/tui/src/**`, `packages/schema/src/**`; `docs/opencode-compat.md`.
- Pi: `https://raw.githubusercontent.com/earendil-works/pi/main/packages/coding-agent/docs/{rpc,rpc-commands,json,cli,sdk,session-format,sessions,models-configuration,extensions,skills,message-types,compaction}.md`.
- Fx: `https://fx.sh/llms.txt`, `https://fx.sh/docs/using-fx/{acp,sessions,fx-ask}.md`, `https://fx.sh/docs/configure-fx/permissions.md`; `/mnt/disk-c/Proyectos/fx/src/acp/{server,workspace_binding}.zig`, `README.md`, `.fx/skills/`.
- Claude Code: `https://code.claude.com/docs/llms.txt`; `https://code.claude.com/docs/en/{sessions,headless,hooks,sub-agents,skills,mcp,claude-directory,agent-sdk/overview,agent-sdk/sessions,agent-sdk/streaming-output}.md`.
- Antigravity: `https://antigravity.google/docs/llms.txt`; `https://antigravity.google/docs/{cli/headless,cli/modes,cli/using,ide/extensions/acp,sdk/overview,hooks,subagents,skills,mcp,permissions,plugins}.md`; `/mnt/disk-c/Proyectos/openbot/agent-antigravity/src/main.py`.
- DeepSeek Harness: `/mnt/disk-c/Proyectos/deepseek-harness/{docs/architecture.md,docs/cli-help.md,docs/api-gateway.md,docs/user/develop/basic/index.md,packages/util/official-bundles/README.md,packages/acp/acp/README.md,packages/sdk/protocol/README.md,packages/subagent/subagent-acp/src/index.ts,packages/computer-use/cua-mcp/README.md}`.
