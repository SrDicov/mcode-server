# Investigación de compatibilidad OpenCode ↔ `mcd/1` (`crates/mcode-http`)

Este documento resume la inspección directa de `/mnt/disk-c/Proyectos/opencode` (`2.5.1`), la documentación oficial de OpenCode Server y `alvarolorentedev/opencode-mobile`, contrastado con el contrato congelado [`crates/mcode-core/MCD_SCHEMA.md`](../crates/mcode-core/MCD_SCHEMA.md) y `mcode-daemon`, antes de escribir código en `crates/mcode-http`. El checkout local está en `dev` 2.5.1 (2026-12-14); la referencia vigente es el tag `v2.6.6` de `anomalyco/opencode` y el binario `opencode v2.6.6`: el delta y las decisiones tomadas están en la sección 0.

## 0. Actualización a OpenCode 2.6.6 (2026-12-20)

Estado actual (2026-12-20): `crates/mcode-http/src/main.rs` declara `OPENCODE_COMPAT_VERSION = "2.6.6"`; `GET /api/info`, `GET /global/health`, `GET /api/health` y `GET /openapi.json` reportan `2.6.6`. Verificado contra los tags `v2.6.4` y `v2.6.6` y el binario local `opencode v2.6.6`; la TUI `opencode v2.6.6` conecta con `opencode --server` + `OPENCODE_PASSWORD` sin aviso de versión. Delta de contrato `v2.6.4` → `v2.6.6` (revisado en copia aparte de `anomalyco/opencode`): el conjunto de operaciones OpenAPI es idéntico (217); sólo cambia `plugin.gui` (query opcional `include=files`, respuesta `Plugin.GuiBundle` con `files?`/`filesError?`; sigue 501) y `session.permission.list` devuelve 200 `{"data":[]}` para una sesión sin capabilities vivas (p. ej. worktree borrado) sin arrancarla (`packages/server/src/handlers/permission.ts`), implementado comprobando `<state_dir>/sessions/<name>` en disco antes de `permissions.get` (alias v1 `GET /session/:id/permission` → `[]`). El resto del delta (core/session runner, TUI `dialog-model`, modelos de proveedor) no cambia el contrato HTTP.

### 0.1 TIER 1 (2026-12-20): GET reales/vacíos honestos y 501 con `hint`

Sin métodos nuevos `mcd/1` (contrato congelado): solo lectura bajo `--workdir`/`sessions/`/`media/`/`titles/` (Landlock) y respuestas 501 tipadas con `message` específico + `hint` accionable (`crates/mcode-http/src/main.rs`, `send_unsupported` + `unsupported_surface`). Matriz de las 217 operaciones OpenAPI 2.6.6:

| Superficie | Implementación `mcode-http` | Estado | Fuente OpenCode v2.6.6 |
|---|---|---|---|
| `GET /api/vcs` | Lee `.git` sin ejecutar `git`: `HEAD` → `branch.current`, remoto primario (`origin` > único > `upstream` > primero) `refs/remotes/<r>/HEAD` → `branch.default`, si no `init.defaultBranch` (sólo si existe en `refs/heads`), si no `main`/`master`; `provider: "git"` o `{branch:{}}` sin repo. `refs/heads` recorre subdirectorios y `packed-refs`; ignora symlinks | 🟡 real solo `GET`; status/diff/branch/base/init → 501 | `packages/core/src/plugin/vcs/git.ts` (`info`, `branch`, `defaultBranch`), `packages/server/src/handlers/vcs.ts` |
| `GET /api/worktree?projectID=` | Lista `Worktree.List` = raíz canónica (`strategy` omitido) + worktrees enlazados leídos de `.git/worktrees/*/gitdir` (`strategy: "git"`); 400 sin `projectID`, 404 si no es `prj_mcode`; sin repo → `[]` | 🟡 real `GET`; create/remove/refresh → 501 | `packages/core/src/worktree.ts:315-370`, `packages/core/src/worktree/git.ts`, `packages/server/src/handlers/worktree.ts` |
| `GET /api/skill` | Escanea bajo `--workdir` raíces `.opencode/skill`, `.opencode/skills`, `.claude/skills`, `.agents/skills`, `.mcode/skills` buscando `<dir>/SKILL.md` (máx 32, 256 KiB, sin symlinks): `id` = nombre de carpeta, `name`/`description` del frontmatter, `content` = cuerpo Markdown tras `---`; ETag débil/304 | 🟡 real de solo lectura; dirs globales/URL/`*.md` raíz/config skills fuera de Landlock; `GET /api/experimental/skill/*` y `POST /api/session/:id/skill` → 501 | `packages/core/src/config/plugin/{skill,skill-scan,skill-file}.ts`, `packages/server/src/handlers/skill.ts` |
| `GET /api/shell` | 200 `{location, data:[]}`: `mcode-http` no expone runtime de shells ni puede `execve` (seccomp) | 🟡 vacío honesto; `POST /api/shell` y `POST /api/session/:id/shell` → 501 con hint a tool `bash` por `prompt` | `packages/protocol/src/groups/shell.ts`, `packages/server/src/handlers/shell.ts` |
| `GET /api/pty` | 200 `{location, data:[]}`: sin servicio PTY | 🟡 vacío honesto; `POST /api/pty` y `experimental/persistent-pty/*` → 501 | `packages/protocol/src/groups/pty.ts` |
| `GET /api/form` | 200 `{location, data:[]}`: mcode nunca emite forms | 🟡 vacío honesto; mutaciones y `session/:id/form/*` → 501 | `packages/protocol/src/groups/form.ts`; `packages/core/src/session/form*` |
| `GET /api/reference` | 200 `{location, data:[]}`: OpenCode sólo carga referencias desde config, que mcode no incluye | 🟡 vacío honesto; resto `/api/reference/*` → 501 | `packages/core/src/reference.ts`, `packages/server/src/handlers/reference.ts` |
| `GET /api/plugin` | 200 `{location, data:[]}`: `mcode-http` no carga plugins de servidor OpenCode (`plugin/gui|check|update` → 501; `2.6.6 include=files` incluido) | 🟡 vacío honesto; gestión → 501 | `packages/server/src/handlers/plugin.ts`, `packages/schema/src/plugin.ts` |
| `GET /api/permission/saved` | 200 `{data:[]}`: los permisos de mcode son reglas de `config.json`, no aprobaciones guardadas | 🟡 vacío honesto; `DELETE/PATCH /api/permission/saved/:id` → 501 | `packages/server/src/handlers/permission.ts` |
| `GET /api/experimental/job` | 200 `{data:[]}`: los turnos corren inline en su sesión, no hay registro de jobs | 🟡 vacío honesto; `POST /api/experimental/job/:id/cancel` y `session/background` → 501 | `packages/protocol/src/groups/job.ts` |
| `GET /api/mcp/resource` | 200 `{location, data:{resources:[], templates:[]}}`: el daemon expone estado/herramientas MCP, no resources | 🟡 vacío honesto; `POST /api/experimental/mcp/:server/app/*` → 501 | `packages/protocol/src/groups/mcp.ts` (`mcp.resource.catalog`), `packages/core/src/mcp/index.ts` |
| `GET /api/experimental/migration/v1` | 200 `{"status":"completed"}`: no hay histórico V1 (SQLite) que migrar, las sesiones viven en el WAL del daemon; misma respuesta que el layer no-op de OpenCode | ✅ honesto; sin otras operaciones en el grupo `migration` | `packages/protocol/src/groups/migration.ts`, `packages/core/src/database/v1-migration.noop.ts` |
| `GET /api/session/:id/form`, `POST /api/session/:id/view` | Ya en 2.6.4: 200 `{"data":[]}` / 204 no-op; 2.6.6: `GET /api/session/:id/permission` para sesión sin directorio → 200 vacío sin crear/arrancar sesión | ✅/🟡 | `packages/server/src/handlers/{form,session,permission}.ts` |
| Chat/sesión/model/provider/config/fs/agent/command/mcp/inbox/revert/compact/fork/ETag | Implementado en P1-A/P2-A sobre `mcd/1` (ver §4 y §6) | ✅/🟡 | `packages/protocol/src/groups/*` |
| Resto P2-A (154 de 217 operaciones): mutaciones de skills/worktree/vcs/shell/pty/form/plugin/permission/saved, `rpc/*`, `credential*`, `integration/*`, `automation*`, `usage/*`, `debug/*`, `websearch*`, `experimental/{artifacts,blob,browser,config,fs,generate,location,machine,media,push,secret,skill,space,voice}` (salvo `voice/models`), sesión `move|synthetic|diff|environment|background|generate|log|context/*|permission/:id|steer`, `experimental/session/*` (salvo `wait`), `experimental/client-mcp` | 501 `{"error":"E_UNSUPPORTED","message":"<motivo específico>","hint":"<ruta soportada>"}`; nunca 200/204/lista vacía falsos | ⛔ no soportado | `packages/protocol/openapi.json` (217 operaciones), `packages/server/src/handlers/*` |

- Probe de las 217 operaciones con daemon ausente (`/tmp/opencode/opencode_264_probe.tsv` regenerado): `200:26, 400:8, 401:1, 404:8, 501:154, 503:17, 204:3`; los `503` son rutas que dependen del daemon (`mcp.list`, sesiones, fs/control) y fallan cerrado si el socket no existe. Todos los `501` llevan `message` específico y `hint`.
- Tests: `opencode_v264_tier1_readonly_surfaces` (fixture `.git` con `feature/x`, `origin/HEAD`, worktree enlazado y skills; ETag/304; 400/404 de worktree; vacíos honestos; 501 con hint) y matriz `p2a_surfaces_are_typed_unsupported_and_context_reads_wal` actualizada (`crates/mcode-http/tests/http.rs`).
- TIER 2 (requiere confirmación explícita y métodos nuevos `mcd/1` + `MCD_SCHEMA.md`): flujo de forms, mutaciones de worktree, shell/pty real, skills de directorios globales vía daemon, permisos guardados, jobs/automation, credenciales/integraciones.

Delta de contrato 2.5.1 → 2.6.4 (histórico, 2026-12-19):

Delta de contrato 2.5.1 → 2.6.4 y decisión en `mcode-http`:

- **Endpoints nuevos** (5, según `packages/protocol/openapi.json`):
  - `GET /api/experimental/session/:sessionID/asset` (session assets; en OpenCode está tras el flag `session_asset`, apagado por defecto → 503): 501 `E_UNSUPPORTED` por prefijo `/api/experimental/session/`.
  - `PATCH /api/experimental/automation/:automationID`: 501 (automation no soportado).
  - `POST /api/experimental/generate/speech` y `POST /api/experimental/generate/transcription`: 501 (`mcode-daemon` no genera voz; prefijo `/api/experimental/generate`).
  - `POST /api/experimental/location/scratch` (flag `no_project`): 501 (workdir global fijo; prefijo `/api/experimental/location`).
- **`session.view`** (`POST /api/session/:sessionID/view`, payload `{ "idle": <millis> }`, ya existía en 2.5.1): antes 501; ahora **204 No Content** si la sesión existe (mcode no tiene estado `unread`/badges que marcar; no-op semántico), 400 si el payload no trae `idle` numérico, 404 si la sesión no existe en disco. La TUI 2.6.4 lo llama al mostrar una sesión (`packages/tui/src/context/session-tabs.tsx`).
- **`session.form.list`** (`GET /api/session/:sessionID/form`): antes 501; ahora **200 `{"data":[]}`** si la sesión existe (mcode-daemon no produce forms), 404 si no existe. `POST /form`, `GET/DELETE /form/:id` y `POST /form/:id/reply` siguen 501: no hay productor de forms (preguntas estructuradas) sobre `mcd/1`.
- **Plugin RPC** (`POST /api/rpc/:rpcID/:method`): 501 `E_UNSUPPORTED` (la TUI llama `opencode.goal/get` y `experimental.browser/attach`; no hay plugins RPC en `mcode`).
- **Superficies 2.6.4 no soportadas** ahora devuelven 501 tipado en vez de 404: `/api/plugin/*` (`/api/plugin/gui` pasó de bundle a manifest Psychoscript), `/api/vcs*`, `/api/debug*`, `/api/websearch*`, `/api/permission/saved*`, `/api/skill*`, `/api/reference*`, sesión `GET /permission/:requestID`, y los grupos experimentales (los `GET` de listado reales/vacíos están en §0.1; mutaciones y subrutas siguen 501) `artifacts`, `blob`, `browser`, `config`, `fs`, `generate`, `location`, `machine`, `media`, `secret`, `skill`, `space`, `voice` (excepto `GET /api/experimental/voice/models`, que sigue 200) y `push` no implementado.
- **ETag débil + 304** (nuevo middleware `packages/server/src/middleware/etag.ts` en 2.6.x): `send_json_bytes` calcula `ETag: W/"<sha256-base64url>"` para GET 200 JSON ≤ 2 MiB en `/api/config`, `/api/config/shell`, `/api/model`, `/api/provider`, `/api/agent`, `/api/skill`, `/api/project` y `/api/location`; responde con `Cache-Control: no-cache` y `Vary: Accept-Encoding, Authorization, X-OpenCode-Directory`; si `If-None-Match` coincide (comparación débil RFC 9110, listas y `*`) devuelve `304 Not Modified` sin cuerpo. El resto conserva `Cache-Control: no-store`. `GET /api/project` usa un timestamp estable (`start_wall_ms`) para que el validador sea útil entre requests.
- **Cambios aditivos sin impacto en `mcode-http`**: `credentialID` opcional en `Session.Message.Assistant`, `Step` y `CompactionCompleted`; `Model.Type "speech"`, `Model.Info.realtime`, `experimental.defaultVariant`, `discovery` en config de provider; `session.generate` acepta `files`/`skills` (sigue 501); pairing `GET /auth/connect/:code` redirige a `/#pair=<code>` sin cookie para navegador y devuelve `{token}` con `Accept: application/json` (ya implementado sin cookies).
- **Pendiente/limitación conocida**: sin `session.asset`, sin generación de voz/transcripción, sin automation update, sin scratch locations, sin plugin RPC, sin mutaciones de forms; sin ETag en `/api/fs/*`, blob/media ni compresión gzip de `/api/event`. Todo lo no soportado responde 501 tipado (nunca éxito vacío) salvo los catálogos anteriores.
- **Chequeo de drift**: `scripts/check_opencode_compat.sh` compara `OPENCODE_COMPAT_VERSION` con `opencode --version` (si está instalado); sale 1 si difieren.

---

## 1. Hallazgo principal: coexisten dos generaciones de API OpenCode (`v1` vs `v2.5.1`)

La base local `/mnt/disk-c/Proyectos/opencode` corresponde a **OpenCode 2.5.1** (`package.json:5`), escrita con Effect HTTP API + Rune Web (Rust/WASM). Sin embargo, parte del ecosistema heredado (`@opencode-ai/sdk/v2`, la documentación clásica `opencode.ai/docs/server` y clientes antiguos) utiliza rutas raíz sin prefijo `/api`, mientras que clientes recientes (TUI 2.5, Rune Web y versiones v2 de `opencode-mobile`) usan rutas bajo `/api/*`.

Como ambos árboles de rutas tienen prefijos disjuntos (`/...` frente a `/api/...`), `mcode-http` puede exponer el subconjunto MVP de **ambas** variantes sin colisión de rutas, siempre separando la serialización de sus esquemas JSON.

### 1.1 Endpoints reales observados

| Capacidad | OpenCode v1 / SDK clásico (`opencode.ai/docs/server`, `v1` schemas) | OpenCode v2.5.1 (`/mnt/disk-c/Proyectos/opencode`) | Usado realmente por clientes objetivo |
|---|---|---|---|
| Salud / Info | `GET /global/health` → `{ healthy: true, version }` | `GET /api/info` → `ServerInfo` (`version`, `pid`, `hostname?`, `urls`, `paths: { tmp }`, `capabilities?`) | **Sí** (`opencode-mobile` sondea `/api/info`, `/api/health`, `/global/health`; CLI usa `/api/info` en `service-probe.ts:59`) |
| SSE stream | `GET /event` (`{ type, properties }`) y `GET /global/event` (`{ directory?, payload: { type, properties } }`) | `GET /api/event` (`data: V2Event\n\n`, empieza con `server.connected` + `: heartbeat\n\n` cada 15 s; `event-feed.ts:43`, `handlers/event.ts:18-28`) | **Sí** (streaming en tiempo real) |
| Sesiones | `GET /session` (array), `POST /session`, `GET/PATCH/DELETE /session/:id` | `GET /api/session` (`{ data, cursor }`), `POST /api/session` (`{ data }`), `GET /api/session/:sessionID` (`{ data }`), `PATCH` / `DELETE` → `204` (`groups/session.ts:146-366`) | **Sí** (Móvil, Web UI, TUI) |
| Agente / modelo de sesión | — | `POST /api/session/:sessionID/agent` (`{ agent }` → `204`), `POST /api/session/:sessionID/model` (`{ model: { id, providerID, variant? } }` → `204`; `groups/session.ts`) | **Sí** (`opencode-mobile` los envía en `promptInbox.prepare`; el modelo llama a `model.set`) |
| Inbox de sesión | — | `GET /api/session/:sessionID/inbox` (`{ data: SessionInboxInfo[] }`) | **Sí** (Móvil; `mcode-http` devuelve `[]`) |
| Diffs de sesión | — | `GET /api/session/:sessionID/diff` (`{ data: FileDiff[] }`) | **Sí** (Móvil; `mcode-http` devuelve `[]`) |
| Mensajes | `GET /session/:id/message` (`[{ info, parts }]`) | `GET /api/session/:sessionID/message` (`{ data: PublicSessionMessage[], cursor }`), `GET /api/session/:sessionID/message/:messageID` (`{ data }`) (`groups/message.ts:102`, `groups/session.ts:840`) | **Sí** (cargar historial) |
| Enviar prompt | `POST /session/:id/message` (síncrono `{ info, parts }`), `POST /session/:id/prompt_async` (`204 No Content`) | `POST /api/session/:sessionID/prompt` (asíncrono en cola, devuelve `{ data: SessionInbox.User }` y emite resultado por SSE; `groups/session.ts:383-413`) | **Sí** (Móvil, Web UI, TUI) |
| Interrumpir turno | `POST /session/:id/abort` | `POST /api/session/:sessionID/interrupt` (`groups/session.ts:802`) | **Sí** (botón Stop) |
| Permisos | `POST /session/:id/permissions/:permissionID` (`{ response }`) | `GET /api/session/:sessionID/permission`, `POST /api/session/:sessionID/permission/:requestID/reply` (`{ decision: "once"|"always"|"reject", message? }`, `204`; `groups/permission.ts:118-160`) | **Sí** (aprobar/denegar `ask`) |
| Ubicación / Proyecto | `GET /project`, `GET /project/current`, `GET /path` | `GET /api/location` (`{ directory, project: { id, directory, canonical } }`), `GET /api/project` (`groups/location.ts:39`, `groups/project.ts:17`) | **Sí** (cabecera/contexto) |
| Proveedores / Modelos | `GET /provider`, `GET /config/providers` | `GET /api/provider`, `GET /api/model`, `GET /api/config` (`groups/provider.ts:10`, `groups/model.ts:17`, `groups/config.ts:9`) | **Sí** (selector de modelo) |
| Pairing / QR | `POST /api/pair`, `GET /auth/connect/:code` | `POST /api/pair` (`{ code, expires_in }`), `GET /auth/connect/:code` (JSON `{ token }` o redirect `/#pair=<code>` para navegador; `groups/server.ts:56-79`, `handlers/server.ts:37-57`) | **Sí** (`mcode-http --pair` imprime link + QR; token HMAC aceptado como password Basic; `mcode-http` añade `POST /api/pair` + `GET /auth/connect/:code`) |
| Fuera de chat MVP | `/tui/*`, `/lsp`, `/formatter`, `/mcp`, `/find/*`, `/file/*`, `/session/:id/shell` | `/api/pty/*`, `/api/experimental/*`, `/api/mcp/*`, `/api/fs/*`, `/api/shell/*`, `/api/vcs/*`, `/api/form/*`, `/api/push/*` | **No en MVP** |

### 1.2 Autenticación HTTP Basic (verificado en `packages/server/src/auth.ts` y `middleware/authorization.ts`)

- **Credenciales por defecto:** usuario fijo `"opencode"` (`auth.ts:22`) y password servidor (`OPENCODE_SERVER_PASSWORD`, equivalente a `MCODE_HTTP_PASSWORD`). Se comparan hashes SHA-256 en tiempo constante (`auth.ts:35-37`).
- **Query / Tokens:** además de `Authorization: Basic <base64(user:pass)>`, OpenCode acepta `?auth_token=<base64>` (`authorization.ts:20,56-61`) para canales donde el navegador no puede fijar cabeceras.
- **Detalle importante de navegador (`authorization.ts:68-78`):** `401` envía `WWW-Authenticate: Basic realm="Secure Area"` solo cuando `Sec-Fetch-Mode` falta o es `"navigate"`, evitando diálogos nativos de navegador durante llamadas `fetch`.
- **Tokens de pairing:** formato `<unix_seconds>.<hmac_sha256_b64url>` (`auth.ts:54-59,101-104`). Al usar solo conexión manual URL + usuario + password en el MVP, no se requiere estado de pairing de un solo uso salvo si se habilita QR posteriormente.

### 1.3 Web UI y CLI (`opencode --server`)

- **Web UI en OpenCode 2.5.1:** `packages/cli/src/services/web-ui.ts` y `packages/cli/src/app-assets.ts` revelan que la Web UI actual es **Rune Web** (`app.js`, `app_bg.wasm`, `boot.js`, `highlights.wasm`, `mermaid.wasm`, `spell.wasm`), compilada desde `packages/desktop/apps/web` hacia `packages/desktop/target/web` (directorio no precompilado en el repo y distinto de un bundle `node_modules/@opencode-ai/web`).
  - **Decisión propuesta:** `mcode-http` **NO embebe ni sirve assets estáticos de Web UI en el MVP** (rompería el presupuesto `≤ 8 MiB USS` y añadiría superficie MIME/CSP). Si se usa Web UI, se sirve mediante proxy inverso (`caddy`/`nginx`) delante de `mcode-http` con proxy a `/api/*` y `/auth/*`.
- **CLI / TUI (`packages/cli/src/commands/commands.ts:22-28`):** en OpenCode 2.5.1 el attach remoto se realiza con `opencode --server http(s)://<host>:<port>` (flag global `Server`), además de `service-probe.ts:59` sondeando `GET /api/info`.

---

## 2. Tipos TypeScript clave y eventos SSE (`v1` vs `v2`)

### 2.1 OpenCode v2.5.1 (`packages/schema/src/`)

- **IDs (`session-id.ts:5-11`, `session-message.ts:22-29`, `permission.ts:10-15`):** prefijos estrictos `ses_...`, `msg_...`, `per_...`.
- **`Session.Info` (`packages/schema/src/session.ts:32-63`):**
  ```ts
  {
    id: "ses_...",
    projectID: string,
    agent?: string,
    model?: { id: string, providerID: string, variant?: string },
    cost: number,
    tokens: { input: number, output: number, reasoning: number, cache: { read: number, write: number } }, // token-usage.ts
    outcome?: "succeeded" | "failed" | "interrupted",
    time: { created: number, updated: number, busy?: number, idle?: number },
    title?: string,
    location: { directory: string }
  }
  ```
- **`Session.Message.Info` (`packages/schema/src/session-message.ts:78-257`):**
  - Usuario (`type: "user"`): `{ id, type: "user", time: { created }, text: string }`
  - Asistente (`type: "assistant"`): `{ id, type: "assistant", agent, model: { id, providerID }, content: AssistantContent[], finish?, cost?, tokens?, error?, time: { created, firstToken?, streamed?, completed? } }`
  - Nota crítica verificada en `session-message.ts:234`: **v2 usa `content: Array<Text | Reasoning | Tool>`** (`{ type: "text", text }` / `{ type: "reasoning", text }` / `{ type: "tool", id, name, state }`), **no** `parts`.
- **Eventos SSE v2 (`packages/schema/src/event-manifest.ts`, `session-event.ts`, `session-status-event.ts`, `permission.ts`):**
  - Frame SSE (`event-feed.ts:43-45`): `data: {"id":"evt_...","type":"...","location":{"directory":"..."},"data":{...}}\n\n`
  - Flujo mínimo:
    - `server.connected` `{ stream }`
    - `session.created` / `session.renamed` / `session.deleted`
    - `session.status` `{ sessionID, status: { type: "busy" | "idle" } }` y `session.execution.started` / `succeeded` / `failed` / `interrupted`
    - `session.step.started` / `ended` / `failed` (`{ sessionID, assistantMessageID, ... }`)
    - `session.reasoning.started` / `delta` (`{ delta }`) / `ended` (`{ text }`)
    - `session.text.started` / `delta` (`{ delta }`) / `ended` (`{ text }`)
    - `session.tool.input.started` / `delta` / `ended`, `session.tool.called` / `success` / `failed`
    - `permission.asked` (`{ id, sessionID, action, resources, message? }`), `permission.replied` (`{ sessionID, requestID, reply }`)

### 2.2 OpenCode v1 (`packages/schema/src/v1/{session,permission}.ts`)

- **`SessionV1.Info` (`v1/session.ts:534-559`):** `{ id, slug, projectID, directory, title?, version, time: { created, updated } }`.
- **Mensajes (`v1`):** lista de `{ info: SessionV1.User | SessionV1.Assistant, parts: SessionV1.Part[] }`, donde `User` tiene `role: "user"` y `Assistant` tiene `role: "assistant", parentID, modelID, providerID, cost, tokens, finish?`, y los textos/herramientas viven en `parts` (`TextPart`, `ReasoningPart`, `ToolPart`) con `id: "prt_..."`.
- **Eventos SSE v1 (`v1/session.ts:563-666`, `v1/permission.ts:61-65`):**
  - En `/event`: `data: {"type":"...","properties":{...}}\n\n`; en `/global/event`: `data: {"directory":"...","payload":{"type":"...","properties":{...}}}\n\n`.
  - `server.connected` (`{}`), `session.created` / `updated` / `deleted` (`{ info }`), `session.status` / `session.idle`, `message.updated` (`{ info }`), `message.part.updated` (`{ part, time }`), `message.part.delta` (`{ sessionID, messageID, partID, field, delta }`), `permission.asked`, `permission.replied`.

---

### 3.1 Brechas reales detectadas frente a `mcd/1` y `mcode-daemon`

Al auditar [`MCD_SCHEMA.md`](../crates/mcode-core/MCD_SCHEMA.md), `crates/mcode-core/src/mcd.rs`, `crates/mcode-daemon/src/reactor.rs` y `crates/mcode-daemon/src/session.rs` aparecen **4 restricciones reales** resueltas del siguiente modo:

1. **Sin método RPC para leer mensajes del WAL (`GET /session/:id/message`, decisión A1 aprobada):**
   - `mcd/1` no tiene `session.messages` ni `session.history`. `audit.tail` devuelve eventos `KIND_AUDIT`, no `TranscriptMsg`, y `session.open` solo devuelve `{ session_id, name, model, effort, wal_bytes, queue_len, max_queue }`.
   - Además, `session.list` lista sesiones en disco con `session_id = 0` si están cerradas (`reactor.rs:1675-1683`), y `SessionManager` limita a `MAX_SESSIONS = 32` sesiones abiertas simultáneas (`E_BUSY`). `mcode-http` abre sesiones perezosamente y mapea `ses_<name>` ↔ nombre de sesión `mcd/1` (sanitizando títulos libres a `[A-Za-z0-9._-]`, 1..=64).
   - **Solución aprobada (A1):** `mcode-http` lee solo-lectura `<state_dir>/sessions/<name>/events.wal` con `mcode_core::wal::WalRecordHeader::decode` (`RecordKind::Msg`, `RecordKind::ModelSet`, `RecordKind::TurnStart`) bajo demanda en `GET */session/:id/message*`, validando caché por `(inode, mtime_ns, size)` para reabrir desde cero cuando el daemon compacte y reemplace `events.wal` atómicamente. Landlock permite lectura **únicamente** de `<state_dir>/sessions/` y `<state_dir>/media/` (nunca de `<state_dir>` raíz ni `~/.mcode/auth`).

2. **`turn.delta` no incluye `session_id` y `reactor.rs` aún no emite `BlockKind::ToolStatus`:**
   - `turn.delta` (`MCD_SCHEMA.md:40`) emite `{ turn_id, seq, block }`. Además, `reactor.rs:2514-2582` actualmente **solo** emite `BlockKind::Reasoning` y `BlockKind::Text`, nunca `BlockKind::ToolStatus` ni `turn.tool_start`/`turn.tool_done`.
   - **Limitación conocida del MVP:** los eventos `session.tool.*` (v2) / `ToolPart` (v1) se sintetizan en tiempo real únicamente cuando llegan `permissions.prompt` (`tool` + `subject`) y al completarse mensajes en WAL (`tool_calls` + `role: "tool"`); las herramientas aprobadas automáticamente sin `ask` no emiten progreso intermedio por `mcd/1`.
   - **Atribución de `session_id` sin tocar daemon:** `mcode-http` mantiene un pool acotado LRU de `UnixStream` por sesión activamente observada (máx. 8 conexiones concurrentes `< MAX_SESSIONS = 32`) más 1 conexión de control (`health`/`session.list`/`session.create`), de modo que cada `turn.delta` entrante queda atribuido inequívocamente a su `session_id`.

3. **Mapeo de modelo (`model`) y `workdir` (`GET /project`, `/path`, `/api/location`):**
   - `session.open` / `session.list` devuelven `model` y `effort`. `mcode-http` rellena `model: { id, providerID: "mcode" }` en v2 y `modelID` + `providerID: "mcode"` en v1.
   - `health` y `session.open` no devuelven `--workdir`, por lo que `mcode-http` acepta `--workdir PATH` / `MCODE_WORKDIR` (por defecto `.`).

4. **Limpieza del árbol previo:** `crates/mcode-daemon/src/media.rs` revertido a `fd555450` (`cargo test --workspace` verde) antes de añadir `crates/mcode-http`.

---

## 4. Decisiones aprobadas para el MVP de `crates/mcode-http`

1. **Superficie de rutas dual (`B1`):** soportar simultáneamente el subconjunto chat/permisos en **v2 (`/api/*`)** (`GET /api/info`, `GET /api/event`, `GET /api/location`, `GET /api/project`, `GET /api/provider`, `GET /api/model`, `GET /api/config`, `GET /api/session`, `POST /api/session`, `GET/PATCH/DELETE /api/session/:id`, `POST /api/session/:id/agent`, `POST /api/session/:id/model`, `GET /api/session/:id/inbox`, `GET /api/session/:id/diff`, `POST /api/session/:id/prompt`, `POST /api/session/:id/interrupt`, `GET /api/session/:id/message`, `GET /api/session/:id/message/:messageID`, `GET /api/session/:id/permission`, `POST /api/session/:id/permission/:requestID/reply`) y **aliases v1 (`/...`)** (`GET /global/health`, `GET /api/health`, `GET /event`, `GET /global/event`, `GET /project`, `GET /project/current`, `GET /path`, `GET /provider`, `GET /config/providers`, `GET/POST /session`, `GET/PATCH/DELETE /session/:id`, `GET/POST /session/:id/message`, `POST /session/:id/prompt_async`, `POST /session/:id/abort`, `POST /session/:id/permissions/:permissionID`).
2. **Web UI assets:** **no** servidos desde `mcode-http` en el MVP; proxy inverso externo si se requiere Rune Web.
3. **Auth y transporte (`C1`):** HTTP plano (TLS vía Tailscale / túnel SSH / reverse proxy externo). Basic Auth (`MCODE_HTTP_PASSWORD` o `MCODE_HTTP_PASSWORD_FILE` `0600` regular file, usuario `MCODE_HTTP_USERNAME` `"opencode"` por defecto, también `?auth_token=<base64>`) con hash SHA-256 comparado en tiempo constante; **fail-closed** al arrancar si el bind no es loopback (`127.0.0.1` / `::1`) y falta contraseña. Respuestas `401` incluyen `WWW-Authenticate: Basic realm="Secure Area"` solo cuando `Sec-Fetch-Mode` falta o es `"navigate"`. Pairing: `POST /api/pair` (autenticado, códigos de 16 bytes aleatorios, TTL 300 s, un solo uso, máx. 64 pendientes) y `GET /auth/connect/:code` (sin auth; JSON `{ token }` para apps, redirect `/#pair=<code>` para navegador); el token es `<expiry>.<hmac-sha256>` derivado de la contraseña con el mismo formato que OpenCode y se acepta como password Basic mientras no cambie la contraseña. `mcode-http --pair` consulta el servidor en marcha e imprime link + QR de terminal.
4. **Confinamiento y memoria:** binario separado `mcode-http` en `Cargo.toml`, sin `tokio`/`hyper`/`reqwest`/`serde_json::Value` en ruta caliente, auto-confinamiento `Landlock` (RO solo a `MCODE_STATE_DIR/sessions/` y `MCODE_STATE_DIR/media/`, RW solo al directorio privado `MCODE_STATE_DIR/titles/` para títulos OpenCode, lectura mínima runtime, sin acceso a `auth`) + `seccomp` no-exec tras enlazar socket TCP/Unix, techo `≤ 8 MiB USS`.

## 5. Adjuntos (imágenes, PDF y audio) de punta a punta

- **Entrada HTTP:** `POST /api/session/:id/prompt` acepta `files: [{ uri, name }]` donde `uri` es una data URL base64 (`data:<mime>;base64,...`) o `{ data, mime, name }`; máximo 8 archivos y 16 MiB por archivo (`MAX_HTTP_BODY = 16 MiB`). `http(s)://` y `media:` no se descargan/sirven en ingesta y devuelven `400`. `POST /session/:id/message` y `prompt_async` (v1) aceptan `parts[].type == "file"` con la misma data URL. El prompt puede ir vacío si hay adjuntos.
- **Transporte:** `mcode-http` crea un `memfd` sellado por archivo y lo envía al daemon en `media.ingest` por `SCM_RIGHTS`; el daemon valida magic bytes/tamaño y responde `{ media_id, mime, size }`. Con los ids ingestados envía `turn.send` con `media_ids` (hasta 8).
- **Persistencia y upstream:** el WAL guarda `MediaRef { id, mime, name?, size }` en el mensaje de usuario; `provider.rs` arma `content` multimodal (`image_url` data URL para imagen, `input_audio` para audio wav/mp3/ogg/flac, extracción de texto para PDF). Las capacidades por modelo viven en `mcode_core::model_caps` (desconocidos = solo texto). Un modelo sin la modalidad rechaza el `turn.send` con `E_UNSUPPORTED` (`501` HTTP) antes de encolar; en historial un mensaje antiguo de un modelo sin soporte se degrada a placeholder textual.
- **Historial:** `GET /api/session/:id/message` devuelve `files: [{ mime, name, data?, bytes? }]` en mensajes de usuario (v2) y `parts[].type == "file"` (v1), leyendo `<state_dir>/media/<id>.bin` con `O_NOFOLLOW` y tope 16 MiB. Si el blob caducó por TTL (24 h), se devuelve el chip sin `data`.

## 5b. Superficies P2-A (worktree, shell/PTY, MCP, jobs, forms, etc.)

- `GET /api/session/:id/context` → 200 con los mensajes del contexto activo (reutiliza la lectura WAL).
- `GET /api/mcp` → 200 con `{location:{directory}, data:[{name, status:{status:"connected"|"pending"|"failed", error?}}]}` desde el método aditivo `mcd/1` `mcp.list` (solo servidores MCP globales de `config.json`; no expone command/env). `connected` = cliente vivo en algún contexto de herramientas de sesión; `failed` = error de arranque/conexión; `pending` = configurado pero aún sin contexto de sesión que lo arranque; servidores más allá de `MAX_SERVERS=8` se reportan `failed`. Cada consulta refresca el estado con `try_wait()` del hijo MCP (un proceso muerto en reposo pasa a `failed`).
- `/api/experimental/mcp/:server/{connect,disconnect}` y add/remove responden **501** con mensaje específico: la configuración MCP es estática (global-only) y cada sesión arranca sus servidores al inicializar su contexto de herramientas; no hay toggle runtime.
- `POST /api/session/:id/shell` responde **501** tipado e indica usar `POST /api/session/:id/prompt` con la tool `bash` (no existe ejecución directa de shell en `mcd/1`; el turno pasa por permisos/confinamiento).
- Superficies P2-A de solo lectura (2026-12-20, ver §0.1): `GET /api/vcs` (`.git` leído como ficheros, sin `execve`), `GET /api/worktree?projectID=` (raíz + `.git/worktrees/*/gitdir`), `GET /api/skill` (scan de `SKILL.md` bajo `--workdir`, ETag/304), `GET /api/experimental/migration/v1` (`{"status":"completed"}`: no hay histórico V1), y listados honestos vacíos `GET /api/shell`, `/api/pty`, `/api/form`, `/api/reference`, `/api/plugin`, `/api/permission/saved`, `/api/experimental/job`, `/api/mcp/resource` (más `voice/models`, `experimental/push` y `experimental/flag` estáticos).
- El resto de rutas avanzadas conocidas de OpenCode 2.6.6 (mutaciones de worktree/skills/vcs/shell/pty/form/plugin/permisos, `rpc/*`, `credential*`, `integration/*`, `automation*`, `usage/*`, `debug/*`, `websearch*`, `experimental/{artifacts,blob,browser,config,fs,generate,location,machine,media,push,secret,skill,space,voice}`, `client-mcp`, `session/{move,synthetic,diff,environment,background,generate,log,context/*,permission/:id}` y `steer`, `experimental/session/*` salvo `wait`) responde **501** con `{"error":"E_UNSUPPORTED","message":"<motivo específico>","hint":"<ruta soportada>"}`; nunca una lista vacía ni un 204 falsos. Se centraliza en `send_unsupported` + `unsupported_surface` (`crates/mcode-http/src/main.rs`).
- Motivo: esas superficies exigen escritura git en `--workdir`, ejecución de procesos/PTY (`execve` bloqueado por seccomp), estado de plugins/credenciales/forms o métodos `mcd/1` nuevos (TIER 2); se prefirió fallar cerrado y tipado antes que ensanchar el confinamiento o mentir al TUI. Test de matriz: `crates/mcode-http/tests/http.rs`.

## 6. Inventario de modelos/proveedor/agente/fs (schema 2.5.1)

Fuente de verdad de los campos: `packages/schema/src/{model,provider,agent,filesystem,location}.ts`
y `packages/protocol/src/groups/{model,provider,agent,fs,location}.ts`. `mcode-http`
nunca inventa números: `mcode_core::model_caps::ModelSpec` es la tabla estática
por modelo y el catálogo del daemon (`model.list`, descubierto best-effort de
`/models` + `/api/public/models` del proveedor al primer `model.list`; `MCODE_DISCOVER=0`
lo desactiva) es el fallback para ids desconocidos.

- `GET /api/model` → `Location.response(Model.Info[])`: `id, modelID, providerID,
  name, capabilities{tools,input,output,temperature?}, variants[Variant],
  time{released}, cost[Cost], status, enabled, limit{context,input?,output}`.
  `variants` es siempre un array (no `null`), vacío si el modelo no declara
  control de esfuerzo; cada variante es `{ id, settings: { reasoningEffort } }`
  con los ids reales del catálogo (`low|high|max`, `none|high`, `minimal|...`).
  `limit.input` solo se emite si el modelo lo declara; un modelo conocido usa
  `context_window/max_output` del spec, nunca una mezcla incoherente con el
  catálogo (evita `input > context`).
- `GET /api/model/default` → `Location.response(UndefinedOr(Model.Info))`: el
  primer modelo de `model.list` (el modelo por defecto del daemon) como
  `Model.Info` completo, o `data` ausente si no hay modelos.
- `GET /api/provider[/:id]` → `Location.response(Provider.Info)` con
  `{ id, name, integrationID, activation, package:"" }` (sin `models`; el mapa de
  modelos solo existe en la respuesta v1 `GET /provider`/`/config/providers`).
- `GET /api/agent[/:id]` → `Location.response(Agent.Info[])` / `Agent.Info` con
  `{ id:"build", name, request{settings:{},headers:{},body:{}}, description,
  mode:"primary", hidden:false, permissions:[allow *, ask read *.env/*.env.*,
  allow read *.env.example] }` (default de `Agent.Info.default` del schema 2.5.1);
  404 si el id no es el agente por defecto.
- `GET /api/location` → `Location.PublicInfo` `{ directory, project{ id, directory,
  canonical } }`. `GET /api/project` → `Project.Info[]`. `GET /path` (v1) →
  `{ state, config, worktree, directory }`.
- `GET /api/fs/list?path=`, `GET /api/fs/find?query=`, `GET /api/fs/read/{path}` →
  `Location.response(FileSystem.Entry[])` (`{ path, type: file|directory }`) o
  bytes. Aceptan `location[directory]` (debe ser absoluto y resolver dentro de
  `--workdir`) y `path` absoluto o relativo; todo se canonicaliza con
  `fs::canonicalize` y debe quedar contenido en el `--workdir` (escapar o
  symlink fuera → 404). Límite aceptado: OpenCode permite `path` fuera del
  location; aquí se falla cerrado por la frontera Landlock del adapter.
- **Título de sesión** (`PATCH /api/session/:id`, `POST /api/session/:id/command`
  con `{"name":"rename"}`, título inicial de `POST /api/session` y `fork`): se
  persiste en `<state_dir>/titles/<name>.title` (fichero `0600`, escritura atómica
  `tmp + fsync + rename`, máximo 4096 B → `400` si excede; error de escritura →
  `500` en `PATCH`/`rename`). Se carga al arrancar, así que el título sobrevive
  reinicios sin renombrar la sesión en `mcd/1`, manteniendo estable el ID externo
  `ses_<name>`. `DELETE /api/session/:id` borra el sidecar. No se usa
  `session.rename` de `mcd/1` porque cambia el nombre y por tanto el ID.
- `GET /api/session/:id` tras `DELETE /api/session/:id` (204) devuelve **404**: el
  GET comprueba la existencia en disco antes de `session.open`, porque el daemon
  recrea la sesión al abrirla por nombre (`SessionManager::resolve_idx` →
  `open_or_create(name,false)`). Sin esto, un GET resucitaba sesiones borradas.
- `variant`↔`effort`: `POST /api/session/:id/model {"model":{...,"variant":"max"}}`
  (y `POST /api/session` con `model.variant`) mapea el id real a effort interno
  (`none|minimal|low→low`, `medium→medium`, `high|xhigh|max→high`) vía
  `effort.set` y responde 204; el daemon solo acepta `low|medium|high`. El
  variant elegido se conserva por sesión y se emite en `GET /api/session/:id`
  (`model.variant`) y en `session.step.started`; al reabrir una sesión sin mapa
  en memoria se deriva del spec del modelo.
