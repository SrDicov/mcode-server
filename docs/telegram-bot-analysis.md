# Análisis de `grinev/opencode-telegram-bot` frente a `mcode-tg`

Fecha: 2026-12-17. Repo analizado en solo lectura en `/tmp/opencode-telegram-bot`
(commit `3841f74`, versión `0.31.0`). Se inspeccionaron `README.md`, `AGENTS.md`,
`PRODUCT.md`, `src/` y `tests/`. No se modificó el repo clonado.

## 1. Arquitectura observada

El proyecto es TypeScript/Node 22 con `grammy`, `@grammyjs/menu`, `@opencode-ai/sdk`
(v1) y `@opencode/client` (v2). Single-user por `TELEGRAM_ALLOWED_USER_ID`. Polling
long-poll (`getUpdates`), sin webhook ni puertos entrantes. Se apoya en el servidor
OpenCode (`http://localhost:4096` o el servicio local v2) y en `better-sqlite3` solo
como caché/fallback de lectura de sesiones; el estado del bot vive en `settings.json`
(escritura atómica + `.bak`).

Siete capas (`AGENTS.md:39-47`):

| Capa | Archivos representativos | Responsabilidad |
|---|---|---|
| Bot Layer | `src/bot/index.ts`, `commands/definitions.ts`, `routers/`, `middleware/`, `callbacks/`, `menus/`, `handlers/` | Polling grammY, whitelist, stale-update, comandos, inline menus, flows |
| OpenCode Client Layer | `src/opencode/client.ts`, `events.ts`, `v2/client.ts`, `v2/events.ts`, `v2/mappers.ts` | SDK v1/v2, suscripción SSE/global, traducción v2→v1 |
| State Managers | `src/app/managers/`, `services/`, `stores/` | Sesión/proyecto/modelo/agente/variante/interacción/cola/dashboard/settings |
| Summary Pipeline | `summary-aggregation-manager.ts` (3316 líneas), `formatters/`, `streaming/`, `events/handlers/` | Agrega deltas/partes de mensaje/tool calls en mensajes Telegram editables |
| Process Manager | `src/opencode/process.ts`, `local-start.ts`, `auto-restart.ts`, `server-health.ts` | Arranca/para/reinicia `opencode serve` local |
| Runtime/CLI | `src/runtime/`, `src/cli/`, `src/cli.ts` | Modo sources/installed, bootstrap, health endpoint, CLI |
| I18n | `src/i18n/*.ts` | 14 locales, `t()` |

### 1.1 OpenCode SSE que consume

V1 (`src/opencode/events.ts`, `summary-aggregation-manager.ts:883-933`):

- `message.part.delta` (`{ sessionID, messageID, partID, field, delta }`)
- `message.updated` (`info.role`, `time.completed`, `finish`, `tokens`, `cost`, `error`)
- `message.part.updated` (`part` texto/reasoning/tool y `state`)
- `session.created`, `session.updated`, `session.status` (`busy`/`idle`), `session.idle`
- `session.compacted`, `session.error`, `session.diff`
- `question.asked`, `question.replied`, `question.rejected`
- `permission.asked`, `permission.replied`
- `server.heartbeat`

V2 (`src/opencode/v2/events.ts:303-818`) se traduce a forma V1. Eventos crudos
manejados: `server.connected` (con `restarted`), `session.created/renamed/moved/deleted`,
`session.execution.started/succeeded/interrupted/failed`, `shell.exited`,
`session.retry.scheduled`, `session.inbox.enqueued/cancelled/delivered`,
`session.step.started/ended/streamed/failed`, `session.text.*`, `session.reasoning.*`,
`session.tool.input.*`, `session.tool.called/progress/success/failed`,
`session.compaction.started/failed/ended`, `permission.asked/replied`,
`form.created/replied/cancelled`, y `rpc.opencode.goal.changed`.

### 1.2 Cómo agrega y entrega a Telegram

- El `SummaryAggregator` mantiene estado por sesión/mensaje/parte/tool/subagente y
  aplica throttling de edición (1 s el primer minuto, luego 2/5/10 s,
  `src/bot/streaming/stream-throttle.ts`).
- Responde con Markdown nativo de Telegram Rich Messages (Bot API 10.1), tablas,
  listas, matemáticas inline, imágenes Markdown y documentos-enlace; fallback a
  MarkdownV2/raw.
- El runtime (`SessionRuntimeState`) separa streams de respuesta, thinking, tool calls,
  compact progress y minimal progress, con flushes entre reply/tool/prompt para que el
  orden del chat coincida con el orden real.
- Watchdog de mensajes stale: `src/bot/middleware/stale-update.ts` descarta mensajes
  con más de 60 s (Telegram retiene updates hasta 24 h), y avisa una vez del salto tras
  una caída.

## 2. Mapa de features: `opencode-telegram-bot` vs `mcode-tg` vs `mcd/1`

Estado de `mcode-tg` en el momento de este Paso 0 (histórico; ya extendido con `/sessions`, `/new`,
`/abort`, `/rename`, `/model`, `/plan`/`/build`, adjuntos y voz — ver `docs/walkthrough.md`):

- Cliente HTTP/TLS propio (sin grammY): `getUpdates` con `allowed_updates:
  ["message","callback_query"]`, offset monotónico, whitelist `TELEGRAM_ALLOWED_USERS`,
  un pacer por chat.
- MarkdownV2 propio (`markdown_v2.rs`), streaming de `turn.delta` con edición de un
  mensaje, `turn.done`, y permisos inline (`permissions.prompt/reply`, callback
  `p:<id>:a|s|d`).
- Comandos actuales: `/start`, `/help`, `/session [nombre]`. Cualquier otro texto se
  encola en `pending_prompts` (FIFO en memoria, `MAX_PENDING_PROMPTS = 8`) y se envía
  con `turn.send` cuando el turno anterior termina.
- No implementa todavía adjuntos, voz, comandos de sesión/modelo/plan, historial,
  cola con retirada/steer, dashboard, tareas programadas ni i18n. El `hello` declara
  `media_in: ["image","pdf","audio"]`, pero no hay handler que use `media.ingest`.

Capacidades crudas de `mcd/1` disponibles hoy (`crates/mcode-core/MCD_SCHEMA.md`):
`session.open/create/list/remove/rename/compact/undo/clear`, `turn.send` con
`media_ids`, `turn.cancel`, `turn.delta`, `turn.done`, `model.list/get/set`,
`effort.set`, `plan.get/set`, `permissions.get/reply`, `media.ingest/fetch`,
`metrics.snapshot`, `health`, `logs.tail`, `audit.tail`.

| Feature | `opencode-telegram-bot` | `mcode-tg` hoy | Soporte `mcd/1` | Decisión propuesta |
|---|---|---|---|---|
| Prompt texto + streaming editado | Sí, con agregador de eventos y throttling | Sí, básico con `turn.delta` | `turn.send/delta/done` | Mantener; **P0** base |
| Permisos inline | Sí: allow once/always/reject, agrupación, espera si hay poll, outcome final en el mensaje | Sí: 3 botones, sin estado de resolución/agrupación | `permissions.prompt/reply`, `permissions.get` | **P1**: cerrar botones/outcome y stale (sin tocar daemon) |
| `/sessions` listar/buscar/cambiar | Sí, paginación y búsqueda por título/ID | Solo `/session <nombre>` | `session.list`, `session.open/create` | **P1**: `/sessions` paginado con botones inline |
| `/new` | Crea sesión y la adopta | Auto-crea `tg-<chat_id>` al abrir | `session.create` | **P1**: `/new [nombre]` con nombre único/slug |
| `/abort` | `turn.cancel` + limpia cola/poll/drafts | No existe | `turn.cancel` | **P1** |
| `/rename` | Flujo de texto con confirmación/cancel | No existe | `session.rename` | **P1** |
| Cambio de modelo | Menú por proveedor/favoritos/recientes/variantes | No existe | `model.list`, `model.set` | **P1**: selector simple `model.list` + `model.set`; variantes/effort fuera o `effort.set` P2 |
| Plan/Build | Picker de agente (Plan/Build/etc.) | No existe | `plan.get/set` | **P1**: toggle Plan/Build con botón |
| Adjuntos foto/documento | Fotos, álbumes, PDF, texto, fallback inbox local; data URL v1/v2 | No existe | `media.ingest` + `turn.send media_ids`; `media.fetch` | **P1**: `getFile` + descarga + `media.ingest` por `SCM_RIGHTS`; PDF/imagen vía daemon; texto plano se puede inyectar como prompt o dejar fallback |
| Cola de mensajes | V2 usa inbox (Queue/Steer/withdraw); V1 cola propia máx 5 / 20 MiB | FIFO en memoria máx 8; no retirable; `turn.send` durante turno activo devuelve `E_BUSY`/o el daemon encola según `MAX_QUEUE=4` | `turn.send` admite cola (`queue_len`, `max_queue=4`, `queued/queue_pos`); no hay inbox/steer | **P1/P2**: usar cola real del daemon (Queue) o mantener FIFO con botones de retirada; Steer requiere cambio de daemon → consultar |
| `/messages` listar | Lista mensajes usuario y detalle | No existe | Sin RPC de historial; `session.undo` solo deshace último turno; `mcode-http` lee WAL RO | **P2 parcial**: listar leyendo WAL RO (como `mcode-http`, requiere ampliar Landlock de `mcode-tg`) y undo del último turno; revert por mensaje/fork **no** existen sin RPC nuevo |
| `/ls` + adjuntar archivo | Navegador de archivos y "attach to next prompt" | No existe | Sin RPC de FS; `mcode-tg` está confinado | **Defer/YAGNI** salvo que se pida RPC/permiso de daemon |
| Dashboard/contexto | Teclado inferior, snapshot de métricas, coste/contexto, diff/git | No existe | `metrics.snapshot` (tokens, coste, contexto, WAL); sin diff/cambios | **P2 parcial**: métricas y modelo/sesión; archivos cambiados no hay fuente |
| `/settings` | Muchas opciones persistentes | No existe | Estado del adaptador | **P2/P3**: solo opciones que el adaptador tenga (notificaciones, modo de salida, etc.) |
| Voz → STT | Whisper-compatible (multipart o JSON base64), opcional TTS (OpenAI/ElevenLabs/Google/Edge) | No existe | No hay STT en mcd/1; es llamada externa del adaptador | **P2**: STT en adaptador (config `STT_*`); requiere proveedor/clave; TTS **defer** |
| `/commands`, `/skills` | Catálogos y ejecución | No existe | No existen en mcd/1 | **YAGNI** |
| `/projects`, `/worktree`, `/open` | Múltiples proyectos/worktrees | No existe | `mcd/1` es un único daemon/workdir | **YAGNI** |
| `/mcps`, `/goal`, `/usage`, `/opencode_start/stop/reload` | Específicos de OpenCode server | No existe | Sin equivalente; daemon supervisado por runit/mcode-up | **YAGNI** |
| Tareas programadas `/task`, `/tasklist` | Persistidas en `settings.json`, min 5 min, timeout 120 min, máx 10, `[SILENT]` | No existe | Solo `turn.send`, se puede hacer en adaptador | **P3 opcional**; bajo costo si el resto del estado ya existe |
| i18n 14 locales | Completo | Mensajes fijos en español | N/A | **Defer** (no bloquea uso móvil) |
| Rich Messages/LaTeX/imágenes/doc links | Bot API 10.1 + fallback | MarkdownV2 | N/A | **Defer/YAGNI** para el techo 8 MiB y simplicidad |
| Subagentes/preguntas/formularios | Sí (V2) | No | `mcd/1` no tiene eventos de subagente ni `question.*` | **YAGNI** hasta que exista en daemon |
| Filtro stale >60 s y aviso outage | Sí | Offset monotónico, sin chequeo de `message.date` | N/A | **P1** barato: descartar `message.date` viejo y avisar una vez |
| Process manager local OpenCode | Sí | No aplica (daemon `mcode-daemon` bajo runit) | N/A | **No portar** |

## 3. Patrones de UX reutilizables

1. **Un solo flow interactivo activo** (`InteractionManager`): solo un menú/rename/task/
   permiso/pregunta usa el teclado; inputs ajenos se rechazan con hint contextual y
   comandos de escape (`/help`, `/status`, `/abort`, `/detach`) siguen permitidos.
   En `mcode-tg` se puede implementar sin daemon con un enum `Interaction` por chat.
2. **Botones inline con callback corto y dueño**: callbacks compactos, validación de
   `perm_owner` (ya existe en `mcode-tg`), botón que muere al resolver y línea de
   resultado final; nunca dejar botones vivos apuntando a permisos expirados.
3. **Cola con botones retirables**: cada mensaje en espera es un botón; al arrancar el
   turno desaparece; cancelar/sesión nueva limpia la cola. En `mcd/1` el máximo real es
   `MAX_QUEUE = 4`; el FIFO de 8 de `mcode-tg` debe alinearse o usar la cola del daemon.
4. **Edición throttled y fallback**: editar un mensaje en vez de spamear; si la edición
   falla (mensaje borrado/largo), enviar de nuevo; dividir >4096 UTF-16 (`mcode-tg` ya
   tiene `render_chunks` y `Pacer`).
5. **Confirmaciones antes de operaciones destructivas** (revert/fork/borrar tarea):
   botón explícito con `callback_data` de un solo uso y validación de mensaje origen.
6. **Persistencia atómica**: archivo JSON pequeño con escritura tmp+rename y backup;
   nunca perder settings por crash. En `mcode-tg` el equivalente natural es
   `<state_dir>/telegram.json` (o memoria si la feature no lo exige).
7. **Stale updates**: descartar mensajes con `date` > 60 s respecto a `now` para no
   ejecutar prompts viejos tras un reinicio/outage; avisar una vez.
8. **Merge de mensajes partidos**: Telegram parte textos largos en varios updates;
   `message-merger.ts` usa ventana de 1500 ms y concatena antes de enviar. En
   `mcode-tg` se puede posponer el flush con timer en el loop `poll`.
9. **Fallback de documentos no ingeribles**: guardar en un inbox local y pasar la ruta
   al agente. En `mcode-daemon` los tools solo operan bajo `workdir` y `media.ingest`
   valida magic bytes; un `txt/docx` no entra como media: opciones: inyectar texto al
   prompt (barato, como hace `opencode-telegram-bot` para texto) o dejar fallback
   fuera de alcance hasta decidir.

## 4. Qué NO conviene portar (YAGNI)

- Subagentes, preguntas/encuestas, goals, usage de OpenCode Go, MCP toggles,
  `/projects`, `/worktree`, `/open`, `/commands`, `/skills`, `/opencode_*`, `/reload`:
  no existen en `mcd/1` o no aplican al modelo de daemon único supervisado.
- Rich Messages/LaTeX/imágenes Markdown/documentos salientes: gran superficie y
  dependencias por un beneficio que Telegram MarkdownV2 ya cubre mínimamente; además
  choca con el techo de memoria del `mcode-tg` (`tg_idle` gate 8 MiB USS).
- TTS (varios proveedores) y local commands JSON con `exec` (superficie de ejecución
  local innecesaria en `mcode-tg`).
- Proceso manager/auto-restart de OpenCode: `mcode-daemon` ya vive bajo runit; no
  duplicar política de procesos en el adaptador.

## 5. Orden recomendado para `mcode-tg`

**Bloque 1 (paridad útil inmediata, todo con `mcd/1` existente):**
`/sessions`, `/new`, `/abort`, `/rename`, selector de modelo (`model.list/set`),
Plan/Build (`plan.get/set`), stale-update (>60 s) y cierre visual de permisos.

**Bloque 2 (media y voz):**
descarga `getFile` de Telegram → `media.ingest` vía `SCM_RIGHTS` (fotos, PDF,
audio) → `turn.send` con `media_ids`; texto plano como contenido de prompt;
voz con `STT_*` (Whisper-compatible) a prompt de texto. Requiere ampliar el cliente
HTTP/TLS de `mcode-tg` para `getFile`/descarga y el `sendmsg` con fd.

**Bloque 3 (opcional):**
`/messages` listando WAL RO + `session.undo` del último turno; dashboard con
`metrics.snapshot`; cola con botones de retirada; tareas programadas locales con
`[SILENT]`.

No se requiere tocar `mcode-daemon` para Bloques 1-2. Cualquier intento de
revert-por-mensaje, fork, inbox/steer, `/ls` o catálogo de comandos necesita RPC nuevo
en daemon → pedir permiso explícito antes.
