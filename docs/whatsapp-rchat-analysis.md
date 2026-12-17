# Análisis de WhatsApp en R-Chat (`wa-sidecar` / `wa-rs`)

Fecha: 2026-12-17. Repo inspeccionado en solo lectura en
`/mnt/disk-c/Proyectos/R-Chat` (commit `84bff37`). Archivos revisados:
`README.md`, `AGENTS.md`, `ARCHITECTURE.md`, `CAPABILITIES_whatsapp.md`,
`benchmark.md`, `src/adapters/whatsapp.rs`, `src/adapters/telegram.rs`,
`src/main.rs`, `wa-sidecar/Cargo.toml`, `wa-sidecar/src/main.rs`,
`vendor/wa-rs*`. No se modificó R-Chat.

## 1. Hallazgo principal: solo existe WhatsApp Web (`wa-rs`), no Cloud API

R-Chat integra **WhatsApp Web/userbot** mediante el stack Rust `wa-rs 0.2`
(fork de whatsapp-rust: protocolo Signal, WebSocket, SQLite de sesión). El
sidecar se lanza desde `src/main.rs:188-199` si `WA_BRIDGE_CMD` no está vacío y
se registra como adapter `Platform::Whatsapp`.

**No hay adaptador de WhatsApp Cloud API** en R-Chat. `CAPABILITIES_whatsapp.md`
menciona Cloud API solo como tabla comparativa; el código no tiene
`graph.facebook.com`, webhook, `X-Hub-Signature-256`, verificación de Meta ni
endpoint HTTP entrante. Por tanto Cloud API es una integración nueva, no una
portabilidad de R-Chat.

## 2. Arquitectura del sidecar en R-Chat

```
rchat (tokio current_thread)
  adapter WhatsappBridge (src/adapters/whatsapp.rs)
    ├─ spawn(child) WA_BRIDGE_CMD [--stdio], stdin/stdout piped, stderr heredado
    ├─ reader task stdout: líneas JSON -> ack o Envelope
    ├─ stdin: líneas JSON send/react
    └─ relanzamiento con backoff si muere
        │ JSON por línea (stdin/stdout)
        ▼
  wa-sidecar (proceso separado, workspace Cargo propio)
    ├─ tokio runtime current_thread (local.rs) + spawn_blocking(stdin)
    ├─ SqliteStore::new(WA_DB_PATH) (sesión Signal/WhatsApp persistida)
    ├─ Bot::builder().with_backend(sqlite).with_transport_factory(TokioWebSocketTransportFactory)
    │   .with_http_client(UreqHttpClient).on_event(...)
    └─ bot.run(): conexión, QR pairing, auto-reconnect, eventos, descarga media
```

Detalle del `wa-sidecar/src/main.rs`:

- **Modos:** sin argumentos (o sin `--stdio`) corre `run_mock()` (solo refleja JSON
  para tests); `--stdio` corre `run_wa()` real con `WA_DB_PATH` (default
  `wa_session.db`).
- **Protocolo JSON por línea**:
  - padre → sidecar: `{"type":"send","to":"<jid>","body":"...","media":{"path","mime","kind","name"},"req":N}`,
    `{"type":"react","to":"<jid>","message_id":"...","emoji":"...","from_me":bool,"req":N}`
  - sidecar → padre: `{"type":"ack","req":N,"to":"...","ok":bool,"retryable":bool,"id"?,"error"?}`,
    `{"type":"recv","from":"...","chat":"...","msg_id":"...","body":"...","quote"?,"media"?,"reaction"?}`
- **Ingress:** `Event::Message(msg, info)` ignora `from_me`, extrae texto
  (`conversation`, `extended_text_message`, captions), descarga media (imagen, audio
  o nota de voz, video, documento, sticker) hasta 20 MiB con
  `client.download`, escribe temporal `/tmp/rchat-wa-<pid>-<nanos>.<ext>` y emite
  `recv` con `{path,mime,kind}`; reacciones emiten `reaction`; citas emiten
  `quote`; en grupos distingue `from` (participante) y `chat` (grupo).
- **Egress:** `send` sin media → `conversation`; con media → `client.upload(data, MediaType)`
  y construye `Image/Video/Audio/Document/StickerMessage` con caption; audio/nota
  de voz manda un segundo `conversation` con el texto porque `AudioMessage` no
  tiene caption; `react` construye `ReactionMessage` (texto vacío retira).
- **QR pairing:** `Event::PairingQrCode { code, timeout }` se imprime en stderr
  `[wa-sidecar] QR (60s): <code>`; no hay render ASCII/PNG ni endpoint para el QR
  en R-Chat. `Event::Connected` imprime `[wa-sidecar] conectado`.
- **Persistencia:** `SqliteStore` en `WA_DB_PATH` guarda credenciales/ratchets/claves;
  no se migra la sesión Baileys de R-Chat (`data/auth_baileys/`), hay que re-parear.
- **Reconexión:** `wa-rs` trae `enable_auto_reconnect = true` con backoff y
  keepalive (`vendor/wa-rs/src/client.rs:508-536`, `keepalive.rs`); además el padre
  relanza el sidecar si `write` falla (EPIPE/EBADF) con backoff 2/4/8/16/30 s y
  reintenta el envío una sola vez solo si el ack dice `retryable=true` (antes de
  enviar; evita duplicados). Si el sidecar muere, `ack` pendientes se quedan hasta
  timeout de 60 s.
- **Ciclo de vida:** el padre usa `Command::spawn` con `kill_on_drop(true)`; el
  sidecar termina cuando se cierra su stdin (`done_rx.await`), evitando huérfanos con
  el SQLite abierto. Media temporal: el core borra el archivo al terminar `send`
  (por eso el ack es obligatorio).
- **Dedupe/pacing:** no hay tabla explícita de `msg_id` vistos en el sidecar; wa-rs
  filtra duplicados/retries del protocolo Signal (`message.rs:754-1055`). R-Chat no
  implementa pacing específico de WhatsApp más allá del límite de 4096 chars de
  texto; tampoco aplica aquí la ventana de 24 h de Cloud API porque no es Cloud.

### 2.1 Diferencia clave para M-Code-Server

R-Chat necesitaba un **subproceso sidecar dentro de un proceso padre** porque su crate
principal dependía de `rusqlite` y `wa-rs-sqlite-storage` de `libsqlite3-sys`, y Cargo
prohíbe dos crates con `links = "sqlite3"` (`R-Chat/README.md:74-88`,
`wa-sidecar/Cargo.toml:17-22`). En M-Code-Server no existe ese conflicto: el nuevo
adaptador será un binario **`mcode-wa`** completamente separado del daemon. Por tanto
`mcode-wa` puede enlazar `wa-rs`/`tokio`/SQLite directamente, sin un segundo subproceso
anidado; sí conviene reutilizar el patrón de protocolo/aislamiento y el
`tokio current_thread` de R-Chat.

`wa-rs` depende de `tokio` (features `macros`, `rt`, `sync`, `time`, más
`rt-multi-thread` por `default`/`tokio-native`), `async-trait`, `moka`, `dashmap`,
`prost`, `chrono`, `wa-rs-core`, `wa-rs-sqlite-storage`, `wa-rs-tokio-transport`,
`wa-rs-ureq-http`. Nada de eso entra en `mcode-daemon`; queda confinado en `mcode-wa`.

## 3. Footprint medido

Mediciones propias sobre el binario musl release ya compilado en R-Chat
(`wa-sidecar/target/x86_64-unknown-linux-musl/release/wa-sidecar`):

| Medición | Binario | RSS / VmHWM | Hilos | Nota |
|---|---|---|---|---|
| Modo mock (stdin abierto) | 7,8 MiB ELF static-pie stripped | 1.464 KiB | 1 | solo tokio + parseo |
| `--stdio` recién arrancado, esperando QR | mismo | 7.412 KiB (~7,4 MiB) | 8 | `VmHWM=7.412 kB`; QR emitido a los 2 s |
| Referencia WhatsCom en producción (3 plataformas) | 22–23 MiB según benchmark de R-Chat | 20–23 MiB | — | cita de `R-Chat/benchmark.md:42-55` |

Estimación realista para `mcode-wa` emparejado y en uso: **15–30 MiB RSS/USS** según
carga y número de chats/media en vuelo; el arranque en frío medido está en 7,4 MiB
porque aún no descargó historial ni mantuvo cifrado activo. No cabe en el techo de
`mcode-tg` (8 MiB) ni debe compararse con el daemon (1.887.436 B ELF); hay que fijar
un techo propio documentado en `BENCH.md` (propuesta inicial: `mcode-wa` ≤ 32 MiB USS
en idle emparejado, a verificar con `scripts/measure_mem.sh` extendido). El daemon y
`mcode-tg` no cambian.

## 4. Alternativas evaluadas

| Opción | Pros | Contras | Veredicto |
|---|---|---|---|
| `wa-rs 0.2` en `mcode-wa` (Rust) | Nativo Rust, ya probado en R-Chat/WhatsCom; sin Node; protocolo Signal implementado; SQLite propio | 7,8 MiB ELF, ~15–30 MiB RSS; arrastra tokio/async-trait; mantenimiento/vendor de wa-rs; API 0.2 cambiante | **Recomendada** si se acepta footprint; aislada en proceso |
| Baileys (Node sidecar) | Muy maduro, mismo protocolo WhatsApp Web que R-Chat usaba | Runtime Node (~80–150 MiB RSS mínimo), supply chain npm, otro runtime/lenguaje | Descartada salvo necesidad urgente; rompe presupuesto y simplicidad |
| whatsmeow (Go sidecar) | Muy usado, binario estático | Otro toolchain/lenguaje y CRLF/estilo; sin código en R-Chat; footprint similar a wa-rs | Solo si wa-rs falla en mantenimiento |
| WhatsApp Cloud API oficial | Estable/oficial, HTTP puro sin Signal/SQLite, sin QR | Requiere webhook HTTPS público entrante (choca con outbound-only), número de negocio/Meta, ventana 24 h, plantillas, HMAC, app review; no integrado en R-Chat | **Deferir** hasta decisión de túnel (Tailscale Funnel/Cloudflare) |
| `whatsapp-web.js`/Chromium | — | 200+ MiB y navegador; inaceptable | Descartada |

## 5. Diseño propuesto para `mcode-wa` (a confirmar)

- Nuevo crate binario `mcode-wa` (o workspace member) con `wa-rs 0.2` + `tokio`
  current_thread + SQLite en `<state_dir>/wa/session.db`, sin tocar `mcode-daemon`.
  Si se usa la copia vendorizada de R-Chat, copiarla a un directorio del proyecto o
  declararla como dependencia fijada; no apuntar a `/mnt/disk-c/...` en producción.
- Conexión al daemon por Unix socket `mcd/1` (mismo `hello`/`turn.send`/`media.ingest`
  que `mcode-tg`/`mcode-http`). Whitelist por JID (`WA_ALLOWED_JIDS`) o single-user
  como R-Chat; por defecto denegar todo.
- QR: mostrar en consola/servicio con código ASCII o guardar `0600` en archivo temporal
  enlazado en logs; no loguear el código QR en logs compartidos. Persistencia SQLite
  evita re-pair tras reinicios normales.
- Dedupe: LRU/SQLite de `msg_id` por chat; ignorar `from_me`; grupos detrás de flag
  o denegados por defecto; pacing conservador y backoff en 429/errores de envío.
- Capability matrix en `hello`: WhatsApp Web no permite edición fiable de mensajes
  (no editar in-place; `supports_edit=false`), `max_message_size` conservador 4096
  (límite Cloud/estimación Web no documentado), `media_in`/`media_out` según
  `CAPABILITIES_whatsapp.md`; editar respuestas se degrada a mensajes nuevos o
  resumen final.
- Media: `media.ingest` por `SCM_RIGHTS` como `mcode-http`; imágenes/PDF/audio;
  documento no soportado por el daemon → texto al prompt o rechazo claro.
- Despliegue: como el host es Void + runit de usuario, añadir plantilla/run script
  bajo `~/.local/share/mcode/service` (patrón `mcode-up`) y documentar en
  `deploy/README.md` (systemd templates existentes solo como referencia portable).
- Cloud API: si el usuario elige túnel, sería un proceso aparte `mcode-wa-cloud`
  con servidor HTTP mínimo (verificación `hub.challenge`, HMAC SHA-256 obligatorio
  `X-Hub-Signature-256`, descarga de media, ventana 24 h y plantillas); no se mezcla
  con `mcode-wa`.

## 6. Riesgos y pendientes

- `wa-rs 0.2` requiere vendor/versión fijada y puede tener CVEs/mantenimiento;
  revisar `cargo audit` y política de actualización.
- El QR de R-Chat se imprime en stderr sin render visual; para uso real hay que
  ofrecer una forma cómoda de escanear (ASCII/PNG) sin filtrar credenciales.
- No hay medición de RSS en sesión emparejada real en este host (solo arranque QR y
  referencia WhatsCom); la primera tarea de implementación debe medir y fijar techo.
- `wa-rs` y `tokio` quedan prohibidos en `mcode-daemon`; `mcode-core` sigue
  `#![no_std]`/`#![deny(unsafe_code)]` intacto.
- Telegram userbot (MTProto) no está en R-Chat ni en `opencode-telegram-bot`;
  candidatos `grammers`/TDLib serían otro sidecar (propuesta: deferir).

## 7. Implementación resultante en M-Code-Server (post-análisis)

- `crates/mcode-wa` (WhatsApp Web, `wa-rs 0.2` vendorizado/parcheado en `vendor/wa-rs*`):
  QR en terminal (`qrcode 0.14`, default-features=false), SQLite `MCODE_WA_DB`,
  allowlist `WA_ALLOWED_JIDS`, descarga de media con `download_to_writer` sobre
  `CappedSink` (16 MiB, sin buffer ilimitado), `media.ingest` por `SCM_RIGHTS`,
  comandos de permisos/cancel, `--mock-stdio` para loopback.
- `crates/mcode-wa-cloud` (Cloud API oficial): webhook loopback `GET/POST /webhook`,
  verificación Meta, HMAC-SHA256 con `ring::hmac`, descarga Graph media con tope,
  respuestas Graph API, allowlist `WA_CLOUD_ALLOWED_NUMBERS`; el túnel TLS
  (Tailscale Funnel/Cloudflare) queda fuera del proceso.
- `crates/mcode-tg-user` (Telegram userbot MTProto, `grammers 0.12`): sesión SQLite,
  login interactivo/env, solo chats privados (`PeerKind::User`) con allowlist
  `TG_USER_ALLOWED_PEERS`, texto/permisos/cancel, `--mock-stdio`; baseline texto
  (adjuntos/voz pendientes de ampliar). `__popcountdi2` local para link musl con libsql.
- Techo y evidencia en `BENCH.md` §7 y `scripts/measure_mem.sh`; deploy en
  `deploy/runit/` + systemd templates + `deploy/README.md`.
