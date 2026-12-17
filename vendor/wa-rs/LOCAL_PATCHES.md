# Parches locales de `wa-rs` (vendorizado)

> Copia en M-Code-Server del vendor de R-Chat (MIT). Las rutas `patches/wa-rs`,
> `scripts/verify_patches.sh` y `tests/wa_*` citadas abajo pertenecen al repo
> R-Chat y no existen aquí; los cinco parches de código sí están en este vendor.
> `crates/mcode-wa` los usa vía `[patch.crates-io]` en el `Cargo.toml` raíz.

Este directorio es una copia de `wa-rs` 0.2.0 enlazada desde el `Cargo.toml`
raíz con `[patch.crates-io] wa-rs = patches/wa-rs` (y lo mismo para
`wa-rs-core`). **No lo borres ni lo regeneres desde upstream sin volver a
aplicar los parches**: el bot pierde funciones que no están en el crate
publicado y los tests de regresión avisan.

## Parches aplicados

### 1. Log de errores en `<ack>` — `src/handlers/basic.rs`
El servidor devuelve `<ack error="...">` cuando rechaza una petición; antes se
ignoraba en silencio. Ahora se registra en `Client/Ack` con clase, id, `from` y
código. Sirve para diagnosticar envíos rechazados (401/403 de sesión, etc.).

### 2. `get_lid_from_phone_number` — `src/client/lid_pn.rs`
Expone el mapeo inverso PN → LID que ya existía en caché (lo usa el adaptador
de R-Chat). `crates/mcode-wa` usa `get_phone_number_from_lid` para responder por
JID PN cuando WhatsApp direcciona el chat por `@lid`; `get_lid_from_phone_number`
todavía no se llama directamente.

### 3. Envío con espera de ACK — `src/send.rs`
`send_message` espera el `<ack>` del servidor (con timeout) y devuelve error si
lo rechaza, en lugar de dar el envío por bueno solo porque el frame salió. Evita
marcar como entregado un mensaje que WhatsApp rechazó.

### 4. Drenaje del backlog offline — `src/handlers/ib.rs` + `src/client.rs`
**El parche más importante.** WhatsApp Web anuncia el backlog con
`<ib><offline_preview count="N"/>`, entrega un primer lote (~5 stanzas) y
**espera peticiones explícitas** `<ib><offline_batch count="200"/></ib>` antes
de mandar el resto. `wa-rs` 0.2.0 no las implementaba:

- la cola queda colgada (visto en producción: `count=7572`),
- los mensajes en vivo se quedan detrás de ella (el emisor ve un solo check),
- el marcador de fin nunca llega.

El parche:

- al ver `offline_preview` con `N > 0`, lanza `spawn_offline_pull` y pide lotes
  de 200 (`crate::build_offline_batch_request`), con dos lotes en vuelo como
  máximo y un "nudge" si no hay avance;
- termina con el `<ib><offline/></ib>` real, cuando se procesa el total
  anunciado o tras 60 s sin avance (se registra `warn` y se reintenta en la
  próxima conexión);
- en `src/client.rs`, el marcador de fin solo se reconoce con el hijo
  `<offline/>`; antes un `<ib>` cualquiera (p. ej. `thread_metadata`) cerraba el
  sync a los 12 ms y congelaba el contador de progreso.

### 5. `mark_as_played` — `src/receipt.rs`
Extrae `send_receipt_ids` como helper compartido para emitir recibos `read` y
`played` ("micrófono azul" tras escuchar una nota de voz entrante).

Verificado en vivo: `Expecting 7418 items → Processed 7417 items in 8.34s` y
respuestas con ACK OK a mensajes reales.

**Fuente del timeout de 60 s:** `STANZA_INACTIVITY_TIMEOUT = 60 s` de
`src/client/offline_resume.rs` en `oxidezap/whatsapp-rust` (main, consultado el
2026-12-01). Es una cota del cliente, no una constante publicada por WhatsApp:
si el servidor tarda más, el drenaje se corta y se reintenta en la próxima
conexión (queda `warn` en el log).

## Cómo evitar perderlos

- `scripts/verify_patches.sh` comprueba los siete marcadores de los cinco
  parches (ack, lid→pn, envío con ACK, drenaje + marcador de fin, recibo `played`) y falla con
  código 1 si falta alguno.
- `tests/wa_vendored_patches.rs` hace la misma comprobación dentro de
  `cargo test` (cualquier feature set): si un parche se pierde, la suite falla.
- `tests/wa_offline_backlog.rs` usa `wa_rs::build_offline_batch_request`; si el
  parche del drenaje desaparece, **el test no compila**.
- `tests/` del adaptador cubren el filtro de antigüedad
  (`stale_backlog_messages_are_skipped`) y el filtro de origen.
- Al actualizar `wa-rs`: copiar el nuevo crate, re-aplicar estos cinco
  parches, y correr `scripts/verify_patches.sh`, `cargo test --release
  --all-features` + `cargo clippy --all-targets --all-features -- -D warnings`.

**Límite del canario:** valida que el código local sigue presente, no que el
protocolo siga siendo el que WhatsApp usa hoy. Si WhatsApp cambia el wire
format, ni el test ni el script lo detectan; eso solo lo detecta la operación
real (síntoma: `offline_preview` alto que no drena, o mensajes en vivo
detenidos).

## Referencias

- WhatsApp Web: `WAWebOfflineHandler.processOfflinePreviewIb` y
  `WASmaxOutOfflineBatchRequest.makeBatchRequest` (petición de lote).
- Upstream: `oxidezap/whatsapp-rust` `src/client/offline_resume.rs`
  (implementación pull-based equivalente en versiones nuevas).
