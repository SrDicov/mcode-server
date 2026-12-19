# Estado de despliegue — M-Code-Server (PC local, Void Linux)

Actualizado: 2026-12-19. Este documento refleja el estado real observado en la
máquina; no contiene secretos (solo rutas a ficheros 0600).

## Sistema y supervisión

- SO: Void Linux (`/etc/os-release`: `NAME="Void"`, `ID="void"`), init `runit`
  (sin systemd ni `nft` instalados; `which systemctl`/`which nft` fallan).
- Supervisión de usuario: `runsvdir /home/dicov/.local/share/mcode/service`
  (PID 2062), que gestiona `mcode-daemon`, `mcode-http` y `mcode-tg`.
- Arranque tras reboot: `~/.local/bin/mcode-supervise` se invoca desde
  `~/.profile`, `~/.bash_profile` y `~/.config/autostart/mcode-supervise.desktop`.
  `loginctl show-user dicov` → `Linger=yes`.
  **Límite conocido:** sin systemd no hay arranque automático antes de iniciar
  sesión; tras reiniciar, iniciar sesión (gráfica o shell) para que se levante
  `runsvdir`. Arranque sin login exigiría un servicio runit del sistema con
  `doas`/root (no instalado).
- Control diario: `~/.local/bin/mcode-up [start|stop|restart|status|logs]`.

## Servicios verificados (2026-12-18)

| Servicio | PID | Comando observado |
|---|---|---|
| `mcode-daemon` | 9326 | `--sock /run/user/1000/mcode/control.sock --state-dir /home/dicov/.mcode --workdir /home/dicov/Proyectos --yolo` |
| `mcode-http` | 9538 | `--bind 100.125.0.87:4096 --sock /run/user/1000/mcode/control.sock --state-dir /home/dicov/.mcode --workdir /home/dicov/Proyectos` |
| `mcode-tg` | 9321 | cliente Telegram sobre el mismo socket (`TELEGRAM_BOT_TOKEN` en `tg.env`) |

- Socket de control: `/run/user/1000/mcode/control.sock` (dueño `dicov`,
  permisos `0600`, directorio `/run/user/1000/mcode` `0700`).
- Estado: `/home/dicov/.mcode` (`MCODE_STATE_DIR`), workdir global
  `/home/dicov/Proyectos` (`MCODE_WORKDIR`), modo `--yolo` (`MCODE_YOLO=1`).
- Logs: `/home/dicov/.local/state/mcode/{daemon,http,tg,runsvdir}.log` (0600).
- Binarios desplegados: `/home/dicov/.local/bin/{mcode-daemon,mcode-http,mcode-cli,mcode-tg,mcode-acp}`
  reconstruidos musl el 2026-12-19 (commit `4d1d0ad`: fix `markdown_v2` en
  `mcode-tg`, retries solo-test y SAFETY; `mcode-http` con contrato OpenCode
  **2.6.4**: `/api/info` versión 2.6.4, `session.view` 204, `session.form.list`
  200 `{"data":[]}`, `ETag`/`304` en catálogos y 501 tipado en superficies
  2.6.4 no soportadas) e instalados atómicamente; servicios reiniciados y
  verificados: `GET /api/mcp` → 200, `POST /api/session/x/shell` → 501
  `E_UNSUPPORTED` (menciona `bash`), `GET /api/info` → 200 con auth
  (`version=2.6.4`) y 401 sin auth, `GET /api/session` → 200,
  `GET /api/location` → `ETag: W/"…"` + `If-None-Match` → 304,
  `GET /api/session/ses_Energy0/form` → 200 `{"data":[]}`,
  `POST /api/session/ses_Energy0/view` → 204, `GET /api/vcs` y
  `POST /api/rpc/opencode.goal/get` → 501 `E_UNSUPPORTED`.

## Acceso HTTP / OpenCode Mobile

- Escucha solo en Tailscale: `http://100.125.0.87:4096` (no LAN ni loopback;
  `MCODE_HTTP_BIND=100.125.0.87:4096`).
- Autenticación HTTP Basic: usuario `opencode`, password en
  `/home/dicov/.config/mcode/http.pass` (0600, 16 B, sin salto de línea).
  `MCODE_HTTP_PASSWORD_FILE` apunta a ese fichero; `MCODE_HTTP_ACCESS_LOG=1`.
- Verificado:
  - `GET /api/info` autenticado → `200` con
    `{"version":"2.6.4","pid":9538,"urls":["http://100.125.0.87:4096"],"paths":{"tmp":"/tmp"},"capabilities":{"persistentPty":false}}`.
  - `GET /api/info` sin auth → `401`.
  - `GET /api/session` autenticado → `200`.
- En el teléfono (prueba pendiente del usuario): configurar OpenCode Mobile con
  servidor `http://100.125.0.87:4096`, usuario `opencode` y el contenido de
  `~/.config/mcode/http.pass`. El teléfono debe estar en la misma tailnet.
- TUI local (OpenCode 2.6.4): `OPENCODE_PASSWORD="$(cat ~/.config/mcode/http.pass)"
  opencode --server http://100.125.0.87:4096`; probada el 2026-12-19 en ventana
  `foot` (título `OpenCode TUI (mcode)`) contra el servidor desplegado, sin aviso
  de versión y listando la sesión existente. No enviar prompts de prueba sin
  querer consumir tokens.

## Configuración

- Global: `/home/dicov/.config/mcode/config.json` (0600). Proveedores
  declarados: `relay` (`http://127.0.0.1:8090/v1`, por defecto) y `openkodo`
  (`https://api.openkodo.ai/v1`), con sus `api_key` (no reproducidas aquí).
- Env files (0600): `daemon.env` (`MCODE_STATE_DIR`, `MCODE_WORKDIR`,
  `MCODE_YOLO`, `MCODE_NO_SANDBOX`), `http.env` (`MCODE_STATE_DIR`,
  `MCODE_WORKDIR`, `MCODE_HTTP_BIND`, `MCODE_HTTP_PASSWORD_FILE`,
  `MCODE_HTTP_ACCESS_LOG`, `MCODE_HTTP_RATE_LIMIT=300` para el abanico de
  peticiones de la TUI 2.6.4; el default del binario es 60/min),
  `tg.env` (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_ALLOWED_USERS`). `http.pass`
  contiene la contraseña Basic.
- Scripts runit activos:
  `~/.local/share/mcode/service/{mcode-daemon,mcode-http,mcode-tg}/run`
  (los de daemon/http son copias locales; `deploy/runit/` contiene plantillas
  para tg/wa/wa-cloud).

## Comandos de verificación

```sh
# Procesos y supervisión
pgrep -a mcode-daemon mcode-http mcode-tg
SVDIR="$HOME/.local/share/mcode/service" sv status mcode-daemon mcode-http mcode-tg

# Socket y estado del daemon
ls -l /run/user/1000/mcode/control.sock
~/.local/bin/mcode-cli --sock /run/user/1000/mcode/control.sock doctor
~/.local/bin/mcode-cli --sock /run/user/1000/mcode/control.sock health

# HTTP (Tailscale)
PASS=$(cat ~/.config/mcode/http.pass)
curl -sS -u "opencode:$PASS" http://100.125.0.87:4096/api/info
curl -sS -u "opencode:$PASS" -o /dev/null -w '%{http_code}\n' http://100.125.0.87:4096/api/session
curl -sS -o /dev/null -w '%{http_code}\n' http://100.125.0.87:4096/api/info   # esperado 401
```

Salida observada de `mcode-cli doctor`: `proto: mcd/1`, `daemon_version: 0.1.0`,
`landlock_abi: 11`, `yolo: true`, `rss_kb: 1332` (aprox.), `media_tools`:
`pdftotext`, `ffmpeg`, `grim` disponibles.

## Redespliegue de binarios locales

```sh
RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
  cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
  build --release --target x86_64-unknown-linux-musl \
  -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http -p mcode-acp
for b in mcode-daemon mcode-cli mcode-tg mcode-http mcode-acp; do
  install -m 0755 "target/x86_64-unknown-linux-musl/release/$b" ~/.local/bin/.$b.new
  mv -f ~/.local/bin/.$b.new ~/.local/bin/$b
done
SVDIR=~/.local/share/mcode/service sv restart mcode-daemon mcode-http mcode-tg
# mcode-acp no tiene servicio runit; se invoca por stdio (ver docs/opencode-compat.md)
SVDIR="$HOME/.local/share/mcode/service" sv restart mcode-daemon mcode-http
```

## Repositorio, CI y aarch64

- Remoto: `origin https://github.com/SrDicov/mcode-server` (público, creado
  2026-12-18 con `gh repo create`, visibilidad cambiada a pública).
- Rama `feat/adapters-telegram-whatsapp` publicada con `bc5c3e8`, `180918d`,
  `aa2b953`.
- CI (`.github/workflows/ci.yml`, run 50407817268): jobs `test` (fmt, clippy,
  tests, fuzzers, cross-checks `no_std`, `tear-mbt`), `musl` (x86_64 y
  aarch64 con zig 0.13.0), gate ELF y smoke qemu aarch64. Ver estado en
  `gh run list` / `https://github.com/SrDicov/mcode-server/actions`.
- Run 50407817268 falló solo en "aarch64 qemu smoke": Ubuntu 26.04 ya no
  instala `qemu-user-static` (paquete virtual). Corregido en `3a965e1`
  (fallback `qemu-user-binfmt`/`qemu-user` + comprobación del binario).
- Run 50409923510 (commit `f8da8f8`) **verde**: jobs `test`, musl x86_64,
  musl aarch64, gate ELF y smoke qemu aarch64 en éxito.
- Smoke aarch64 local: zig 0.13.0 descargado de `ziglang.org` con sha256
  `d45312e61ebcc48032b77bc4cf7fd6915c11fa16e4aad116b66c9468211230ea`
  verificado; cross-build nightly `build-std` + `./scripts/smoke_aarch64.sh`
  → `AARCH64_QEMU_PASS`. El host tiene zig 0.17.1 en `/usr/bin/zig`; por eso
  el 0.13.0 se usó desde `/tmp/opencode/zig13` anteponiendo `PATH`.
