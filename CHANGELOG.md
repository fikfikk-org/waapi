# Changelog

Seluruh perubahan penting pada `waapi` dicatat di berkas ini.

## [2.0.4]

### Peningkatan
- **Format Ringkas & Filter `waapi logs` (`internal/cli/logs.go`)**: menghilangkan timestamp ganda systemd (`--output=cat`), mem-parse `slog` teks & JSON ke format 1 baris berwarna (otomatis nonaktif saat di-pipe), menambahkan opsi `-n`, `--since` (`30m`/`2h`/`7d`), `--level`, `--no-follow`, `--raw`, serta filter instance eksak.
- **Log Pengiriman Pesan Keluar (`internal/wa/executor.go`, `internal/httpapi/v2media.go`)**: mencatat seluruh tipe pesan keluar (`text`, `image`, `document`, dll.) secara ringkas (`type`, `to`, `message_id`, `latency_ms`, `bytes`) tanpa mencatat isi pesan/caption.
- **Ringkasan `waapi status` (`internal/obs/metrics.go`, `internal/control/server.go`, `internal/cli/doctor.go`)**: menampilkan versi daemon aktif, ukuran `journal.db` + WAL, dan rasio memori anonim terhadap budget governor (`anon / budget`).
- **Tabel `waapi list` (`internal/cli/instance.go`, `internal/cli/render.go`)**: menambahkan kolom `HEALTH` Guardian serta pewarnaan status/health berbasis TTY dengan perataan kolom presisi.

## [2.0.3]

### Perbaikan
- **Persistensi Field Kriptografi Upload Media (`internal/media/uploads.go`, `internal/wa/compose.go`)**: menyimpan seluruh 9 field `whatsmeow.UploadResponse` (`media_key`, `file_enc_sha256`, `file_sha256`, `file_length`, `streaming_sidecar`) secara eksplisit di `journal.db` agar tidak terhapus oleh tag `json:"-"` saat marshal, menambahkan `MediaKeyTimestamp` serta validasi fail-fast (`media_invalid`), dan menambahkan log diagnostik terstruktur untuk upload & kirim media.
- **SQLite Lock `517` (`internal/wa/manager.go`, `internal/store/sqlite.go`, `internal/daemon/daemon.go`)**: mengaktifkan `_txlock=immediate` pada `wa.db` (`MaxConns: 2`) dan `app.db` untuk menghilangkan `SQLITE_BUSY_SNAPSHOT (517)` saat transaksi dekripsi/identitas `whatsmeow` berjalan konkuren.
- **Budget Memory Governor Selaras `GOMEMLIMIT` (`internal/config/config.go`, `internal/governor/governor.go`, `internal/daemon/daemon.go`)**: menyelaraskan default `MemoryBudgetMiB` otomatis ke 80% `GOMEMLIMIT` / `WAAPI_MEMORY_LIMIT_MIB` saat `WAAPI_MEMORY_BUDGET_MIB` tidak disetel eksplisit, serta mencatat metrik `anon_mib`, `budget_mib`, `ratio`, dan PSI pada setiap transisi level governor.

## [2.0.2]

### Perbaikan
- **Verifikasi Update Fallback SHA-256 (`internal/cli/update.go`)**: saat `checksums.txt.sig` mengembalikan HTTP `404`, `waapi update` mencetak peringatan dan tetap memverifikasi integritas binary melalui hash SHA-256 di `checksums.txt` (tetap menolak jika `checksums.txt` hilang, hash tidak cocok, `.sig` gagal non-404, atau tanda tangan Ed25519 tidak valid).
- **Parsing Flag `waapi update` (`internal/cli/update.go`)**: flag seperti `--insecure-no-verify` dan `--force` kini ter-parse konsisten baik sebelum maupun sesudah target versi, termasuk format `waapi update:vX.Y.Z`.

## [2.0.1]

### Perbaikan
- **Deteksi Otomatis Direktori Data Sistem (`internal/config`)**: saat `WAAPI_DATA_DIR` tidak disetel, CLI dan daemon kini memeriksa keberadaan serta aksesibilitas `/var/lib/waapi/control.sock` atau direktori `/var/lib/waapi` terlebih dahulu sebelum fallback ke `$HOME/.wa-api`, sehingga perintah CLI di non-login shell otomatis terhubung ke daemon systemd.
- **MCP Subscription Test (`internal/mcpserver`)**: menyetel versi protokol klien `2026-07-28` dan menaikkan batas timeout pada `TestMCP_Subscriptions`.

## [2.0.0] — Rilis V2

### Fitur Baru (Batch 0–16)
- **Fondasi & Toolchain Go 1.27 (`CGO_ENABLED=0`)**: dukungan profil memori `micro`, `lean` (default), dan `classic`, `InstanceSettings` bertipe (`waapi edit --set`), logger `whatsmeow` ke `slog` ber-rate-limit, serta backup otomatis pra-v2 (`backups/pre-v2-*`).
- **Observability Tanpa Dependensi**: `waapi doctor --deep` (procfs, `smaps_rollup`, cgroup v2, PSI, THP, `sqlite.DBStatus`), profiling `pprof` via `control.sock` (termasuk profil `goroutineleak`), `/readyz`, serta eksposisi `/metrics` Prometheus opsional (`WAAPI_METRICS_ADDR`).
- **Self-Healing Supervisor**: state machine koneksi eksplisit (`idle` -> `connecting` -> `online` / `backoff` / `replaced` / `banned_temp` / `outdated`), backoff eksponensial + circuit breaker, deteksi socket mati (`WAAPI_KEEPALIVE_MAX_FAIL`, `WAAPI_TCP_USER_TIMEOUT`), `waapi recycle <id>`, serta `sd_notify` + watchdog systemd.
- **Zero-Loss Inbound Journal (`journal.db`)**: `SynchronousAck` + ack sinkron pasca transaksi `journal.db` (`InboundObserver` / `TxHook`), dedupe berbasis alamat mentah, resolusi `@lid` ↔ nomor telepon (`sender_pn`), retensi berbatas + pruner, dan Pull API (`GET /v2/instances/{id}/events`).
- **Webhook v2, Standard Webhooks & SSE**: pengiriman berurutan per chat memakai cursor per lane (`webhook_lanes`), *Dead-Letter Queue* (`waapi webhook dlq ls|replay|purge`), auto-pause `410 Gone` + `waapi webhook resume`, mode tanda tangan `standard`, serta SSE stream (`Last-Event-ID`, kuota `WAAPI_SSE_MAX`).
- **Durable Outbox**: `POST /v2/instances/{id}/messages` (`202 Accepted`), idempotency key, `wa_message_id` pra-kirim, pemulihan lease crash, penjadwalan `send_at`, batas `TTL` & kuota antrean, serta `GET`/`DELETE /v2/.../messages/{msg_id}`.
- **Single-Pass Media Engine v2**: pipeline 1 temp file (`O_TMPFILE` + drop-behind `4 MiB`), reuse `upload_id` (`POST /v2/instances/{id}/media`), proteksi SSRF [`internal/netguard`](internal/netguard/netguard.go), dan *Media Resurrection* (`404/410` CDN retry).
- **Rich Messaging, Grup, Kontak & Panggilan**: teks ber-reply/mention, reaksi, edit, tarik pesan (revoke), lokasi, kartu kontak vCard, polling ber-tally SHA-256 terdekripsi, mark-read/presence, CRUD grup lengkap, profil kontak, serta auto-reject panggilan.
- **Account Health Guardian**: skor kesehatan 0–100, *consent ledger* (STOP/START otomatis), *quiet hours*, *warm-up*, *content fan-out cap*, kuota *first-contact*, dan CLI/REST `health`.
- **Memory Governor & Hardening**: level `Green`/`Yellow`/`Red` berbasis memori anonim & PSI, admission control `503 memory_pressure`, `GOGC`/`FreeOSMemory`/`PRAGMA shrink_memory`, unit systemd hardened, dan `scripts/burnin.sh`.
- **Security v2**: header `Authorization: Bearer`, `X-Request-Id` & masking error `5xx`, scope granular + `KeyPolicy`, masa berlaku & rotasi API key grace period, `audit_log` + UID peer `SO_PEERCRED`, socket kontrol atomik `0660`, verifikasi update Ed25519 *fail-closed*, dan `waapi backup [--out dir]`.
- **Context Store + FTS5 (Opt-in)**: penyimpanan ringkasan percakapan & pencarian FTS5 BM25 opsional per instance (`context_store`, mati secara default), sinkron edit/revoke, dan CLI `waapi context`.
- **Agent-Native MCP Server (`2026-07-28`)**: server MCP stateless di `POST /mcp` dan bridge stdio `waapi mcp` (`control.sock`), 15 tool tersaring `KeyPolicy`, persetujuan MRTR (`approval_token` HMAC-SHA256 5m), dan 2 resource langganan.
- **Reactive Hooks & Native AI Responder**: rule deklaratif (`when`/`do`/`throttle`/`active_hours`), stale guard & human takeover, `Webhook Gate`, CLI/REST CRUD + dry-run `test`, dan aksi `ai_reply` Chat Completions tanpa tool calling (`WAAPI_AI_*`, `ai_handoff_keywords`, `fallback_text`).

## [1.0.2]
- Rilis stabil v1: gateway WhatsApp headless multi-instance berbasis `app.db` + `wa.db`, pengiriman sinkron `/v1/*`, pairing QR/kode 8 digit, serta webhook HMAC dasar.
