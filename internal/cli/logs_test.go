package cli

import (
	"bytes"
	"strings"
	"testing"
)

// TestParseLogsArgs memastikan parsing opsi waapi logs konsisten terlepas dari posisi target instance.
func TestParseLogsArgs(t *testing.T) {
	opts, err := parseLogsArgs([]string{"kostash", "-n", "50", "--since", "2h", "--level", "warn", "--no-follow"})
	if err != nil {
		t.Fatalf("parseLogsArgs gagal: %v", err)
	}
	if opts.instance != "kostash" || opts.lines != 50 || opts.since != "2 hours ago" || opts.minLevel != 2 || opts.follow {
		t.Fatalf("hasil parseLogsArgs tidak sesuai: %+v", opts)
	}

	opts2, err := parseLogsArgs([]string{"--since=30m", "--raw", "fikfikk"})
	if err != nil {
		t.Fatalf("parseLogsArgs urutan balik gagal: %v", err)
	}
	if opts2.instance != "fikfikk" || opts2.since != "30 minutes ago" || !opts2.raw || !opts2.follow {
		t.Fatalf("hasil parseLogsArgs urutan balik tidak sesuai: %+v", opts2)
	}

	if _, err := parseLogsArgs([]string{"--level", "fatal"}); err == nil {
		t.Fatal("level tidak dikenal seharusnya ditolak")
	}
	if _, err := parseLogsArgs([]string{"-n", "0"}); err == nil {
		t.Fatal("-n 0 seharusnya ditolak")
	}
	if _, err := parseLogsArgs([]string{"--unknown"}); err == nil {
		t.Fatal("opsi tidak dikenal seharusnya ditolak")
	}
}

// TestFormatLogLine memastikan pemformatan log slog (teks & JSON), filter instance/level, dan penyembunyian noise kripto normal berjalan tepat.
func TestFormatLogLine(t *testing.T) {
	mediaLine := `Dec 07 16:51:48 armbian waapi[1567973]: time=2026-12-07T16:51:48.957+07:00 level=INFO msg="upload media whatsapp selesai" instance=kostash upload_id=upl_01ABC kind=image bytes=200563 mime=image/jpeg filename=tagihan.jpg upload_url_ok=true media_key_len=32 enc_sha_len=32 file_sha_len=32`
	got, ok := formatLogLine(mediaLine, logsOptions{instance: "kostash"})
	if !ok {
		t.Fatal("baris upload media milik kostash seharusnya lolos filter")
	}
	for _, want := range []string{"INFO ", "[kostash]", "upload media whatsapp selesai", "kind=image", "size=195 KB", "mime=image/jpeg", "file=tagihan.jpg"} {
		if !strings.Contains(got, want) {
			t.Fatalf("output log diharapkan memuat %q, didapat:\n%s", want, got)
		}
	}
	for _, noise := range []string{"armbian waapi[", "upload_url_ok=true", "media_key_len=32"} {
		if strings.Contains(got, noise) {
			t.Fatalf("output log sehat tidak boleh memuat noise %q:\n%s", noise, got)
		}
	}

	// Jika field kripto abnormal (mis. media_key_len=0), wajib tetap ditampilkan.
	badMediaLine := `time=2026-12-07T16:51:48.957+07:00 level=INFO msg="upload media whatsapp selesai" instance=kostash kind=image bytes=1024 upload_url_ok=false media_key_len=0 enc_sha_len=32 file_sha_len=32`
	gotBad, ok := formatLogLine(badMediaLine, logsOptions{})
	if !ok || !strings.Contains(gotBad, "media_key_len=0") || !strings.Contains(gotBad, "upload_url_ok=false") {
		t.Fatalf("anomali kripto wajib tetap tampil pada log: %q", gotBad)
	}

	// Baris kirim pesan keluar menyingkat @s.whatsapp.net, message_id -> id, dan latency_ms -> ms.
	sendLine := `time=2026-12-07T16:51:49.739+07:00 level=INFO msg="kirim pesan whatsapp selesai" instance=kostash type=text to=6282264148251@s.whatsapp.net message_id=3EB047DC05 latency_ms=145`
	gotSend, ok := formatLogLine(sendLine, logsOptions{instance: "kostash"})
	if !ok {
		t.Fatal("baris kirim pesan teks seharusnya tampil")
	}
	for _, want := range []string{"[kostash]", "type=text", "to=6282264148251", "id=3EB047DC05", "145ms"} {
		if !strings.Contains(gotSend, want) {
			t.Fatalf("output kirim pesan diharapkan memuat %q, didapat:\n%s", want, gotSend)
		}
	}
	if strings.Contains(gotSend, "@s.whatsapp.net") {
		t.Fatalf("suffix @s.whatsapp.net seharusnya diringkas: %s", gotSend)
	}

	// Filter instance harus cocok eksak (tidak bocor ke instance lain yang diawali nama sama).
	if _, ok := formatLogLine(sendLine, logsOptions{instance: "kost"}); ok {
		t.Fatal("filter instance 'kost' tidak boleh cocok dengan instance 'kostash'")
	}

	// Filter --level warn harus melewati INFO namun meloloskan WARN.
	if _, ok := formatLogLine(sendLine, logsOptions{minLevel: 2}); ok {
		t.Fatal("baris INFO harus disaring saat minLevel=warn")
	}
	warnLine := `time=2026-12-07T16:52:00.000+07:00 level=WARN msg="Keepalive timed out" module=wa/kostash`
	gotWarn, ok := formatLogLine(warnLine, logsOptions{instance: "kostash", minLevel: 2})
	if !ok || !strings.Contains(gotWarn, "WARN ") || !strings.Contains(gotWarn, "[kostash]") {
		t.Fatalf("baris WARN module=wa/kostash harus lolos filter: ok=%v out=%q", ok, gotWarn)
	}

	// Format slog JSON juga harus ter-parse rapi.
	jsonLine := `{"time":"2026-12-07T16:53:00+07:00","level":"ERROR","msg":"gagal kirim","instance":"kostash","err":"timeout"}`
	gotJSON, ok := formatLogLine(jsonLine, logsOptions{instance: "kostash", minLevel: 3})
	if !ok || !strings.Contains(gotJSON, "ERROR") || !strings.Contains(gotJSON, "err=timeout") {
		t.Fatalf("baris slog JSON tidak terformat sesuai: ok=%v out=%q", ok, gotJSON)
	}

	// Streaming banyak baris lewat streamFormattedLogs.
	var buf bytes.Buffer
	input := strings.Join([]string{mediaLine, sendLine, warnLine}, "\n") + "\n"
	if err := streamFormattedLogs(strings.NewReader(input), &buf, logsOptions{instance: "kostash", minLevel: 2}); err != nil {
		t.Fatalf("streamFormattedLogs gagal: %v", err)
	}
	if strings.Count(strings.TrimSpace(buf.String()), "\n") != 0 || !strings.Contains(buf.String(), "Keepalive timed out") {
		t.Fatalf("stream filter warn diharapkan menghasilkan 1 baris WARN, didapat:\n%s", buf.String())
	}
}
