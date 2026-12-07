package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/fikfikk-org/waapi/internal/obs"
)

// TestDoctor_GovernorDanRekomendasiTHP memverifikasi output teks & JSON doctor mencantumkan level Governor, rekomendasi THP always, dan metrik Prometheus.
func TestDoctor_GovernorDanRekomendasiTHP(t *testing.T) {
	obs.MetricMemoryGovernorLevel.Set(2)
	prom := new(bytes.Buffer)
	if err := obs.Default.WritePrometheus(prom); err != nil {
		t.Fatalf("WritePrometheus gagal: %v", err)
	}
	if !strings.Contains(prom.String(), "waapi_memory_governor_level 2") {
		t.Fatalf("metrik Prometheus harus berisi waapi_memory_governor_level 2, didapat:\n%s", prom.String())
	}

	rep := obs.DeepReport{
		Doctor: obs.DoctorReport{
			PID:           1234,
			UptimeSec:     60,
			RSSBytes:      18 << 20,
			GovernorLevel: "yellow",
			InstanceCount: map[string]int{},
			Env:           map[string]string{},
		},
		GovernorLevel: "yellow",
		THP:           "always",
		Build: obs.BuildInfo{
			Go:      "go1.27.4",
			Version: "v2.0.0",
		},
	}

	// Pastikan marshal JSON menyertakan field governor_level agar mudah dibaca jq (Lampiran A.1)
	rawJSON, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawJSON), `"governor_level":"yellow"`) {
		t.Fatalf("JSON DeepReport harus menyertakan governor_level, didapat: %s", string(rawJSON))
	}

	out, err := captureStdout(t, func() error {
		printDeepDoctor(rep)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(out), "governor") || !strings.Contains(strings.ToLower(out), "yellow") {
		t.Fatalf("output printDeepDoctor harus menampilkan level Governor, didapat:\n%s", out)
	}
	if !strings.Contains(out, "GODEBUG=disablethp=1") {
		t.Fatalf("output printDeepDoctor saat THP always harus menyarankan GODEBUG=disablethp=1, didapat:\n%s", out)
	}
}

// TestPrintDoctor_VersionJournalDanGovernorBudget memverifikasi output waapi status menampilkan versi daemon, journal.db, dan rasio budget governor.
func TestPrintDoctor_VersionJournalDanGovernorBudget(t *testing.T) {
	rep := obs.DoctorReport{
		Version:             "2.0.3",
		PID:                 4242,
		UptimeSec:           125,
		RSSBytes:            26 << 20,
		HeapAlloc:           2 << 20,
		HeapSys:             13 << 20,
		Goroutines:          34,
		NumGC:               8,
		LastGCPauseNs:       393000,
		AppDBBytes:          56 << 10,
		AppWALBytes:         12 << 10,
		JournalDBBytes:      1280 << 10,
		JournalWALBytes:     64 << 10,
		WADBBytes:           6 << 20,
		GovernorLevel:       "green",
		GovernorAnonBytes:   13 << 20,
		GovernorBudgetBytes: 64 << 20,
		InstanceCount:       map[string]int{"connected": 1, "logged_out": 1},
		Env:                 map[string]string{"GOMEMLIMIT": "80MiB", "GOGC": "50"},
	}

	var buf bytes.Buffer
	printDoctor(&buf, rep, false)
	out := buf.String()

	for _, want := range []string{
		"Daemon        running v2.0.3 (pid 4242, uptime 2m)",
		"Governor      green (13.0 MB / 64.0 MB anon · 20%)",
		"journal.db    1.2 MB    WAL 64 KB",
		"wa.db         6.0 MB    WAL 0 B",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output printDoctor diharapkan memuat %q, didapat:\n%s", want, out)
		}
	}

	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("marshal DoctorReport gagal: %v", err)
	}
	for _, field := range []string{`"version":"2.0.3"`, `"journal_db_bytes":`, `"governor_anon_bytes":`, `"governor_budget_bytes":`} {
		if !strings.Contains(string(raw), field) {
			t.Fatalf("JSON DoctorReport harus memuat %s, didapat: %s", field, string(raw))
		}
	}
}
