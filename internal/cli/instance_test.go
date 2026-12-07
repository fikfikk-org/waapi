package cli

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/fikfikk-org/waapi/internal/store"
	"github.com/fikfikk-org/waapi/internal/wa"
)

// TestCLIEditSetParsing memastikan flag --set mengonversi tipe bool, int, dan list ke JSON yang valid untuk InstanceSettings.
func TestCLIEditSetParsing(t *testing.T) {
	raw, err := parseEditSetFlags([]string{
		"context_store=true",
		"webhook_lanes=6",
		"optout_keywords=STOP,BERHENTI",
	})
	if err != nil {
		t.Fatalf("parseEditSetFlags gagal: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal hasil parseEditSetFlags gagal: %v", err)
	}
	if v, ok := decoded["context_store"].(bool); !ok || !v {
		t.Fatalf("context_store diharapkan bool true, didapat %#v", decoded["context_store"])
	}
	if v, ok := decoded["webhook_lanes"].(float64); !ok || v != 6 {
		t.Fatalf("webhook_lanes diharapkan angka 6, didapat %#v", decoded["webhook_lanes"])
	}

	merged, err := store.Defaults().Merge(raw)
	if err != nil {
		t.Fatalf("Merge hasil --set ke InstanceSettings gagal: %v", err)
	}
	if !merged.ContextStore || merged.WebhookLanes != 6 {
		t.Fatalf("hasil merge tidak sesuai: %+v", merged)
	}
	if !reflect.DeepEqual(merged.OptoutKeywords, []string{"STOP", "BERHENTI"}) {
		t.Fatalf("optout_keywords tidak sesuai: %#v", merged.OptoutKeywords)
	}
}

// TestRenderInstanceList_HealthDanPerataan memastikan tabel waapi list menampilkan kolom HEALTH dan menjaga perataan kolom meski diberi warna ANSI.
func TestRenderInstanceList_HealthDanPerataan(t *testing.T) {
	items := []wa.InstanceStatus{
		{
			ID:         "kostash",
			Status:     store.StatusConnected,
			Health:     &wa.HealthSummary{State: "healthy", Score: 100},
			JID:        "6281315793349:15@s.whatsapp.net",
			RatePerMin: 10,
			QueueDepth: 0,
		},
		{
			ID:         "fikfikk",
			Status:     store.StatusLoggedOut,
			RatePerMin: 10,
			QueueDepth: 0,
		},
	}

	var plainBuf, colorBuf bytes.Buffer
	if err := renderInstanceList(&plainBuf, items, false); err != nil {
		t.Fatalf("renderInstanceList plain gagal: %v", err)
	}
	if err := renderInstanceList(&colorBuf, items, true); err != nil {
		t.Fatalf("renderInstanceList color gagal: %v", err)
	}

	plain := plainBuf.String()
	for _, want := range []string{"HEALTH", "healthy (100)", "kostash", "logged_out"} {
		if !strings.Contains(plain, want) {
			t.Fatalf("output waapi list diharapkan memuat %q, didapat:\n%s", want, plain)
		}
	}
	// Strip kode ANSI dari output berwarna harus identik 100% dengan output polos (menjamin perataan kolom presisi).
	stripped := colorBuf.String()
	for _, seq := range []string{ansiReset, ansiDim, ansiRed, ansiGreen, ansiYellow, ansiCyan} {
		stripped = strings.ReplaceAll(stripped, seq, "")
	}
	if stripped != plain {
		t.Fatalf("perataan kolom berwarna tidak konsisten dengan polos:\n--- STRIPPED ---\n%s\n--- PLAIN ---\n%s", stripped, plain)
	}
}
