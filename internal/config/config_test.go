package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestConfig_NormalizeNilaiNol memastikan Normalize mengisi default profil lean untuk field bernilai nol.
func TestConfig_NormalizeNilaiNol(t *testing.T) {
	cfg := Config{}
	cfg.Normalize()

	if cfg.OutboxMaxQueued != 1000 {
		t.Fatalf("OutboxMaxQueued diharapkan 1000, didapat %d", cfg.OutboxMaxQueued)
	}
	if cfg.SSEMax != 8 {
		t.Fatalf("SSEMax diharapkan 8, didapat %d", cfg.SSEMax)
	}
	if cfg.Profile != ProfileLean {
		t.Fatalf("Profile diharapkan %q, didapat %q", ProfileLean, cfg.Profile)
	}
}

// TestConfig_DefaultPerProfil memastikan WAAPI_PROFILE=micro mengisi default cache dan batas sesuai profil.
func TestConfig_DefaultPerProfil(t *testing.T) {
	t.Setenv("WAAPI_PROFILE", "micro")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load dengan profil micro gagal: %v", err)
	}
	if cfg.SSEMax != 4 {
		t.Fatalf("SSEMax profil micro diharapkan 4, didapat %d", cfg.SSEMax)
	}
	if cfg.AppCacheKiB != 256 || cfg.JournalCacheKiB != 512 || cfg.WACacheKiB != 1024 {
		t.Fatalf("cache profil micro tidak sesuai: app=%d journal=%d wa=%d", cfg.AppCacheKiB, cfg.JournalCacheKiB, cfg.WACacheKiB)
	}
}

// TestConfig_DurasiTidakValid memastikan durasi env yang rusak menghasilkan error yang menyebut nama variabelnya.
func TestConfig_DurasiTidakValid(t *testing.T) {
	t.Setenv("WAAPI_OUTBOX_TTL", "abc")

	_, err := Load()
	if err == nil {
		t.Fatal("Load seharusnya gagal saat WAAPI_OUTBOX_TTL tidak valid")
	}
	if !strings.Contains(err.Error(), "WAAPI_OUTBOX_TTL") {
		t.Fatalf("pesan error seharusnya menyebut WAAPI_OUTBOX_TTL, didapat: %v", err)
	}
}

// TestConfig_AIDefaultDanNormalisasi memastikan env WAAPI_AI_* memiliki default aman serta pembersihan trailing slash Base URL.
func TestConfig_AIDefaultDanNormalisasi(t *testing.T) {
	t.Setenv("WAAPI_AI_BASE_URL", " http://127.0.0.1:11434/v1/ ")
	t.Setenv("WAAPI_AI_API_KEY", "sk-rahasia")
	t.Setenv("WAAPI_AI_MODEL", " qwen2.5:7b ")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load dengan env WAAPI_AI_* gagal: %v", err)
	}
	if cfg.AIBaseURL != "http://127.0.0.1:11434/v1" {
		t.Fatalf("AIBaseURL diharapkan tanpa trailing slash, didapat %q", cfg.AIBaseURL)
	}
	if cfg.AIAPIKey != "sk-rahasia" || cfg.AIModel != "qwen2.5:7b" {
		t.Fatalf("AIAPIKey/AIModel tidak sesuai: key=%q model=%q", cfg.AIAPIKey, cfg.AIModel)
	}
	if cfg.AITimeout != 20*time.Second || cfg.AIMaxConcurrency != 2 {
		t.Fatalf("default AI tidak sesuai: timeout=%v conc=%d", cfg.AITimeout, cfg.AIMaxConcurrency)
	}

	var zero Config
	zero.Normalize()
	if zero.AITimeout != 20*time.Second || zero.AIMaxConcurrency != 2 || zero.AIBaseURL != "" {
		t.Fatalf("Normalize nilai nol AI tidak sesuai: %+v", zero)
	}
}

// TestConfig_DefaultDataDirFallback memverifikasi urutan penentuan DataDir:
// WAAPI_DATA_DIR eksplisit -> /var/lib/waapi (control.sock atau direktori) -> $HOME/.wa-api.
func TestConfig_DefaultDataDirFallback(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		t.Fatalf("gagal membaca UserHomeDir: %v", err)
	}
	expectedHomeDir, err := filepath.Abs(filepath.Join(home, ".wa-api"))
	if err != nil {
		t.Fatalf("gagal resolve expectedHomeDir: %v", err)
	}

	origSystemDir := systemDataDir
	t.Cleanup(func() { systemDataDir = origSystemDir })

	t.Run("env WAAPI_DATA_DIR tetap prioritas tertinggi", func(t *testing.T) {
		sysDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(sysDir, "control.sock"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		customDir := filepath.Join(t.TempDir(), "custom-waapi")
		systemDataDir = sysDir
		t.Setenv("WAAPI_DATA_DIR", customDir)

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		want, _ := filepath.Abs(customDir)
		if cfg.DataDir != want {
			t.Fatalf("DataDir diharapkan %q, didapat %q", want, cfg.DataDir)
		}
	})

	t.Run("memilih direktori sistem saat control.sock tersedia", func(t *testing.T) {
		sysDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(sysDir, "control.sock"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		systemDataDir = sysDir
		t.Setenv("WAAPI_DATA_DIR", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		want, _ := filepath.Abs(sysDir)
		if cfg.DataDir != want {
			t.Fatalf("DataDir diharapkan %q, didapat %q", want, cfg.DataDir)
		}
	})

	t.Run("memilih direktori sistem saat folder ada meski control.sock belum ada", func(t *testing.T) {
		sysDir := t.TempDir()
		systemDataDir = sysDir
		t.Setenv("WAAPI_DATA_DIR", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		want, _ := filepath.Abs(sysDir)
		if cfg.DataDir != want {
			t.Fatalf("DataDir diharapkan %q, didapat %q", want, cfg.DataDir)
		}

		// Pastikan Config.Normalize memakai logika fallback yang konsisten.
		var zero Config
		zero.Normalize()
		if zero.DataDir != sysDir {
			t.Fatalf("Normalize DataDir diharapkan %q, didapat %q", sysDir, zero.DataDir)
		}
	})

	t.Run("fallback ke HOME/.wa-api saat direktori sistem tidak ada", func(t *testing.T) {
		systemDataDir = filepath.Join(t.TempDir(), "tidak-ada")
		t.Setenv("WAAPI_DATA_DIR", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.DataDir != expectedHomeDir {
			t.Fatalf("DataDir diharapkan %q, didapat %q", expectedHomeDir, cfg.DataDir)
		}
	})

	t.Run("fallback ke HOME/.wa-api saat path sistem berupa berkas bukan direktori", func(t *testing.T) {
		notDir := filepath.Join(t.TempDir(), "waapi-file")
		if err := os.WriteFile(notDir, []byte("bukan direktori"), 0o600); err != nil {
			t.Fatal(err)
		}
		systemDataDir = notDir
		t.Setenv("WAAPI_DATA_DIR", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.DataDir != expectedHomeDir {
			t.Fatalf("DataDir diharapkan %q, didapat %q", expectedHomeDir, cfg.DataDir)
		}
	})

	t.Run("fallback ke HOME/.wa-api saat direktori sistem tidak dapat diakses", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("uji izin direktori POSIX 0000 hanya berlaku untuk user non-root di Unix")
		}
		lockedDir := filepath.Join(t.TempDir(), "locked")
		if err := os.Mkdir(lockedDir, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(lockedDir, 0o700) })

		systemDataDir = lockedDir
		t.Setenv("WAAPI_DATA_DIR", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.DataDir != expectedHomeDir {
			t.Fatalf("DataDir diharapkan %q, didapat %q", expectedHomeDir, cfg.DataDir)
		}
	})
}

// TestConfig_MemoryBudgetSelarasGOMEMLIMIT memastikan budget governor otomatis mengikuti 80% GOMEMLIMIT
// atau WAAPI_MEMORY_LIMIT_MIB bila WAAPI_MEMORY_BUDGET_MIB tidak disetel eksplisit.
func TestConfig_MemoryBudgetSelarasGOMEMLIMIT(t *testing.T) {
	t.Run("GOMEMLIMIT 80MiB tanpa profile menghasilkan budget 64 MiB", func(t *testing.T) {
		t.Setenv("WAAPI_PROFILE", "")
		t.Setenv("WAAPI_MEMORY_LIMIT_MIB", "")
		t.Setenv("WAAPI_MEMORY_BUDGET_MIB", "")
		t.Setenv("GOMEMLIMIT", "80MiB")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.MemoryBudgetMiB != 64 {
			t.Fatalf("MemoryBudgetMiB diharapkan 64, didapat %d", cfg.MemoryBudgetMiB)
		}
	})

	t.Run("WAAPI_MEMORY_BUDGET_MIB eksplisit tetap prioritas tertinggi", func(t *testing.T) {
		t.Setenv("WAAPI_PROFILE", "")
		t.Setenv("WAAPI_MEMORY_BUDGET_MIB", "50")
		t.Setenv("GOMEMLIMIT", "80MiB")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.MemoryBudgetMiB != 50 {
			t.Fatalf("MemoryBudgetMiB eksplisit diharapkan 50, didapat %d", cfg.MemoryBudgetMiB)
		}
	})

	t.Run("tanpa GOMEMLIMIT mempertahankan default profil lean 22 MiB", func(t *testing.T) {
		t.Setenv("WAAPI_PROFILE", "")
		t.Setenv("WAAPI_MEMORY_LIMIT_MIB", "")
		t.Setenv("WAAPI_MEMORY_BUDGET_MIB", "")
		t.Setenv("GOMEMLIMIT", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.MemoryBudgetMiB != 22 {
			t.Fatalf("MemoryBudgetMiB default lean diharapkan 22, didapat %d", cfg.MemoryBudgetMiB)
		}
	})

	t.Run("GOMEMLIMIT off memakai default profil", func(t *testing.T) {
		t.Setenv("WAAPI_PROFILE", "")
		t.Setenv("WAAPI_MEMORY_LIMIT_MIB", "")
		t.Setenv("WAAPI_MEMORY_BUDGET_MIB", "")
		t.Setenv("GOMEMLIMIT", "off")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.MemoryBudgetMiB != 22 {
			t.Fatalf("MemoryBudgetMiB untuk GOMEMLIMIT=off diharapkan 22, didapat %d", cfg.MemoryBudgetMiB)
		}
	})

	t.Run("WAAPI_MEMORY_LIMIT_MIB tanpa GOMEMLIMIT menyesuaikan budget 80 persen", func(t *testing.T) {
		t.Setenv("WAAPI_PROFILE", "")
		t.Setenv("WAAPI_MEMORY_LIMIT_MIB", "60")
		t.Setenv("WAAPI_MEMORY_BUDGET_MIB", "")
		t.Setenv("GOMEMLIMIT", "")

		cfg, err := Load()
		if err != nil {
			t.Fatalf("Load gagal: %v", err)
		}
		if cfg.MemoryBudgetMiB != 48 {
			t.Fatalf("MemoryBudgetMiB diharapkan 48, didapat %d", cfg.MemoryBudgetMiB)
		}
	})
}
