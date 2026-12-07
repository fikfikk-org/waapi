// Package cli mengimplementasikan seluruh subcommand terminal waapi tanpa membuka database secara langsung.
package cli

import (
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/mdp/qrterminal/v3"
)

const (
	ansiReset  = "\033[0m"
	ansiDim    = "\033[2m"
	ansiRed    = "\033[31m"
	ansiGreen  = "\033[32m"
	ansiYellow = "\033[33m"
	ansiCyan   = "\033[36m"
)

// stdoutIsTTY memeriksa apakah stdout berupa terminal interaktif dan pewarnaan tidak dimatikan via NO_COLOR/TERM=dumb.
func stdoutIsTTY() bool {
	if os.Getenv("NO_COLOR") != "" || strings.EqualFold(os.Getenv("TERM"), "dumb") {
		return false
	}
	fi, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}

// colorize membungkus teks dengan kode ANSI hanya jika color aktif dan kode tidak kosong.
func colorize(color bool, code, s string) string {
	if !color || code == "" || s == "" {
		return s
	}
	return code + s + ansiReset
}

type tableCell struct {
	text  string
	color string
}

// renderAlignedTable mencetak tabel rata kiri berdasarkan lebar karakter terlihat sehingga kode ANSI tidak merusak perataan kolom.
func renderAlignedTable(w io.Writer, headers []string, rows [][]tableCell, color bool) error {
	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = utf8.RuneCountInString(h)
	}
	for _, row := range rows {
		for i := 0; i < len(row) && i < len(widths); i++ {
			if n := utf8.RuneCountInString(row[i].text); n > widths[i] {
				widths[i] = n
			}
		}
	}

	var b strings.Builder
	for i, h := range headers {
		if i > 0 {
			b.WriteString("   ")
		}
		b.WriteString(h)
		if i < len(headers)-1 {
			if pad := widths[i] - utf8.RuneCountInString(h); pad > 0 {
				b.WriteString(strings.Repeat(" ", pad))
			}
		}
	}
	b.WriteByte('\n')

	for _, row := range rows {
		for i := 0; i < len(headers); i++ {
			if i > 0 {
				b.WriteString("   ")
			}
			var cell tableCell
			if i < len(row) {
				cell = row[i]
			}
			b.WriteString(colorize(color, cell.color, cell.text))
			if i < len(headers)-1 {
				if pad := widths[i] - utf8.RuneCountInString(cell.text); pad > 0 {
					b.WriteString(strings.Repeat(" ", pad))
				}
			}
		}
		b.WriteByte('\n')
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// newTabWriter membuat tabwriter standar untuk output tabel CLI yang rapi.
func newTabWriter(w io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(w, 0, 4, 3, ' ', 0)
}

// renderQR mencetak kode QR ASCII langsung di terminal.
func renderQR(code string) {
	qrterminal.GenerateHalfBlock(code, qrterminal.L, os.Stdout)
}

// formatBytes mengubah ukuran byte menjadi string KB/MB yang mudah dibaca.
func formatBytes(b int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
	)
	switch {
	case b >= mb:
		return fmt.Sprintf("%.1f MB", float64(b)/float64(mb))
	case b >= kb:
		return fmt.Sprintf("%d KB", b/kb)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

// formatTime mengubah unix timestamp menjadi tanggal lokal atau "-" jika nol.
func formatTime(ts int64) string {
	if ts <= 0 {
		return "-"
	}
	return time.Unix(ts, 0).Format("2006-01-02 15:04:05")
}

// formatDuration mengubah detik uptime menjadi format ringkas seperti 3d4h12m.
func formatDuration(sec int64) string {
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	days := sec / 86400
	sec %= 86400
	hours := sec / 3600
	sec %= 3600
	mins := sec / 60
	var parts []string
	if days > 0 {
		parts = append(parts, fmt.Sprintf("%dd", days))
	}
	if hours > 0 {
		parts = append(parts, fmt.Sprintf("%dh", hours))
	}
	if mins > 0 && days == 0 {
		parts = append(parts, fmt.Sprintf("%dm", mins))
	}
	return strings.Join(parts, "")
}

