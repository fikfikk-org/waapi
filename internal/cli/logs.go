package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"
)

type logsOptions struct {
	instance string
	lines    int
	since    string
	minLevel int // 0=debug, 1=info, 2=warn, 3=error
	follow   bool
	raw      bool
	color    bool
}

type logKV struct {
	key string
	val string
}

type parsedLogRecord struct {
	rawTime  string
	level    string
	msg      string
	instance string
	module   string
	attrs    []logKV
}

// runLogs memantau log service systemd waapi dengan tampilan ringkas berwarna dan opsi filter fleksibel.
func runLogs(ctx context.Context, args []string) error {
	opts, err := parseLogsArgs(args)
	if err != nil {
		return err
	}
	opts.color = stdoutIsTTY()

	jArgs := buildJournalctlArgs(opts)
	c := exec.CommandContext(ctx, "journalctl", jArgs...)
	c.Stderr = os.Stderr
	c.Stdin = os.Stdin

	if opts.raw {
		c.Stdout = os.Stdout
		return c.Run()
	}

	stdout, err := c.StdoutPipe()
	if err != nil {
		return fmt.Errorf("buat pipe journalctl: %w", err)
	}
	if err := c.Start(); err != nil {
		return fmt.Errorf("jalankan journalctl: %w", err)
	}

	streamErr := streamFormattedLogs(stdout, os.Stdout, opts)
	waitErr := c.Wait()
	if streamErr != nil {
		return streamErr
	}
	return waitErr
}

// parseLogsArgs mem-parse argumen waapi logs secara independen terhadap urutan flag dan target instance.
func parseLogsArgs(args []string) (logsOptions, error) {
	opts := logsOptions{
		lines:    100,
		minLevel: 0,
		follow:   true,
	}

	for i := 0; i < len(args); i++ {
		a := strings.TrimSpace(args[i])
		if a == "" {
			continue
		}
		switch {
		case a == "--raw":
			opts.raw = true
		case a == "--no-follow":
			opts.follow = false
		case a == "-f" || a == "--follow":
			opts.follow = true
		case a == "-n" || a == "--lines":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("opsi %s memerlukan angka positif", a)
			}
			i++
			n, err := strconv.Atoi(strings.TrimSpace(args[i]))
			if err != nil || n <= 0 {
				return opts, fmt.Errorf("nilai %s tidak valid: %q", a, args[i])
			}
			opts.lines = n
		case strings.HasPrefix(a, "--lines="):
			val := strings.TrimPrefix(a, "--lines=")
			n, err := strconv.Atoi(strings.TrimSpace(val))
			if err != nil || n <= 0 {
				return opts, fmt.Errorf("nilai --lines tidak valid: %q", val)
			}
			opts.lines = n
		case a == "--since":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("opsi --since memerlukan nilai waktu (contoh: 1h, 30m, today)")
			}
			i++
			opts.since = normalizeJournalSince(args[i])
		case strings.HasPrefix(a, "--since="):
			opts.since = normalizeJournalSince(strings.TrimPrefix(a, "--since="))
		case a == "--level":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("opsi --level memerlukan nilai (debug|info|warn|error)")
			}
			i++
			lvl, ok := parseLogLevelRank(args[i])
			if !ok {
				return opts, fmt.Errorf("level log tidak dikenal: %q (gunakan debug, info, warn, atau error)", args[i])
			}
			opts.minLevel = lvl
		case strings.HasPrefix(a, "--level="):
			val := strings.TrimPrefix(a, "--level=")
			lvl, ok := parseLogLevelRank(val)
			if !ok {
				return opts, fmt.Errorf("level log tidak dikenal: %q (gunakan debug, info, warn, atau error)", val)
			}
			opts.minLevel = lvl
		case strings.HasPrefix(a, "-"):
			return opts, fmt.Errorf("opsi tidak dikenal untuk logs: %q (gunakan -n, --since, --level, --no-follow, atau --raw)", a)
		default:
			if opts.instance != "" {
				return opts, fmt.Errorf("terlalu banyak argumen untuk logs: %q", a)
			}
			opts.instance = a
		}
	}
	return opts, nil
}

// normalizeJournalSince mengonversi durasi ringkas seperti 30m/2h/7d menjadi format yang diterima semua versi journalctl.
func normalizeJournalSince(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) < 2 {
		return s
	}
	unit := s[len(s)-1]
	numPart := s[:len(s)-1]
	n, err := strconv.Atoi(numPart)
	if err != nil || n <= 0 {
		return s
	}
	switch unit {
	case 's':
		return fmt.Sprintf("%d seconds ago", n)
	case 'm':
		return fmt.Sprintf("%d minutes ago", n)
	case 'h':
		return fmt.Sprintf("%d hours ago", n)
	case 'd':
		return fmt.Sprintf("%d days ago", n)
	default:
		return s
	}
}

func buildJournalctlArgs(opts logsOptions) []string {
	jArgs := []string{"-u", "waapi", "--no-pager"}
	if opts.follow {
		jArgs = append(jArgs, "-f")
	}
	if !opts.raw {
		jArgs = append(jArgs, "--output=cat")
	}
	fetchLines := opts.lines
	if !opts.raw && opts.minLevel > 0 && fetchLines < 500 {
		fetchLines = 500
	}
	jArgs = append(jArgs, "-n", strconv.Itoa(fetchLines))
	if opts.since != "" {
		jArgs = append(jArgs, "--since", opts.since)
	}
	if opts.instance != "" {
		jArgs = append(jArgs, "-g", opts.instance)
	}
	return jArgs
}

func streamFormattedLogs(r io.Reader, w io.Writer, opts logsOptions) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		if formatted, ok := formatLogLine(sc.Text(), opts); ok {
			if _, err := fmt.Fprintln(w, formatted); err != nil {
				return err
			}
		}
	}
	return sc.Err()
}

// formatLogLine mem-parse baris slog (teks atau JSON) dari journalctl menjadi tampilan 1 baris yang ringkas dan mudah dibaca.
func formatLogLine(line string, opts logsOptions) (string, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return "", false
	}

	rec, ok := parseLogLine(trimmed)
	if !ok {
		// Baris non-slog (mis. output systemd biasa): lewati bila ada filter instance atau level warn/error.
		if opts.instance != "" || opts.minLevel >= 2 {
			return "", false
		}
		return trimmed, true
	}

	if opts.instance != "" && !recordMatchesInstance(rec, opts.instance) {
		return "", false
	}
	lvlRank, known := parseLogLevelRank(rec.level)
	if known && lvlRank < opts.minLevel {
		return "", false
	}

	return renderLogRecord(rec, opts.color), true
}

func parseLogLevelRank(raw string) (int, bool) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "DEBUG":
		return 0, true
	case "INFO":
		return 1, true
	case "WARN", "WARNING":
		return 2, true
	case "ERROR":
		return 3, true
	default:
		return 1, false
	}
}

func recordMatchesInstance(rec parsedLogRecord, target string) bool {
	if strings.EqualFold(rec.instance, target) {
		return true
	}
	if strings.EqualFold(rec.module, "wa/"+target) ||
		strings.HasPrefix(strings.ToLower(rec.module), "wa/"+strings.ToLower(target)+"/") {
		return true
	}
	return false
}

func parseLogLine(line string) (parsedLogRecord, bool) {
	// Lepaskan prefix syslog bila baris bukan berasal dari --output=cat.
	if idx := strings.Index(line, "]: time="); idx > 0 {
		line = line[idx+3:]
	} else if idx := strings.Index(line, "]: {"); idx > 0 {
		line = line[idx+3:]
	}

	if strings.HasPrefix(line, "{") && strings.HasSuffix(line, "}") {
		return parseJSONLogLine(line)
	}
	if !strings.Contains(line, "level=") || !strings.Contains(line, "msg=") {
		return parsedLogRecord{}, false
	}
	return parseTextSlogLine(line)
}

func parseJSONLogLine(line string) (parsedLogRecord, bool) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return parsedLogRecord{}, false
	}
	var rec parsedLogRecord
	keys := make([]string, 0, len(raw))
	for k := range raw {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := fmt.Sprint(raw[k])
		assignLogField(&rec, k, v)
	}
	if rec.msg == "" && rec.level == "" {
		return parsedLogRecord{}, false
	}
	return rec, true
}

func parseTextSlogLine(line string) (parsedLogRecord, bool) {
	var rec parsedLogRecord
	i := 0
	n := len(line)
	for i < n {
		for i < n && line[i] == ' ' {
			i++
		}
		if i >= n {
			break
		}
		eq := strings.IndexByte(line[i:], '=')
		if eq <= 0 {
			break
		}
		key := line[i : i+eq]
		i += eq + 1
		if i >= n {
			assignLogField(&rec, key, "")
			break
		}
		var val string
		if line[i] == '"' {
			start := i
			i++
			for i < n {
				if line[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if line[i] == '"' {
					i++
					break
				}
				i++
			}
			if uq, err := strconv.Unquote(line[start:i]); err == nil {
				val = uq
			} else {
				val = strings.Trim(line[start:i], `"`)
			}
		} else {
			start := i
			for i < n && line[i] != ' ' {
				i++
			}
			val = line[start:i]
		}
		assignLogField(&rec, key, val)
	}
	if rec.msg == "" && rec.level == "" {
		return parsedLogRecord{}, false
	}
	return rec, true
}

func assignLogField(rec *parsedLogRecord, key, val string) {
	switch key {
	case "time":
		rec.rawTime = val
	case "level":
		rec.level = strings.ToUpper(val)
	case "msg":
		rec.msg = val
	case "instance":
		rec.instance = val
	case "module":
		rec.module = val
	default:
		rec.attrs = append(rec.attrs, logKV{key: key, val: val})
	}
}

func renderLogRecord(rec parsedLogRecord, color bool) string {
	ts := formatLogTimestamp(rec.rawTime)
	lvlText, lvlColor := formatLogLevelBadge(rec.level)
	scope := formatLogScope(rec)

	var b strings.Builder
	if ts != "" {
		b.WriteString(colorize(color, ansiDim, ts))
		b.WriteByte(' ')
	}
	b.WriteString(colorize(color, lvlColor, lvlText))
	b.WriteByte(' ')
	b.WriteString(colorize(color, ansiDim, "["+scope+"]"))
	b.WriteByte(' ')
	b.WriteString(rec.msg)

	attrs := formatLogAttrs(rec, color)
	if len(attrs) > 0 {
		b.WriteString("  ")
		b.WriteString(strings.Join(attrs, " "))
	}
	return b.String()
}

func formatLogTimestamp(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.Local().Format("01-02 15:04:05")
	}
	return s
}

func formatLogLevelBadge(level string) (string, string) {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "DEBUG":
		return "DEBUG", ansiDim
	case "INFO":
		return "INFO ", ansiCyan
	case "WARN", "WARNING":
		return "WARN ", ansiYellow
	case "ERROR":
		return "ERROR", ansiRed
	default:
		return "INFO ", ansiCyan
	}
}

func formatLogScope(rec parsedLogRecord) string {
	if rec.instance != "" {
		return rec.instance
	}
	if rec.module != "" {
		if strings.HasPrefix(rec.module, "wa/") {
			return strings.TrimPrefix(rec.module, "wa/")
		}
		return rec.module
	}
	return "daemon"
}

func formatLogAttrs(rec parsedLogRecord, color bool) []string {
	hasBytes := false
	cryptoHealthy := rec.level == "INFO"
	valByKey := make(map[string]string, len(rec.attrs))
	for _, kv := range rec.attrs {
		valByKey[kv.key] = kv.val
		if kv.key == "bytes" {
			hasBytes = true
		}
	}
	// Sembunyikan metrik self-check kripto saat normal di level INFO agar baris log tetap ringkas; tampilkan penuh jika ada anomali.
	if cryptoHealthy {
		if v, ok := valByKey["upload_url_ok"]; ok && v != "true" {
			cryptoHealthy = false
		}
		for _, k := range []string{"media_key_len", "enc_sha_len", "file_sha_len"} {
			if v, ok := valByKey[k]; ok && v != "32" {
				cryptoHealthy = false
			}
		}
	}

	out := make([]string, 0, len(rec.attrs))
	for _, kv := range rec.attrs {
		if kv.val == "" {
			continue
		}
		switch kv.key {
		case "server_ts":
			continue
		case "file_length":
			if hasBytes {
				continue
			}
			if n, err := strconv.ParseInt(kv.val, 10, 64); err == nil {
				out = append(out, "size="+formatBytes(n))
				continue
			}
		case "bytes":
			if n, err := strconv.ParseInt(kv.val, 10, 64); err == nil {
				out = append(out, "size="+formatBytes(n))
				continue
			}
		case "upload_url_ok", "media_key_len", "enc_sha_len", "file_sha_len":
			if cryptoHealthy {
				continue
			}
		case "to", "to_jid":
			out = append(out, "to="+strings.TrimSuffix(kv.val, "@s.whatsapp.net"))
			continue
		case "message_id":
			out = append(out, "id="+kv.val)
			continue
		case "filename":
			out = append(out, "file="+kv.val)
			continue
		case "latency_ms":
			out = append(out, kv.val+"ms")
			continue
		case "err":
			out = append(out, colorize(color, ansiRed, "err="+kv.val))
			continue
		}
		out = append(out, kv.key+"="+kv.val)
	}
	return out
}
