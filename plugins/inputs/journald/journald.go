//go:generate ../../../tools/readme_config_includer/generator
//go:build linux

package journald

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/config"
	"github.com/influxdata/telegraf/filter"
	"github.com/influxdata/telegraf/metric"
	"github.com/influxdata/telegraf/plugins/inputs"
)

//go:embed sample.conf
var sampleConfig string

// Priority level names indexed by numeric value.
var priorityNames = [8]string{
	"emerg", "alert", "crit", "err", "warning", "notice", "info", "debug",
}

// Known journal fields that are mapped to tags.
var tagFields = map[string]string{
	"_SYSTEMD_UNIT":      "unit",
	"_SYSTEMD_USER_UNIT": "user_unit",
	"SYSLOG_IDENTIFIER":  "syslog_identifier",
	"_TRANSPORT":          "transport",
	"_HOSTNAME":           "hostname",
	"_COMM":               "comm",
	"_BOOT_ID":            "boot_id",
	"_SYSTEMD_SLICE":      "slice",
}

// Known journal fields mapped to numeric metric fields.
var numericFields = map[string]string{
	"_PID":             "pid",
	"_UID":             "uid",
	"_GID":             "gid",
	"SYSLOG_FACILITY":  "syslog_facility",
}

type empty struct{}
type semaphore chan empty

type Journald struct {
	Path                string          `toml:"path"`
	Units               []string        `toml:"units"`
	Identifiers         []string        `toml:"identifiers"`
	Priority            string          `toml:"priority"`
	Facilities          []int           `toml:"facilities"`
	Matches             []string        `toml:"matches"`
	CurrentBoot         bool            `toml:"current_boot"`
	Kernel              bool            `toml:"kernel"`
	Directory           string          `toml:"directory"`
	Namespace           string          `toml:"namespace"`
	InitialReadOffset   string          `toml:"initial_read_offset"`
	RestartDelay        config.Duration `toml:"restart_delay"`
	MaxUndeliveredLines int             `toml:"max_undelivered_lines"`
	FieldInclude        []string        `toml:"field_include"`
	FieldExclude        []string        `toml:"field_exclude"`
	Log                 telegraf.Logger `toml:"-"`

	resolvedPath string
	fieldFilter  filter.Filter
	cursor       string
	cursorMu     sync.Mutex

	acc    telegraf.TrackingAccumulator
	sem    semaphore
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (*Journald) SampleConfig() string {
	return sampleConfig
}

func (j *Journald) Init() error {
	if j.Path == "" {
		j.Path = "journalctl"
	}

	switch j.InitialReadOffset {
	case "":
		j.InitialReadOffset = "saved-or-tail"
	case "saved-or-tail", "saved-or-head", "tail", "head":
	default:
		return fmt.Errorf("invalid 'initial_read_offset' setting %q", j.InitialReadOffset)
	}

	if j.MaxUndeliveredLines <= 0 {
		return errors.New("max_undelivered_lines must be positive")
	}

	resolved, err := exec.LookPath(j.Path)
	if err != nil {
		return fmt.Errorf("could not find %q: %w", j.Path, err)
	}
	j.resolvedPath = resolved

	f, err := filter.NewIncludeExcludeFilter(j.FieldInclude, j.FieldExclude)
	if err != nil {
		return fmt.Errorf("compiling field filter: %w", err)
	}
	j.fieldFilter = f

	j.sem = make(semaphore, j.MaxUndeliveredLines)

	return nil
}

func (j *Journald) GetState() interface{} {
	j.cursorMu.Lock()
	defer j.cursorMu.Unlock()
	return j.cursor
}

func (j *Journald) SetState(state interface{}) error {
	cursor, ok := state.(string)
	if !ok {
		return errors.New("state has to be of type 'string'")
	}
	j.cursorMu.Lock()
	j.cursor = cursor
	j.cursorMu.Unlock()
	return nil
}

func (j *Journald) Start(acc telegraf.Accumulator) error {
	j.acc = acc.WithTracking(j.MaxUndeliveredLines)
	j.ctx, j.cancel = context.WithCancel(context.Background())

	// Delivery drain goroutine — releases semaphore slots when metrics are delivered.
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		for {
			select {
			case <-j.ctx.Done():
				return
			case <-j.acc.Delivered():
				<-j.sem
			}
		}
	}()

	// Main process loop goroutine.
	j.wg.Add(1)
	go func() {
		defer j.wg.Done()
		j.processLoop()
	}()

	return nil
}

func (j *Journald) Gather(_ telegraf.Accumulator) error {
	return nil
}

func (j *Journald) Stop() {
	j.cancel()
	j.wg.Wait()
}

func (j *Journald) buildArgs() []string {
	args := []string{"--output=json", "--follow"}

	for _, u := range j.Units {
		args = append(args, "--unit="+u)
	}
	for _, id := range j.Identifiers {
		args = append(args, "--identifier="+id)
	}
	if j.Priority != "" {
		args = append(args, "--priority="+j.Priority)
	}
	for _, f := range j.Facilities {
		args = append(args, "--facility="+strconv.Itoa(f))
	}
	if j.CurrentBoot {
		args = append(args, "--boot")
	}
	if j.Kernel {
		args = append(args, "--dmesg")
	}
	if j.Directory != "" {
		args = append(args, "--directory="+j.Directory)
	}
	if j.Namespace != "" {
		args = append(args, "--namespace="+j.Namespace)
	}

	// Determine starting position.
	j.cursorMu.Lock()
	cursor := j.cursor
	j.cursorMu.Unlock()

	switch j.InitialReadOffset {
	case "saved-or-tail":
		if cursor != "" {
			args = append(args, "--after-cursor="+cursor)
		} else {
			args = append(args, "--since=now")
		}
	case "saved-or-head":
		if cursor != "" {
			args = append(args, "--after-cursor="+cursor)
		}
		// no extra flag means read from head
	case "tail":
		args = append(args, "--since=now")
	case "head":
		// no extra flag
	}

	args = append(args, j.Matches...)

	return args
}

func (j *Journald) processLoop() {
	for {
		if j.ctx.Err() != nil {
			return
		}

		args := j.buildArgs()
		cmd := exec.CommandContext(j.ctx, j.resolvedPath, args...)
		j.Log.Infof("Starting: %s %s", j.resolvedPath, strings.Join(args, " "))

		stdout, err := cmd.StdoutPipe()
		if err != nil {
			j.acc.AddError(fmt.Errorf("creating stdout pipe: %w", err))
			return
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			j.acc.AddError(fmt.Errorf("creating stderr pipe: %w", err))
			return
		}

		if err := cmd.Start(); err != nil {
			j.acc.AddError(fmt.Errorf("starting journalctl: %w", err))
			if !j.sleepOrDone() {
				return
			}
			continue
		}

		// Drain stderr in background.
		var stderrWg sync.WaitGroup
		stderrWg.Add(1)
		go func() {
			defer stderrWg.Done()
			scanner := bufio.NewScanner(stderr)
			for scanner.Scan() {
				j.Log.Warnf("journalctl stderr: %s", scanner.Text())
			}
		}()

		// Read stdout: newline-delimited JSON.
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			m, cursor, err := j.parseJournalEntry(scanner.Bytes())
			if err != nil {
				j.acc.AddError(err)
				continue
			}

			// Backpressure: try non-blocking first, then block.
			select {
			case j.sem <- empty{}:
			default:
				select {
				case <-j.ctx.Done():
					stderrWg.Wait()
					return
				case j.sem <- empty{}:
				}
			}

			j.acc.AddTrackingMetricGroup([]telegraf.Metric{m})

			if cursor != "" {
				j.cursorMu.Lock()
				j.cursor = cursor
				j.cursorMu.Unlock()
			}
		}
		if err := scanner.Err(); err != nil && j.ctx.Err() == nil {
			j.acc.AddError(fmt.Errorf("reading journalctl stdout: %w", err))
		}

		stderrWg.Wait()
		if err := cmd.Wait(); err != nil && j.ctx.Err() == nil {
			j.Log.Warnf("journalctl exited: %v", err)
		}

		if !j.sleepOrDone() {
			return
		}
	}
}

// sleepOrDone waits for restart_delay or context cancellation.
// Returns true if the loop should continue, false if shutting down.
func (j *Journald) sleepOrDone() bool {
	select {
	case <-j.ctx.Done():
		return false
	case <-time.After(time.Duration(j.RestartDelay)):
		return true
	}
}

// parseJournalEntry decodes one JSON line from journalctl into a metric.
// It returns the metric, the journal cursor string, and any error.
func (j *Journald) parseJournalEntry(data []byte) (telegraf.Metric, string, error) {
	var entry map[string]interface{}
	if err := json.Unmarshal(data, &entry); err != nil {
		return nil, "", fmt.Errorf("parsing journal JSON: %w", err)
	}

	tags := make(map[string]string)
	fields := make(map[string]interface{})

	// Extract cursor.
	cursor, _ := entry["__CURSOR"].(string)

	// Timestamp from __REALTIME_TIMESTAMP (microseconds since epoch).
	ts := time.Now()
	if raw, ok := entry["__REALTIME_TIMESTAMP"].(string); ok {
		if usec, err := strconv.ParseInt(raw, 10, 64); err == nil {
			ts = time.Unix(usec/1_000_000, (usec%1_000_000)*1000)
		}
	}

	// MESSAGE field — may be a string or an array of byte values (binary data).
	switch v := entry["MESSAGE"].(type) {
	case string:
		fields["message"] = v
	case []interface{}:
		fields["message"] = decodeBinaryMessage(v)
	}

	// PRIORITY — tag as name, field as code.
	if raw, ok := entry["PRIORITY"].(string); ok {
		if code, err := strconv.ParseInt(raw, 10, 64); err == nil {
			fields["priority_code"] = code
			if code >= 0 && code < int64(len(priorityNames)) {
				tags["priority"] = priorityNames[code]
			}
		}
	}

	// Known tag fields.
	for journalKey, tagName := range tagFields {
		if v, ok := entry[journalKey].(string); ok && v != "" {
			tags[tagName] = v
		}
	}

	// Known numeric fields.
	for journalKey, fieldName := range numericFields {
		if raw, ok := entry[journalKey].(string); ok {
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				fields[fieldName] = n
			}
		}
	}

	// Extra fields through include/exclude filter.
	if j.fieldFilter != nil {
		for k, v := range entry {
			// Skip already-handled fields.
			if isKnownField(k) {
				continue
			}
			normalized := normalizeFieldName(k)
			if !j.fieldFilter.Match(normalized) {
				continue
			}
			if s, ok := v.(string); ok {
				fields[normalized] = s
			}
		}
	}

	m := metric.New("journald", tags, fields, ts)
	return m, cursor, nil
}

// decodeBinaryMessage converts a JSON array of byte values back to a string.
// journalctl encodes non-UTF8 MESSAGE fields as arrays of numbers.
func decodeBinaryMessage(arr []interface{}) string {
	buf := make([]byte, 0, len(arr))
	for _, v := range arr {
		switch n := v.(type) {
		case float64:
			buf = append(buf, byte(n))
		}
	}
	return string(buf)
}

// normalizeFieldName strips leading underscores and lowercases the name.
func normalizeFieldName(name string) string {
	return strings.ToLower(strings.TrimLeft(name, "_"))
}

// isKnownField returns true for journal fields that are already handled
// explicitly in the tag/field mapping.
func isKnownField(name string) bool {
	switch name {
	case "__CURSOR", "__REALTIME_TIMESTAMP", "__MONOTONIC_TIMESTAMP",
		"MESSAGE", "PRIORITY",
		"_SYSTEMD_UNIT", "_SYSTEMD_USER_UNIT", "SYSLOG_IDENTIFIER",
		"_TRANSPORT", "_HOSTNAME", "_COMM", "_BOOT_ID", "_SYSTEMD_SLICE",
		"_PID", "_UID", "_GID", "SYSLOG_FACILITY":
		return true
	}
	return false
}

func init() {
	inputs.Add("journald", func() telegraf.Input {
		return &Journald{
			Path:                "journalctl",
			InitialReadOffset:   "saved-or-tail",
			RestartDelay:        config.Duration(5 * time.Second),
			MaxUndeliveredLines: 1000,
		}
	})
}
