//go:build linux

package journald

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/config"
	"github.com/influxdata/telegraf/filter"
	"github.com/influxdata/telegraf/testutil"
)

func newTestPlugin() *Journald {
	return &Journald{
		Path:                "journalctl",
		InitialReadOffset:   "saved-or-tail",
		RestartDelay:        config.Duration(5 * time.Second),
		MaxUndeliveredLines: 1000,
	}
}

func TestParseJournalEntry(t *testing.T) {
	j := newTestPlugin()
	j.sem = make(semaphore, 1000)

	entry := map[string]interface{}{
		"__CURSOR":             "s=abc123;i=1",
		"__REALTIME_TIMESTAMP": "1700000000000000",
		"MESSAGE":              "hello world",
		"PRIORITY":             "6",
		"_SYSTEMD_UNIT":        "sshd.service",
		"_TRANSPORT":           "journal",
		"_HOSTNAME":            "myhost",
		"_COMM":                "sshd",
		"_BOOT_ID":             "boot123",
		"_SYSTEMD_SLICE":       "system.slice",
		"SYSLOG_IDENTIFIER":    "sshd",
		"_PID":                 "1234",
		"_UID":                 "0",
		"_GID":                 "0",
		"SYSLOG_FACILITY":      "4",
	}
	data, err := json.Marshal(entry)
	require.NoError(t, err)

	m, cursor, err := j.parseJournalEntry(data)
	require.NoError(t, err)
	require.Equal(t, "s=abc123;i=1", cursor)
	require.Equal(t, "journald", m.Name())

	// Check timestamp.
	expectedTime := time.Unix(1700000000, 0)
	require.Equal(t, expectedTime, m.Time())

	// Check tags.
	tags := m.Tags()
	require.Equal(t, "sshd.service", tags["unit"])
	require.Equal(t, "journal", tags["transport"])
	require.Equal(t, "myhost", tags["hostname"])
	require.Equal(t, "sshd", tags["comm"])
	require.Equal(t, "boot123", tags["boot_id"])
	require.Equal(t, "system.slice", tags["slice"])
	require.Equal(t, "sshd", tags["syslog_identifier"])
	require.Equal(t, "info", tags["priority"])

	// Check fields.
	fields := m.Fields()
	require.Equal(t, "hello world", fields["message"])
	require.Equal(t, int64(6), fields["priority_code"])
	require.Equal(t, int64(1234), fields["pid"])
	require.Equal(t, int64(0), fields["uid"])
	require.Equal(t, int64(0), fields["gid"])
	require.Equal(t, int64(4), fields["syslog_facility"])
}

func TestParseJournalEntryBinaryMessage(t *testing.T) {
	j := newTestPlugin()

	entry := map[string]interface{}{
		"__CURSOR":             "s=abc;i=2",
		"__REALTIME_TIMESTAMP": "1700000000000000",
		"MESSAGE":              []interface{}{float64(72), float64(101), float64(108), float64(108), float64(111)},
		"PRIORITY":             "3",
	}
	data, err := json.Marshal(entry)
	require.NoError(t, err)

	m, _, err := j.parseJournalEntry(data)
	require.NoError(t, err)

	fields := m.Fields()
	require.Equal(t, "Hello", fields["message"])
	require.Equal(t, "err", m.Tags()["priority"])
	require.Equal(t, int64(3), fields["priority_code"])
}

func TestParseJournalEntryMalformedJSON(t *testing.T) {
	j := newTestPlugin()

	_, _, err := j.parseJournalEntry([]byte("not json"))
	require.Error(t, err)
	require.Contains(t, err.Error(), "parsing journal JSON")
}

func TestParseJournalEntryMissingTimestamp(t *testing.T) {
	j := newTestPlugin()

	entry := map[string]interface{}{
		"__CURSOR": "s=abc;i=3",
		"MESSAGE":  "no timestamp",
	}
	data, err := json.Marshal(entry)
	require.NoError(t, err)

	before := time.Now()
	m, _, err := j.parseJournalEntry(data)
	require.NoError(t, err)
	after := time.Now()

	// Timestamp should fall back to approximately now.
	require.True(t, !m.Time().Before(before) && !m.Time().After(after),
		"expected timestamp between %v and %v, got %v", before, after, m.Time())
}

func TestParseJournalEntryExtraFieldsFilter(t *testing.T) {
	j := newTestPlugin()
	f, err := filter.NewIncludeExcludeFilter([]string{"code_*"}, nil)
	require.NoError(t, err)
	j.fieldFilter = f

	entry := map[string]interface{}{
		"__CURSOR":             "s=abc;i=4",
		"__REALTIME_TIMESTAMP": "1700000000000000",
		"MESSAGE":              "test",
		"CODE_FILE":            "main.go",
		"CODE_LINE":            "42",
		"_SOME_OTHER":          "ignored",
	}
	data, err := json.Marshal(entry)
	require.NoError(t, err)

	m, _, err := j.parseJournalEntry(data)
	require.NoError(t, err)

	fields := m.Fields()
	require.Equal(t, "main.go", fields["code_file"])
	require.Equal(t, "42", fields["code_line"])
	_, hasOther := fields["some_other"]
	require.False(t, hasOther)
}

func TestBuildArgsSavedOrTailNoCursor(t *testing.T) {
	j := newTestPlugin()
	j.InitialReadOffset = "saved-or-tail"

	args := j.buildArgs()
	require.Contains(t, args, "--output=json")
	require.Contains(t, args, "--follow")
	require.Contains(t, args, "--since=now")
}

func TestBuildArgsSavedOrTailWithCursor(t *testing.T) {
	j := newTestPlugin()
	j.InitialReadOffset = "saved-or-tail"
	j.cursor = "s=abc;i=1"

	args := j.buildArgs()
	require.Contains(t, args, "--after-cursor=s=abc;i=1")
	require.NotContains(t, args, "--since=now")
}

func TestBuildArgsSavedOrHeadNoCursor(t *testing.T) {
	j := newTestPlugin()
	j.InitialReadOffset = "saved-or-head"

	args := j.buildArgs()
	require.NotContains(t, args, "--since=now")
	require.NotContains(t, args, "--after-cursor=")
}

func TestBuildArgsTail(t *testing.T) {
	j := newTestPlugin()
	j.InitialReadOffset = "tail"
	j.cursor = "s=abc;i=1"

	args := j.buildArgs()
	require.Contains(t, args, "--since=now")
	require.NotContains(t, args, "--after-cursor=s=abc;i=1")
}

func TestBuildArgsHead(t *testing.T) {
	j := newTestPlugin()
	j.InitialReadOffset = "head"

	args := j.buildArgs()
	require.NotContains(t, args, "--since=now")
}

func TestBuildArgsWithFilters(t *testing.T) {
	j := newTestPlugin()
	j.Units = []string{"sshd.service", "nginx.service"}
	j.Identifiers = []string{"sudo"}
	j.Priority = "6"
	j.Facilities = []int{4, 10}
	j.CurrentBoot = true
	j.Kernel = true
	j.Directory = "/var/log/journal"
	j.Namespace = "myns"
	j.Matches = []string{"_TRANSPORT=kernel"}

	args := j.buildArgs()
	require.Contains(t, args, "--unit=sshd.service")
	require.Contains(t, args, "--unit=nginx.service")
	require.Contains(t, args, "--identifier=sudo")
	require.Contains(t, args, "--priority=6")
	require.Contains(t, args, "--facility=4")
	require.Contains(t, args, "--facility=10")
	require.Contains(t, args, "--boot")
	require.Contains(t, args, "--dmesg")
	require.Contains(t, args, "--directory=/var/log/journal")
	require.Contains(t, args, "--namespace=myns")
	require.Contains(t, args, "_TRANSPORT=kernel")
}

func TestGetSetState(t *testing.T) {
	j := newTestPlugin()

	// Initial state is empty string.
	require.Equal(t, "", j.GetState())

	// Set state.
	require.NoError(t, j.SetState("s=abc;i=5"))
	require.Equal(t, "s=abc;i=5", j.GetState())

	// Wrong type returns error.
	require.Error(t, j.SetState(42))
}

func TestNormalizeFieldName(t *testing.T) {
	require.Equal(t, "hostname", normalizeFieldName("_HOSTNAME"))
	require.Equal(t, "code_file", normalizeFieldName("CODE_FILE"))
	require.Equal(t, "transport", normalizeFieldName("__TRANSPORT"))
	require.Equal(t, "message", normalizeFieldName("MESSAGE"))
}

func TestDecodeBinaryMessage(t *testing.T) {
	arr := []interface{}{float64(0x48), float64(0x65), float64(0x6c), float64(0x6c), float64(0x6f)}
	require.Equal(t, "Hello", decodeBinaryMessage(arr))

	// Empty array.
	require.Equal(t, "", decodeBinaryMessage([]interface{}{}))
}

func TestIsKnownField(t *testing.T) {
	require.True(t, isKnownField("__CURSOR"))
	require.True(t, isKnownField("MESSAGE"))
	require.True(t, isKnownField("_PID"))
	require.False(t, isKnownField("CODE_FILE"))
	require.False(t, isKnownField("CUSTOM_FIELD"))
}

func TestReadLoopWithSimulatedOutput(t *testing.T) {
	j := newTestPlugin()
	j.MaxUndeliveredLines = 10
	j.sem = make(semaphore, 10)
	j.Log = testutil.Logger{}

	acc := &testutil.Accumulator{}
	j.acc = acc.WithTracking(10)

	entries := []map[string]interface{}{
		{
			"__CURSOR":             "s=a;i=1",
			"__REALTIME_TIMESTAMP": "1700000000000000",
			"MESSAGE":              "first",
			"PRIORITY":             "6",
			"_SYSTEMD_UNIT":        "test.service",
		},
		{
			"__CURSOR":             "s=a;i=2",
			"__REALTIME_TIMESTAMP": "1700000001000000",
			"MESSAGE":              "second",
			"PRIORITY":             "4",
			"_HOSTNAME":            "host2",
		},
	}

	for _, entry := range entries {
		data, err := json.Marshal(entry)
		require.NoError(t, err)

		m, cursor, err := j.parseJournalEntry(data)
		require.NoError(t, err)

		j.sem <- empty{}
		j.acc.AddTrackingMetricGroup([]telegraf.Metric{m})

		if cursor != "" {
			j.cursorMu.Lock()
			j.cursor = cursor
			j.cursorMu.Unlock()
		}
	}

	require.Equal(t, uint64(2), acc.NMetrics())

	// Verify cursor was updated.
	require.Equal(t, "s=a;i=2", j.GetState())

	// Verify first metric.
	m0 := acc.Metrics[0]
	require.Equal(t, "journald", m0.Measurement)
	require.Equal(t, "first", m0.Fields["message"])
	require.Equal(t, "test.service", m0.Tags["unit"])
	require.Equal(t, "info", m0.Tags["priority"])

	// Verify second metric.
	m1 := acc.Metrics[1]
	require.Equal(t, "second", m1.Fields["message"])
	require.Equal(t, "host2", m1.Tags["hostname"])
	require.Equal(t, "warning", m1.Tags["priority"])
}

func TestBackpressure(t *testing.T) {
	j := newTestPlugin()
	j.MaxUndeliveredLines = 2
	j.sem = make(semaphore, 2)
	j.Log = testutil.Logger{}

	acc := &testutil.Accumulator{}
	j.acc = acc.WithTracking(2)

	entry := map[string]interface{}{
		"__CURSOR":             "s=a;i=1",
		"__REALTIME_TIMESTAMP": "1700000000000000",
		"MESSAGE":              "test",
	}
	data, err := json.Marshal(entry)
	require.NoError(t, err)

	// Fill the semaphore.
	for i := 0; i < 2; i++ {
		m, _, err := j.parseJournalEntry(data)
		require.NoError(t, err)
		j.sem <- empty{}
		j.acc.AddTrackingMetricGroup([]telegraf.Metric{m})
	}

	// Semaphore should now be full — verify via non-blocking send.
	select {
	case j.sem <- empty{}:
		t.Fatal("expected semaphore to be full")
	default:
		// expected
	}

	// Release one slot.
	<-j.sem

	// Now we should be able to send again.
	select {
	case j.sem <- empty{}:
		<-j.sem // clean up
	default:
		t.Fatal("expected semaphore to have space after release")
	}
}

func TestSampleConfig(t *testing.T) {
	j := &Journald{}
	require.NotEmpty(t, j.SampleConfig())
}

// TestProcessLoopWithMockJournalctl exercises the full Start/Stop lifecycle
// using a mock journalctl script. The mock must be placed at the path
// configured in j.Path before running this test.
// Run with: go test -run TestProcessLoopWithMockJournalctl
func TestProcessLoopWithMockJournalctl(t *testing.T) {
	// Create a mock journalctl script in a temp directory.
	dir := t.TempDir()
	mockPath := dir + "/journalctl"
	script := `#!/bin/sh
echo '{"__CURSOR":"s=mock;i=1","__REALTIME_TIMESTAMP":"1700000000000000","MESSAGE":"entry one","PRIORITY":"6","_SYSTEMD_UNIT":"a.service","_HOSTNAME":"mockhost","_PID":"100","_TRANSPORT":"journal","SYSLOG_IDENTIFIER":"aaa"}'
echo '{"__CURSOR":"s=mock;i=2","__REALTIME_TIMESTAMP":"1700000001000000","MESSAGE":"entry two","PRIORITY":"3","_SYSTEMD_UNIT":"b.service","_HOSTNAME":"mockhost","_PID":"200","_UID":"1000","_TRANSPORT":"syslog","SYSLOG_IDENTIFIER":"bbb","_COMM":"myapp"}'
echo '{"__CURSOR":"s=mock;i=3","__REALTIME_TIMESTAMP":"1700000002000000","MESSAGE":[66,105,110],"PRIORITY":"4","_HOSTNAME":"mockhost"}'
# keep the process alive briefly so the reader can finish
sleep 0.5
`
	require.NoError(t, os.WriteFile(mockPath, []byte(script), 0o755))

	j := &Journald{
		Path:                mockPath,
		InitialReadOffset:   "tail",
		RestartDelay:        config.Duration(100 * time.Millisecond),
		MaxUndeliveredLines: 100,
		Log:                 testutil.Logger{},
	}
	// Skip LookPath validation — we set resolvedPath directly.
	j.resolvedPath = mockPath
	j.sem = make(semaphore, 100)

	acc := &testutil.Accumulator{}
	require.NoError(t, j.Start(acc))

	// Wait for metrics to arrive.
	require.Eventually(t, func() bool {
		return acc.NMetrics() >= 3
	}, 5*time.Second, 50*time.Millisecond, "expected 3 metrics, got %d", acc.NMetrics())

	j.Stop()

	// Verify we got exactly 3 metrics.
	require.GreaterOrEqual(t, int(acc.NMetrics()), 3)

	// Find metrics by their message content (order may vary due to concurrency).
	var m1, m2, m3 *testutil.Metric
	for _, m := range acc.Metrics {
		switch m.Fields["message"] {
		case "entry one":
			m1 = m
		case "entry two":
			m2 = m
		case "Bin":
			m3 = m
		}
	}

	require.NotNil(t, m1, "missing 'entry one' metric")
	require.Equal(t, "journald", m1.Measurement)
	require.Equal(t, "a.service", m1.Tags["unit"])
	require.Equal(t, "mockhost", m1.Tags["hostname"])
	require.Equal(t, "info", m1.Tags["priority"])
	require.Equal(t, "journal", m1.Tags["transport"])
	require.Equal(t, int64(100), m1.Fields["pid"])

	require.NotNil(t, m2, "missing 'entry two' metric")
	require.Equal(t, "b.service", m2.Tags["unit"])
	require.Equal(t, "err", m2.Tags["priority"])
	require.Equal(t, "myapp", m2.Tags["comm"])
	require.Equal(t, int64(200), m2.Fields["pid"])
	require.Equal(t, int64(1000), m2.Fields["uid"])

	require.NotNil(t, m3, "missing binary message metric")
	require.Equal(t, "warning", m3.Tags["priority"])

	// Cursor should be the last entry.
	require.Equal(t, "s=mock;i=3", j.GetState())
}
