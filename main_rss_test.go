package main_test

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// maxIdleRSSKB is the PRD's idle budget: 15 MB with five lazy Servers.
const maxIdleRSSKB = 15 * 1024

// TestIdleRSS builds the real binary, configures five lazy Servers (none
// running), lets it settle and reads its resident set size. Skipped under
// -race, whose instrumentation inflates memory; CI runs it in a non-race job.
func TestIdleRSS(t *testing.T) {
	t.Parallel()
	if raceEnabled {
		t.Skip("RSS is not meaningful under -race")
	}
	var servers []string
	for i := 1; i <= 5; i++ {
		servers = append(servers, fmt.Sprintf(`"s%d":{"command":"run-s%d","args":["--flag"],"env":{"K":"v"}}`, i, i))
	}
	r := start(t, "", writeConfig(t, `{"mcpServers":{`+strings.Join(servers, ",")+`}}`))

	time.Sleep(2 * time.Second) // let startup allocations settle; nothing to poll for
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(r.cmd.Process.Pid)).Output()
	if err != nil {
		t.Fatalf("ps: %v", err)
	}
	kb, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("ps output %q: %v", out, err)
	}
	t.Logf("idle RSS with 5 lazy Servers: %.1f MB", float64(kb)/1024)
	if kb > maxIdleRSSKB {
		t.Errorf("idle RSS = %d KB, want <= %d KB", kb, maxIdleRSSKB)
	}
	r.stop(t)
}
