package config_test

import (
	"os"
	"strings"
	"testing"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

const readmeMarker = "<!-- readme-example: servers.json -->"

// TestReadmeExampleIsValid loads the servers.json example from README.md, so
// the README cannot drift from what the proxy accepts.
func TestReadmeExampleIsValid(t *testing.T) {
	t.Parallel()
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, after, ok := strings.Cut(string(readme), readmeMarker)
	if !ok {
		t.Fatalf("README.md has no %q marker", readmeMarker)
	}
	_, block, ok := strings.Cut(after, "```json\n")
	if !ok {
		t.Fatal("no ```json block after the marker")
	}
	body, _, ok := strings.Cut(block, "```")
	if !ok {
		t.Fatal("unterminated ```json block")
	}

	cfg, err := config.Parse([]byte(body))
	if err != nil {
		t.Fatalf("README example does not validate: %v", err)
	}
	if len(cfg.Warnings) > 0 {
		t.Errorf("README example warns: %v", cfg.Warnings)
	}
	fetch, ok := cfg.Lookup("fetch")
	if !ok || fetch.Resident() {
		t.Errorf("fetch should be a lazy server, got %+v", fetch)
	}
	ha, ok := cfg.Lookup("homeassistant")
	if !ok || !ha.Resident() {
		t.Errorf("homeassistant should be Resident, got %+v", ha)
	}
}
