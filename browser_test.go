package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeJourney(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journey.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadBrowserJourneyValidatesAndDefaultsSelector(t *testing.T) {
	path := writeJourney(t, `{"name":"checkout","start_url":"http://localhost:8080/","steps":[{"action":"assert_text","text":"Welcome"},{"action":"wait","duration":"0s"}]}`)
	journey, err := loadBrowserJourney(path)
	if err != nil {
		t.Fatalf("loadBrowserJourney() error = %v", err)
	}
	if journey.Name != "checkout" || len(journey.Steps) != 2 || journey.Steps[0].Selector != "body" {
		t.Fatalf("unexpected parsed journey: %+v", journey)
	}
}

func TestLoadBrowserJourneyRejectsInvalidDocuments(t *testing.T) {
	tests := []struct{ name, body, want string }{
		{"missing name", `{"start_url":"http://localhost/","steps":[{"action":"wait","duration":"1s"}]}`, "name is required"},
		{"invalid start scheme", `{"name":"x","start_url":"file:///tmp/a","steps":[{"action":"wait","duration":"1s"}]}`, "invalid start_url"},
		{"no steps", `{"name":"x","start_url":"http://localhost/","steps":[]}`, "at least one step"},
		{"missing selector", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"click"}]}`, "selector is required"},
		{"missing assertion text", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"assert_text"}]}`, "text is required"},
		{"cross origin", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"navigate","url":"http://example.com/"}]}`, "must stay on the start_url origin"},
		{"unsupported action", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"type"}]}`, "unsupported action"},
		{"too long wait", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"wait","duration":"31s"}]}`, "between 0s and 30s"},
		{"unknown field", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"wait","duration":"1s","oops":true}]}`, "unknown field"},
		{"trailing document", `{"name":"x","start_url":"http://localhost/","steps":[{"action":"wait","duration":"1s"}]} {}`, "unexpected data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := loadBrowserJourney(writeJourney(t, tt.body))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("loadBrowserJourney() error = %v, want containing %q", err, tt.want)
			}
		})
	}
}
