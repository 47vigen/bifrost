package schemas

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestNetworkConfigKeySelectionRoundTrip(t *testing.T) {
	in := NetworkConfig{
		BaseURL:                        "https://api.example.com/v1",
		DefaultRequestTimeoutInSeconds: 30,
		MaxRetries:                     1,
		RetryBackoffInitial:            500 * time.Millisecond,
		RetryBackoffMax:                5 * time.Second,
		KeySelection:                   "p2c",
	}

	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal NetworkConfig: %v", err)
	}
	if !strings.Contains(string(raw), `"key_selection":"p2c"`) {
		t.Fatalf("marshaled JSON missing key_selection: %s", raw)
	}

	var out NetworkConfig
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal NetworkConfig: %v", err)
	}
	if out.KeySelection != "p2c" {
		t.Fatalf("KeySelection = %q, want %q", out.KeySelection, "p2c")
	}

	// Absent key_selection unmarshals to "" and old JSON marshals without key_selection.
	oldJSON := `{"default_request_timeout_in_seconds":30,"max_retries":0,"retry_backoff_initial":500,"retry_backoff_max":5000}`
	var oldOut NetworkConfig
	if err := json.Unmarshal([]byte(oldJSON), &oldOut); err != nil {
		t.Fatalf("unmarshal old JSON: %v", err)
	}
	if oldOut.KeySelection != "" {
		t.Fatalf("absent key_selection unmarshaled as %q, want empty", oldOut.KeySelection)
	}

	remarshaled, err := json.Marshal(oldOut)
	if err != nil {
		t.Fatalf("marshal old NetworkConfig: %v", err)
	}
	if strings.Contains(string(remarshaled), "key_selection") {
		t.Fatalf("empty KeySelection should be omitted from JSON, got: %s", remarshaled)
	}
	if string(remarshaled) != oldJSON {
		t.Fatalf("old JSON changed:\ngot:  %s\nwant: %s", remarshaled, oldJSON)
	}
}
