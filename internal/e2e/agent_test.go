package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"rewind/internal/testutil"
)

// Done-when check for step 5: the scripted scenario (examples/worker/src/scenario.ts)
// runs the sample AI agent with the deterministic mock LLM, gets a wrong
// answer from the buggy currency tool, forks the run from that tool step with
// a corrected output through the debugger's HTTP API, and reports from the
// recorded history how many LLM calls the replay reused.
func TestDebuggerScenarioBreaksAgentAndFixesItByForking(t *testing.T) {
	requireNodeModules(t)
	d := testutil.NewDB(t)
	srv := StartServer(t, d.URL)
	w := testutil.StartProcess(t, "node", map[string]string{
		"REWIND_ADDRESS": srv.Addr(), "LLM_PROVIDER": "mock", "MOCK_LLM_DELAY_MS": "0", "FX_BUG": "1",
	}, repoPath(t, "examples/worker/src/main.ts"))
	w.WaitContains(t, 30*time.Second, "polling queue")

	cmd := exec.Command("node", repoPath(t, "examples/worker/src/scenario.ts"))
	cmd.Env = append(os.Environ(), fmt.Sprintf("REWIND_HTTP=http://127.0.0.1:%d", srv.httpPort))
	done := make(chan struct{})
	var out []byte
	var err error
	go func() { out, err = cmd.CombinedOutput(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		_ = cmd.Process.Kill()
		t.Fatal("scenario timed out")
	}
	t.Logf("scenario output:\n%s", out)
	if err != nil {
		t.Fatalf("scenario failed: %v", err)
	}

	var report struct {
		SourceLLM int    `json:"source_llm_calls"`
		ForkLLM   int    `json:"fork_llm_calls"`
		Reused    int    `json:"llm_calls_reused"`
		Live      int    `json:"llm_calls_live"`
		Edited    int    `json:"edited_steps"`
		Before    string `json:"answer_before"`
		After     string `json:"answer_after"`
	}
	for _, l := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(l, "REPORT ") {
			if err := json.Unmarshal([]byte(strings.TrimPrefix(l, "REPORT ")), &report); err != nil {
				t.Fatal(err)
			}
		}
	}
	if report.SourceLLM != 3 || report.ForkLLM != 3 || report.Reused != 2 || report.Live != 1 || report.Edited != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if !strings.Contains(report.Before, "108.70 EUR") || !strings.Contains(report.After, "92.00 EUR") {
		t.Fatalf("answers: before %q after %q", report.Before, report.After)
	}
}
