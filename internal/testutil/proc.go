package testutil

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Proc is a child process whose stdout lines can be awaited.
type Proc struct {
	Cmd   *exec.Cmd
	lines chan string
}

// StartProcess runs bin with extra environment variables. The process is
// killed when the test ends if it is still running.
func StartProcess(t testing.TB, bin string, env map[string]string, args ...string) *Proc {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = os.Environ()
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &Proc{Cmd: cmd, lines: make(chan string, 1024)}
	go func() {
		sc := bufio.NewScanner(out)
		echo := os.Getenv("REWIND_TEST_ECHO") != ""
		for sc.Scan() {
			if echo {
				os.Stderr.WriteString("[" + filepath.Base(bin) + "] " + sc.Text() + "\n")
			}
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return p
}

// WaitLine waits for a stdout line starting with prefix and returns it.
func (p *Proc) WaitLine(t testing.TB, prefix string, timeout time.Duration) string {
	t.Helper()
	return p.wait(t, prefix, timeout, func(l string) bool { return strings.HasPrefix(l, prefix) })
}

// WaitContains waits for a stdout line containing every one of parts.
func (p *Proc) WaitContains(t testing.TB, timeout time.Duration, parts ...string) string {
	t.Helper()
	return p.wait(t, strings.Join(parts, " & "), timeout, func(l string) bool {
		for _, s := range parts {
			if !strings.Contains(l, s) {
				return false
			}
		}
		return true
	})
}

func (p *Proc) wait(t testing.TB, what string, timeout time.Duration, match func(string) bool) string {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				t.Fatalf("process exited before printing %q", what)
			}
			if match(l) {
				return l
			}
		case <-deadline:
			t.Fatalf("process did not print %q within %s", what, timeout)
		}
	}
}
