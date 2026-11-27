package testutil

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Proc is a child process whose stdout lines are recorded and can be awaited.
type Proc struct {
	Cmd *exec.Cmd

	mu      sync.Mutex
	all     []string
	cursor  int           // WaitLine/WaitContains consume lines from here
	changed chan struct{} // closed and replaced whenever a line arrives or stdout closes
	closed  bool
}

// StartProcess runs bin with extra environment variables. The process is
// killed when the test ends if it is still running. Set REWIND_TEST_ECHO=1 to
// copy the child's stdout to the test's stderr.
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
	p := &Proc{Cmd: cmd, changed: make(chan struct{})}
	label := filepath.Base(bin)
	if len(args) > 0 {
		label += " " + filepath.Base(args[0])
	}
	go func() {
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		echo := os.Getenv("REWIND_TEST_ECHO") != ""
		for sc.Scan() {
			if echo {
				os.Stderr.WriteString("[" + label + "] " + sc.Text() + "\n")
			}
			p.mu.Lock()
			p.all = append(p.all, sc.Text())
			close(p.changed)
			p.changed = make(chan struct{})
			p.mu.Unlock()
		}
		p.mu.Lock()
		p.closed = true
		close(p.changed)
		p.changed = make(chan struct{})
		p.mu.Unlock()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return p
}

// Lines returns every stdout line printed so far.
func (p *Proc) Lines() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.all...)
}

// Kill sends SIGKILL (TerminateProcess on Windows) and waits for exit.
func (p *Proc) Kill() {
	_ = p.Cmd.Process.Kill()
	_ = p.Cmd.Wait()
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
		p.mu.Lock()
		for p.cursor < len(p.all) {
			l := p.all[p.cursor]
			p.cursor++
			if match(l) {
				p.mu.Unlock()
				return l
			}
		}
		closed, changed := p.closed, p.changed
		p.mu.Unlock()
		if closed {
			t.Fatalf("process exited before printing %q", what)
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("process did not print %q within %s", what, timeout)
		}
	}
}
