package ws_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// TestGoldenWSThird504 runs the wirecut process against testdata/rules/ws-third-504.yaml.
// A live coder/websocket client and server check message order and bodies.
// The third upstream message fires the rule: the client receives close 1011 reason 504,
// and -expect is the process exit code after SIGTERM.
func TestGoldenWSThird504(t *testing.T) {
	up := scriptUpstream(t, "one", "two", "three", "four")
	defer up.Close()
	upstream := hostOf(t, up.URL)
	requireLoopback(t, upstream)

	rules := filepath.Join(repoRoot(t), "testdata", "rules", "ws-third-504.yaml")
	body, err := os.ReadFile(rules)
	if err != nil {
		t.Fatal(err)
	}
	for _, needle := range []string{"name: ws-third-504", "index: 3", "code: 1011", `reason: "504"`} {
		if !strings.Contains(string(body), needle) {
			t.Fatalf("testdata rules missing %s:\n%s", needle, body)
		}
	}

	t.Run("expect=1", func(t *testing.T) {
		out := runGolden(t, upstream, rules, "ws-third-504=1")
		if out.code != 0 {
			t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", out.code, out.stdout, out.stderr)
		}
		assertGoldenStdout(t, out.stdout, 1)
	})

	t.Run("expect=2", func(t *testing.T) {
		out := runGolden(t, upstream, rules, "ws-third-504=2")
		if out.code != 1 {
			t.Fatalf("exit = %d\nstdout:\n%s\nstderr:\n%s", out.code, out.stdout, out.stderr)
		}
		if !strings.Contains(out.stderr, "expect: ws-third-504=1 want 2") {
			t.Fatalf("stderr = %s", out.stderr)
		}
		assertGoldenStdout(t, out.stdout, 1)
	})
}

// TestDelayLowerBound is the only test that waits on the real rule clock.
// The assertion is elapsed >= 50ms. There is no upper bound.
func TestDelayLowerBound(t *testing.T) {
	release := make(chan struct{})
	up := holdUpstream(t, release, "held")
	defer up.Close()
	upstream := hostOf(t, up.URL)
	requireLoopback(t, upstream)

	dir := t.TempDir()
	rules := filepath.Join(dir, "delay.yaml")
	const yaml = `version: 1
rules:
  - name: hold-50ms
    match:
      protocol: websocket
      path: /feed
      direction: upstream_to_client
      index: 1
    delay: 50ms
`
	if err := os.WriteFile(rules, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}

	proxy := startProxy(t, "-upstream", upstream, "-rules", rules)
	requireLoopback(t, proxy.addr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c.CloseNow()

	start := time.Now()
	close(release)
	got := readText(t, ctx, c)
	elapsed := time.Since(start)
	if got != "held" {
		t.Fatalf("body = %q", got)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("elapsed = %s, want >= 50ms", elapsed)
	}
	t.Logf("elapsed %s", elapsed)
}

type goldenOut struct {
	code   int
	stdout string
	stderr string
}

func runGolden(t *testing.T, upstream, rules, expect string) goldenOut {
	t.Helper()
	proc := startGolden(t, upstream, rules, expect)
	requireLoopback(t, proc.addr)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/feed", nil)
	defer c.CloseNow()

	if got := readText(t, ctx, c); got != "one" {
		t.Fatalf("first = %q", got)
	}
	if got := readText(t, ctx, c); got != "two" {
		t.Fatalf("second = %q", got)
	}
	_, msg, err := c.Read(ctx)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.StatusInternalError || ce.Reason != "504" {
		t.Fatalf("close err = %v payload = %q", err, msg)
	}
	if string(msg) == "three" || string(msg) == "four" {
		t.Fatalf("client received %q", msg)
	}

	code := proc.stop(t)
	out := goldenOut{code: code, stdout: proc.stdout.String(), stderr: proc.stderr.String()}
	assertIndex3Fired(t, out.stderr)
	return out
}

func assertIndex3Fired(t *testing.T, stderr string) {
	t.Helper()
	lines := []string{
		`stream=1 dir=upstream_to_client index=1 route=/feed bytes=3 rule=- action=forward preview="one"`,
		`stream=1 dir=upstream_to_client index=2 route=/feed bytes=3 rule=- action=forward preview="two"`,
		`stream=1 dir=upstream_to_client index=3 route=/feed bytes=5 rule=ws-third-504 action=close preview="three"`,
	}
	prev := -1
	for _, line := range lines {
		i := strings.Index(stderr, line)
		if i < 0 || i < prev {
			t.Fatalf("print lines missing or out of order:\n%s", stderr)
		}
		prev = i
	}
}

func assertGoldenStdout(t *testing.T, stdout string, fires int) {
	t.Helper()
	re := regexp.MustCompile(`^addr=127\.0\.0\.1:\d+\nrule=ws-third-504 fires=` + strconv.Itoa(fires) + `\n$`)
	if !re.MatchString(stdout) {
		t.Fatalf("stdout = %q", stdout)
	}
}

func requireLoopback(t *testing.T, addr string) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("addr %q: %v", addr, err)
	}
	if host != "127.0.0.1" || port == "" || port == "0" {
		t.Fatalf("addr = %q, want 127.0.0.1:<ephemeral>", addr)
	}
}

type goldenProc struct {
	cmd    *exec.Cmd
	addr   string
	stdout bytes.Buffer
	stderr bytes.Buffer
	wg     sync.WaitGroup
	once   sync.Once
	code   int
}

func startGolden(t *testing.T, upstream, rules, expect string) *goldenProc {
	t.Helper()
	cmd := exec.Command(wirecutBinary(t),
		"proxy",
		"-listen", "127.0.0.1:0",
		"-upstream", upstream,
		"-protocol", "websocket",
		"-rules", rules,
		"-expect", expect,
		"-print", "messages",
		"-grace", "1s",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	p := &goldenProc{cmd: cmd}
	t.Cleanup(func() { p.stop(t) })

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		_, _ = io.Copy(&p.stderr, stderr)
	}()

	type addrRead struct {
		line string
		err  error
	}
	ch := make(chan addrRead, 1)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		rd := bufio.NewReader(stdout)
		line, err := rd.ReadString('\n')
		ch <- addrRead{line: line, err: err}
		if err == nil {
			_, _ = p.stdout.Write([]byte(line))
		}
		_, _ = io.Copy(&p.stdout, rd)
	}()

	select {
	case r := <-ch:
		if r.err != nil || !strings.HasPrefix(r.line, "addr=") {
			p.stop(t)
			t.Fatalf("addr line = %q err=%v stderr=%s", r.line, r.err, p.stderr.String())
		}
		p.addr = strings.TrimPrefix(strings.TrimRight(r.line, "\r\n"), "addr=")
	case <-time.After(5 * time.Second):
		p.stop(t)
		t.Fatalf("timed out waiting for addr, stderr=%s", p.stderr.String())
	}
	return p
}

func (p *goldenProc) stop(t *testing.T) int {
	t.Helper()
	p.once.Do(func() {
		if p.cmd.Process == nil {
			p.code = -1
			return
		}
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan error, 1)
		go func() { done <- p.cmd.Wait() }()
		var waitErr error
		select {
		case waitErr = <-done:
		case <-time.After(10 * time.Second):
			_ = p.cmd.Process.Kill()
			waitErr = <-done
			t.Errorf("wirecut did not exit after SIGTERM")
		}
		p.wg.Wait()
		p.code = exitCode(waitErr)
	})
	return p.code
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	return -1
}

func holdUpstream(t *testing.T, release <-chan struct{}, msg string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.SetReadLimit(1 << 20)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		if err := c.Write(r.Context(), websocket.MessageText, []byte(msg)); err != nil {
			return
		}
		<-r.Context().Done()
	}))
}

var (
	binOnce sync.Once
	binPath string
	binDir  string
	binErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		_ = os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func wirecutBinary(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		dir, err := os.MkdirTemp("", "wirecut-bin-")
		if err != nil {
			binErr = err
			return
		}
		binDir = dir
		bin := filepath.Join(dir, "wirecut")
		args := []string{"build", "-o", bin}
		env := os.Environ()
		// The module asks for Go 1.25. Use the toolchain that is running this
		// test so a PATH go older than the go line does not try to download one.
		env = setEnv(env, "GOTOOLCHAIN", "local")
		if raceEnabled {
			args = append(args, "-race")
			env = setEnv(env, "CGO_ENABLED", "1")
		} else {
			env = setEnv(env, "CGO_ENABLED", "0")
		}
		args = append(args, "./cmd/wirecut")
		goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
		cmd := exec.Command(goBin, args...)
		cmd.Dir = repoRoot(t)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			binErr = errors.New(strings.TrimSpace(string(out)) + ": " + err.Error())
			return
		}
		binPath = bin
	})
	if binErr != nil {
		t.Fatal(binErr)
	}
	return binPath
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, e := range env {
		if !strings.HasPrefix(e, prefix) {
			out = append(out, e)
		}
	}
	return append(out, prefix+val)
}
