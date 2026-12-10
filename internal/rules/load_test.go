package rules

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadCanonicalFiles(t *testing.T) {
	e, err := LoadFiles([]string{
		filepath.Join("..", "..", "testdata", "rules", "ws-third-504.yaml"),
		filepath.Join("..", "..", "testdata", "rules", "grpc-third-504.yaml"),
		filepath.Join("..", "..", "testdata", "rules", "mqtt-third-504.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"ws-third-504", "grpc-third-504", "mqtt-third-504"}
	got := e.Names()
	if len(got) != len(want) {
		t.Fatalf("names = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("names = %v", got)
		}
	}
}

func TestLoadRejects(t *testing.T) {
	longReason := strings.Repeat("x", 124)
	okReason := strings.Repeat("y", 123)
	cases := []struct {
		name   string
		yaml   string
		want   string
		wantOK bool
		delay  time.Duration
	}{
		{name: "version string", yaml: "version: \"1\"\nrules: []\n", want: "version must be 1"},
		{name: "version 2", yaml: "version: 2\nrules: []\n", want: "version must be 1"},
		{name: "empty", yaml: "\n", want: "empty file"},
		{name: "two documents", yaml: "version: 1\nrules: []\n---\nversion: 1\nrules: []\n", want: "multiple documents"},
		{name: "duplicate name", yaml: twoRules("same", "same"), want: "duplicate rule name"},
		{name: "bad name", yaml: oneRule("Bad", "drop: true"), want: "rule name"},
		{name: "index 0", yaml: indexed(0), want: "index must be >= 1"},
		{name: "http status", yaml: httpStatus(), want: "после начала gRPC-стрима HTTP-статус уже 200; для индекса 3 используйте grpc_status, канон UNAVAILABLE и message \"504\""},
		{name: "delay 6m", yaml: delayed("6m"), want: "outside 0s..5m"},
		{name: "delay 5m", yaml: delayed("5m"), wantOK: true, delay: 5 * time.Minute},
		{name: "close 1005", yaml: closed(1005, "no"), want: "cannot be sent"},
		{name: "close 1006", yaml: closed(1006, "no"), want: "cannot be sent"},
		{name: "close 1015", yaml: closed(1015, "no"), want: "cannot be sent"},
		{name: "reason 124", yaml: closed(1000, longReason), want: "123 bytes"},
		{name: "reason 123", yaml: closed(1000, okReason), wantOK: true},
		{name: "odd hex", yaml: hexRule("abc"), want: "even length"},
		{name: "hex prefix", yaml: hexRule("0x00"), want: "0x"},
		{name: "drop and rewrite", yaml: oneRule("both", "drop: true\n    rewrite:\n      body: no"), want: "drop cannot be combined with rewrite"},
		{name: "close and rewrite", yaml: oneRule("both", "close:\n      code: 1000\n    rewrite:\n      body: no"), want: "cannot be combined"},
		{name: "qos 2", yaml: mqttQoS(2), want: "qos"},
		{name: "inject qos", yaml: mqttInjectQoS(), want: "inject.qos must be 0"},
		{name: "grpc status on websocket", yaml: oneRule("bad", "grpc_status:\n      code: UNAVAILABLE\n      message: \"504\""), want: "grpc_status is only valid for grpc"},
		{name: "path on grpc", yaml: grpcPath(), want: "path and opcode"},
		{name: "unknown key", yaml: oneRule("extra", "extra: true"), want: "extra"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, err := Parse("rules.yaml", []byte(tc.yaml))
			if tc.wantOK {
				if err != nil {
					t.Fatal(err)
				}
				if tc.delay != 0 && e.Decide(wsUp("/x", []byte("a"))).Delay != tc.delay {
					t.Fatalf("delay = %s", e.Decide(wsUp("/x", []byte("b"))).Delay)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestInvalidFixtures(t *testing.T) {
	dir := filepath.Join("..", "..", "testdata", "rules", "invalid")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("no invalid fixtures")
	}
	for _, entry := range entries {
		t.Run(entry.Name(), func(t *testing.T) {
			_, err := LoadFiles([]string{filepath.Join(dir, entry.Name())})
			if err == nil {
				t.Fatal("accepted invalid file")
			}
		})
	}
}

func TestDuplicateNameAcrossFiles(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.yaml")
	b := filepath.Join(dir, "b.yaml")
	body := []byte("version: 1\nrules:\n  - name: same\n    match:\n      protocol: websocket\n      direction: client_to_upstream\n")
	if err := os.WriteFile(a, body, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, body, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := LoadFiles([]string{a, b})
	if err == nil || !strings.Contains(err.Error(), "duplicate rule name") {
		t.Fatal(err)
	}
}

func oneRule(name, action string) string {
	return "version: 1\nrules:\n  - name: " + name + "\n    match:\n      protocol: websocket\n      direction: client_to_upstream\n    " + action + "\n"
}

func twoRules(a, b string) string {
	return "version: 1\nrules:\n  - name: " + a + "\n    match:\n      protocol: websocket\n      direction: client_to_upstream\n  - name: " + b + "\n    match:\n      protocol: websocket\n      direction: client_to_upstream\n"
}

func indexed(n int) string {
	return "version: 1\nrules:\n  - name: idx\n    match:\n      protocol: websocket\n      direction: upstream_to_client\n      index: " + itoa(n) + "\n    drop: true\n"
}

func delayed(d string) string {
	return "version: 1\nrules:\n  - name: hold\n    match:\n      protocol: websocket\n      direction: upstream_to_client\n    delay: " + d + "\n"
}

func closed(code int, reason string) string {
	return "version: 1\nrules:\n  - name: bye\n    match:\n      protocol: websocket\n      direction: upstream_to_client\n    close:\n      code: " + itoa(code) + "\n      reason: \"" + reason + "\"\n"
}

func hexRule(h string) string {
	return "version: 1\nrules:\n  - name: hex\n    match:\n      protocol: websocket\n      direction: client_to_upstream\n      hex_prefix: \"" + h + "\"\n    drop: true\n"
}

func httpStatus() string {
	return "version: 1\nrules:\n  - name: bad-status\n    match:\n      protocol: grpc\n      direction: upstream_to_client\n      index: 3\n    http_status: 504\n"
}

func mqttQoS(q int) string {
	return "version: 1\nrules:\n  - name: qos\n    match:\n      protocol: mqtt\n      topic: a/b\n      direction: client_to_upstream\n      qos: " + itoa(q) + "\n    drop: true\n"
}

func mqttInjectQoS() string {
	return "version: 1\nrules:\n  - name: inj\n    match:\n      protocol: mqtt\n      topic: a/b\n      direction: client_to_upstream\n    drop: true\n    inject:\n      direction: upstream_to_client\n      topic: devices/err\n      qos: 1\n      body: err\n"
}

func grpcPath() string {
	return "version: 1\nrules:\n  - name: path\n    match:\n      protocol: grpc\n      path: /demo.v1.Events/Watch\n      direction: upstream_to_client\n    grpc_status:\n      code: UNAVAILABLE\n      message: \"504\"\n"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
