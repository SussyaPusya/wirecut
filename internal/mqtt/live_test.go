package mqtt

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

func startMochi(t *testing.T) string {
	t.Helper()
	srv := mochi.New(&mochi.Options{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := srv.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: "127.0.0.1:0"})
	if err := srv.AddListener(tcp); err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() { _ = srv.Close() })
	return tcp.Address()
}

func pahoClient(t *testing.T, addr, id string, keep time.Duration) pahomqtt.Client {
	t.Helper()
	opts := pahomqtt.NewClientOptions().AddBroker("tcp://" + addr)
	opts.SetClientID(id)
	opts.SetProtocolVersion(4)
	opts.SetCleanSession(true)
	opts.SetAutoReconnect(false)
	opts.SetConnectRetry(false)
	opts.SetOrderMatters(true)
	opts.SetKeepAlive(keep)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetConnectTimeout(3 * time.Second)
	c := pahomqtt.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("connect %s: %v", id, tok.Error())
	}
	t.Cleanup(func() { c.Disconnect(200) })
	return c
}

func waitToken(t *testing.T, tok pahomqtt.Token, d time.Duration) {
	t.Helper()
	if !tok.WaitTimeout(d) || tok.Error() != nil {
		t.Fatalf("token: %v", tok.Error())
	}
}

func TestCanonicalThirdPublish(t *testing.T) {
	for _, qos := range []byte{0, 1} {
		t.Run("qos"+string(rune('0'+qos)), func(t *testing.T) {
			// A fresh engine: counters are per stream id, and each proxy starts at 1.
			eng, err := rules.LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", "mqtt-third-504.yaml")})
			if err != nil {
				t.Fatal(err)
			}
			broker := startMochi(t)
			run := startSplice(t, broker, eng, clock.Real{}, nil)

			fromBroker := make(chan string, 8)
			sub := pahoClient(t, broker, "sub", 30*time.Second)
			waitToken(t, sub.Subscribe("devices/+/state", 1, func(_ pahomqtt.Client, m pahomqtt.Message) {
				fromBroker <- string(m.Payload())
			}), 3*time.Second)

			injected := make(chan string, 1)
			dev := pahoClient(t, run.addr, "dev", 30*time.Second)
			waitToken(t, dev.Subscribe("devices/err", 0, func(_ pahomqtt.Client, m pahomqtt.Message) {
				injected <- string(m.Payload())
			}), 3*time.Second)

			for _, body := range []string{"m1", "m2"} {
				waitToken(t, dev.Publish("devices/lab/state", qos, false, body), 3*time.Second)
			}
			start := time.Now()
			waitToken(t, dev.Publish("devices/lab/state", qos, false, "m3"), 8*time.Second)
			select {
			case body := <-injected:
				if body != `{"error":"504"}` {
					t.Fatalf("inject %q", body)
				}
				if time.Since(start) < 2*time.Second {
					t.Fatalf("elapsed %s", time.Since(start))
				}
			case <-time.After(8 * time.Second):
				t.Fatal("inject did not arrive")
			}

			var got []string
			timeout := time.After(time.Second)
			for len(got) < 2 {
				select {
				case body := <-fromBroker:
					got = append(got, body)
				case <-timeout:
					t.Fatalf("broker saw %v", got)
				}
			}
			select {
			case extra := <-fromBroker:
				t.Fatalf("broker saw dropped publish %q (have %v)", extra, got)
			case <-time.After(200 * time.Millisecond):
			}
			if got[0] != "m1" || got[1] != "m2" {
				t.Fatalf("broker payloads %v", got)
			}
			if !dev.IsConnected() {
				t.Fatal("client disconnected")
			}
			res := run.stop(t)
			if len(res.Counts) != 1 || res.Counts[0].Name != "mqtt-third-504" || res.Counts[0].Fires != 1 {
				t.Fatalf("counts %+v", res.Counts)
			}
		})
	}
}

func TestDelayedPublishDoesNotBlockKeepalive(t *testing.T) {
	broker := startMochi(t)
	eng := parseRule(t, `
version: 1
rules:
  - name: hold
    match:
      protocol: mqtt
      topic: hold
      direction: client_to_upstream
    delay: 8s
`)
	run := startSplice(t, broker, eng, clock.Real{}, nil)
	got := make(chan struct{}, 1)
	sub := pahoClient(t, broker, "sub", 30*time.Second)
	waitToken(t, sub.Subscribe("hold", 0, func(_ pahomqtt.Client, _ pahomqtt.Message) {
		got <- struct{}{}
	}), 3*time.Second)

	// Keepalive 4s: the broker drops the session at 6s without a PINGREQ.
	// The publish is held for 8s, so a stuck PING fails the test.
	dev := pahoClient(t, run.addr, "dev", 4*time.Second)
	start := time.Now()
	waitToken(t, dev.Publish("hold", 0, false, "x"), 3*time.Second)
	select {
	case <-got:
		if time.Since(start) < 8*time.Second {
			t.Fatalf("elapsed %s", time.Since(start))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("broker never received the publish")
	}
	if !dev.IsConnected() {
		t.Fatal("client disconnected while the publish was delayed")
	}
	_ = run
}
