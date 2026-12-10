package mqtt

import (
	"context"
	"log"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

func dialV5(t *testing.T, addr, id string, will *paho.WillMessage, onPub func(paho.PublishReceived) (bool, error), onDisc func(*paho.Disconnect)) *autopaho.ConnectionManager {
	t.Helper()
	u, err := url.Parse("mqtt://" + addr)
	if err != nil {
		t.Fatal(err)
	}
	if onPub == nil {
		onPub = func(paho.PublishReceived) (bool, error) { return true, nil }
	}
	var connectErr atomic.Value
	cfg := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{u},
		KeepAlive:                     30,
		CleanStartOnInitialConnection: true,
		ConnectTimeout:                3 * time.Second,
		ReconnectBackoff: func(n int) time.Duration {
			if n == 0 {
				return 0
			}
			return time.Hour
		},
		OnConnectionDown: func() bool { return false },
		OnConnectError: func(err error) {
			connectErr.Store(err)
		},
		WillMessage: will,
		ClientConfig: paho.ClientConfig{
			ClientID:           id,
			OnPublishReceived:  []func(paho.PublishReceived) (bool, error){onPub},
			OnServerDisconnect: onDisc,
			OnClientError:      func(error) {},
		},
		Errors: log.New(testWriter{t}, "", 0),
	}
	ctx, cancel := context.WithCancel(context.Background())
	cm, err := autopaho.NewConnection(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	await, stop := context.WithTimeout(context.Background(), 5*time.Second)
	err = cm.AwaitConnection(await)
	stop()
	if err != nil {
		cancel()
		t.Fatalf("connect %s: %v (dial: %v)", id, err, connectErr.Load())
	}
	t.Cleanup(func() {
		dctx, done := context.WithTimeout(context.Background(), time.Second)
		_ = cm.Disconnect(dctx)
		done()
		cancel()
	})
	return cm
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

func TestMQTT5CanonicalThirdPublish(t *testing.T) {
	for _, qos := range []byte{0, 1} {
		t.Run("qos"+string(rune('0'+qos)), func(t *testing.T) {
			eng, err := rules.LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", "mqtt-third-504.yaml")})
			if err != nil {
				t.Fatal(err)
			}
			broker := startMochi(t)
			run := startSplice(t, broker, eng, clock.Real{}, nil)
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("stderr:\n%s", run.stderr.String())
				}
			})

			fromBroker := make(chan string, 8)
			subID := strings.ReplaceAll(t.Name(), "/", "-")
			sub := pahoClient(t, broker, "sub-"+subID, 30*time.Second)
			waitToken(t, sub.Subscribe("devices/+/state", 1, func(_ pahomqtt.Client, m pahomqtt.Message) {
				fromBroker <- string(m.Payload())
			}), 3*time.Second)

			injected := make(chan string, 1)
			dev := dialV5(t, run.addr, "dev-"+subID, nil, func(pr paho.PublishReceived) (bool, error) {
				if pr.Packet != nil && pr.Packet.Topic == "devices/err" {
					injected <- string(pr.Packet.Payload)
				}
				return true, nil
			}, nil)

			ctx := context.Background()
			for _, body := range []string{"m1", "m2"} {
				pubCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				_, err := dev.Publish(pubCtx, &paho.Publish{Topic: "devices/lab/state", QoS: qos, Payload: []byte(body)})
				cancel()
				if err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			pubCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			_, err = dev.Publish(pubCtx, &paho.Publish{Topic: "devices/lab/state", QoS: qos, Payload: []byte("m3")})
			cancel()
			if err != nil {
				t.Fatal(err)
			}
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
			res := run.stop(t)
			if len(res.Counts) != 1 || res.Counts[0].Name != "mqtt-third-504" || res.Counts[0].Fires != 1 {
				t.Fatalf("counts %+v", res.Counts)
			}
		})
	}
}

func TestMQTT5CloseDoesNotFireWill(t *testing.T) {
	broker := startMochi(t)
	wills := make(chan string, 4)
	sub := pahoClient(t, broker, "will-sub", 30*time.Second)
	waitToken(t, sub.Subscribe("will/#", 0, func(_ pahomqtt.Client, m pahomqtt.Message) {
		wills <- m.Topic() + "=" + string(m.Payload())
	}), 3*time.Second)

	// A TCP close without DISCONNECT must publish the will. This is the control
	// that makes the proxy assertion below mean the Will was suppressed.
	direct := dialV5(t, broker, "will-drop", &paho.WillMessage{
		Topic: "will/drop", QoS: 0, Payload: []byte("gone"),
	}, nil, nil)
	direct.TerminateConnectionForTest()
	select {
	case body := <-wills:
		if body != "will/drop=gone" {
			t.Fatalf("control will %q", body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broker did not publish the will after a TCP close")
	}

	eng := parseRule(t, `
version: 1
rules:
  - name: bye
    match:
      protocol: mqtt
      topic: devices/die
      direction: client_to_upstream
    close:
      reason_code: 0
`)
	run := startSplice(t, broker, eng, clock.Real{}, nil)
	reason := make(chan byte, 1)
	dev := dialV5(t, run.addr, "will-stay", &paho.WillMessage{
		Topic: "will/stay", QoS: 0, Payload: []byte("stay"),
	}, nil, func(d *paho.Disconnect) {
		if d != nil {
			reason <- d.ReasonCode
		}
	})
	pubCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	_, _ = dev.Publish(pubCtx, &paho.Publish{Topic: "devices/die", Payload: []byte("x")})
	cancel()
	select {
	case code := <-reason:
		if code != 0x00 {
			t.Fatalf("disconnect reason %#x", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client did not receive DISCONNECT")
	}
	select {
	case body := <-wills:
		t.Fatalf("will fired: %s", body)
	case <-time.After(time.Second):
	}
	_ = run
}
