package mqtt

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"

	"github.com/SussyaPusya/wirecut/internal/clock"
)

func startMochiWS(t *testing.T) (tcpAddr, wsAddr string) {
	t.Helper()
	var last string
	for attempt := 0; attempt < 5; attempt++ {
		wsAddr = freePort(t)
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
		ws := listeners.NewWebsocket(listeners.Config{ID: "ws", Address: wsAddr})
		if err := srv.AddListener(ws); err != nil {
			t.Fatal(err)
		}
		go func() { _ = srv.Serve() }()
		if waitPort(wsAddr, time.Second) && waitPort(tcp.Address(), time.Second) {
			t.Cleanup(func() { _ = srv.Close() })
			return tcp.Address(), wsAddr
		}
		_ = srv.Close()
		last = wsAddr
	}
	t.Fatalf("mochi websocket did not listen, last %s", last)
	return "", ""
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitPort(addr string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func pahoWSClient(t *testing.T, addr, id string) pahomqtt.Client {
	t.Helper()
	opts := pahomqtt.NewClientOptions().AddBroker("ws://" + addr + "/mqtt")
	opts.SetClientID(id)
	opts.SetProtocolVersion(4)
	opts.SetCleanSession(true)
	opts.SetAutoReconnect(false)
	opts.SetConnectRetry(false)
	opts.SetOrderMatters(true)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetConnectTimeout(3 * time.Second)
	c := pahomqtt.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("ws connect %s: %v", id, tok.Error())
	}
	t.Cleanup(func() { c.Disconnect(200) })
	return c
}

func TestPahoOverWebSocket(t *testing.T) {
	for _, qos := range []byte{0, 1} {
		t.Run("qos"+string(rune('0'+qos)), func(t *testing.T) {
			// A fresh broker and engine: index counters are per stream id, and each proxy starts at 1.
			brokerTCP, brokerWS := startMochiWS(t)
			eng := parseRule(t, `
version: 1
rules:
  - name: mqttws-third-drop
    match:
      protocol: mqtt-ws
      topic: devices/+/state
      direction: client_to_upstream
      index: 3
    drop: true
    inject:
      direction: upstream_to_client
      topic: devices/err
      qos: 0
      body: '{"error":"504"}'
`)
			run := startSplice(t, brokerWS, eng, clock.Real{}, func(s *Server) {
				s.WebSocket = true
			})
			fromBroker := make(chan string, 8)
			sub := pahoClient(t, brokerTCP, "sub-"+string(rune('0'+qos)), 30*time.Second)
			waitToken(t, sub.Subscribe("devices/+/state", 1, func(_ pahomqtt.Client, m pahomqtt.Message) {
				fromBroker <- string(m.Payload())
			}), 3*time.Second)

			down := make(chan string, 1)
			injected := make(chan string, 1)
			dev := pahoWSClient(t, run.addr, "dev-"+string(rune('0'+qos)))
			waitToken(t, dev.Subscribe("devices/lab/down", 1, func(_ pahomqtt.Client, m pahomqtt.Message) {
				down <- string(m.Payload())
			}), 3*time.Second)
			waitToken(t, dev.Subscribe("devices/err", 0, func(_ pahomqtt.Client, m pahomqtt.Message) {
				injected <- string(m.Payload())
			}), 3*time.Second)

			tcpPub := pahoClient(t, brokerTCP, "tcp-pub-"+string(rune('0'+qos)), 30*time.Second)
			waitToken(t, tcpPub.Publish("devices/lab/down", 0, false, "from-broker"), 3*time.Second)
			select {
			case body := <-down:
				if body != "from-broker" {
					t.Fatalf("downlink %q", body)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("downlink did not arrive")
			}

			for _, body := range []string{"m1", "m2"} {
				waitToken(t, dev.Publish("devices/lab/state", qos, false, body), 3*time.Second)
			}
			waitToken(t, dev.Publish("devices/lab/state", qos, false, "m3"), 3*time.Second)
			select {
			case body := <-injected:
				if body != `{"error":"504"}` {
					t.Fatalf("inject %q", body)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("inject did not arrive")
			}

			var got []string
			timeout := time.After(time.Second)
			for len(got) < 2 {
				select {
				case body := <-fromBroker:
					got = append(got, body)
				case <-timeout:
					t.Fatalf("broker saw %v stderr %s", got, run.stderr.String())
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
			if !strings.Contains(run.stderr.String(), "protocol=mqtt-ws") || !strings.Contains(run.stderr.String(), "topic=devices/lab/state") {
				t.Fatalf("stderr %s", run.stderr.String())
			}
			res := run.stop(t)
			if len(res.Counts) != 1 || res.Counts[0].Name != "mqttws-third-drop" || res.Counts[0].Fires != 1 {
				t.Fatalf("counts %+v", res.Counts)
			}
			if res.BufferBytes != 0 || res.Oversize != 0 || res.SkippedQoS2 != 0 {
				t.Fatalf("result %+v", res)
			}
		})
	}
}

func TestWebSocketTextFrameCloses(t *testing.T) {
	_, brokerWS := startMochiWS(t)
	run := startSplice(t, brokerWS, nil, clock.Real{}, func(s *Server) {
		s.WebSocket = true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+run.addr+"/mqtt", &websocket.DialOptions{
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	_, _, err = c.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusUnsupportedData {
		t.Fatalf("status %v err %v stderr %s", websocket.CloseStatus(err), err, run.stderr.String())
	}
	if !strings.Contains(run.stderr.String(), "text_frame") {
		t.Fatalf("stderr %s", run.stderr.String())
	}

	c2, _, err := websocket.Dial(ctx, "ws://"+run.addr+"/mqtt", &websocket.DialOptions{
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		t.Fatalf("proxy died after text frame: %v", err)
	}
	c2.CloseNow()
}

func TestWebSocketOversizeCloses(t *testing.T) {
	_, brokerWS := startMochiWS(t)
	run := startSplice(t, brokerWS, nil, clock.Real{}, func(s *Server) {
		s.WebSocket = true
		s.MaxMessageBytes = 64
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+run.addr+"/mqtt", &websocket.DialOptions{
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	err = c.Write(ctx, websocket.MessageBinary, bytes.Repeat([]byte{0x01}, 65))
	if err == nil {
		_, _, err = c.Read(ctx)
	}
	if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("status %v err %v stderr %s", websocket.CloseStatus(err), err, run.stderr.String())
	}
	res := run.stop(t)
	if res.Oversize != 1 {
		t.Fatalf("oversize %d stderr %s", res.Oversize, run.stderr.String())
	}
}

func TestWebSocketMultiPacketCloses(t *testing.T) {
	_, brokerWS := startMochiWS(t)
	run := startSplice(t, brokerWS, nil, clock.Real{}, func(s *Server) {
		s.WebSocket = true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+run.addr+"/mqtt", &websocket.DialOptions{
		Subprotocols: []string{"mqtt"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	ping := []byte{0xc0, 0x00}
	if err := c.Write(ctx, websocket.MessageBinary, append(append([]byte{}, ping...), ping...)); err != nil {
		t.Fatal(err)
	}
	_, _, err = c.Read(ctx)
	if websocket.CloseStatus(err) != websocket.StatusProtocolError {
		t.Fatalf("status %v err %v stderr %s", websocket.CloseStatus(err), err, run.stderr.String())
	}
	if !strings.Contains(run.stderr.String(), "more than one mqtt packet") {
		t.Fatalf("stderr %s", run.stderr.String())
	}
}
