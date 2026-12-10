package grpcproxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

func TestCanonicalThirdMessageTrailers(t *testing.T) {
	fake := clock.NewFake()
	up := startDemo(t, demo{script: []string{"one", "two", "three", "four"}})
	eng := loadRules(t, "grpc-third-504.yaml")
	proc := startProxy(t, eng, fake, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr)

	start := time.Now()
	got, err := readWatch(ctx, conn)
	elapsed := time.Since(start)
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable || st.Message() != "504" {
		t.Fatalf("status = %v ok=%v messages=%v", err, ok, got)
	}
	if strings.Join(got, ",") != "one,two" {
		t.Fatalf("delivered = %v", got)
	}
	if elapsed >= 1500*time.Millisecond {
		t.Fatalf("elapsed %s; rule delay slept for real", elapsed)
	}
	slept := fake.Slept()
	if len(slept) != 1 || slept[0] != 2*time.Second {
		t.Fatalf("slept = %v", slept)
	}
	if !strings.Contains(proc.stderr.String(), "dir=upstream_to_client index=3 route=/demo.v1.Events/Watch") || !strings.Contains(proc.stderr.String(), "action=grpc_status") {
		t.Fatalf("stderr = %s", proc.stderr.String())
	}
	proc.stop(t)
	if proc.res.BufferBytes != 0 {
		t.Fatalf("buffer = %d", proc.res.BufferBytes)
	}
	if len(proc.res.Counts) != 1 || proc.res.Counts[0].Name != "grpc-third-504" || proc.res.Counts[0].Fires != 1 {
		t.Fatalf("counts = %+v", proc.res.Counts)
	}
}

func TestCanonicalHoldDoesNotForwardThird(t *testing.T) {
	up := startDemo(t, demo{script: []string{"one", "two", "three", "four"}})
	eng := loadRules(t, "grpc-third-504.yaml")
	gate := newGate()
	defer gate.Release()
	proc := startProxy(t, eng, gate, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr)
	stream := openWatch(t, ctx, conn)
	if got := recvString(t, stream); got != "one" {
		t.Fatalf("first = %q", got)
	}
	if got := recvString(t, stream); got != "two" {
		t.Fatalf("second = %q", got)
	}
	select {
	case d := <-gate.entered:
		if d != 2*time.Second {
			t.Fatalf("delay = %s", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	pending := recvAsync(stream)
	expectQuiet(t, pending)
	// A second RPC on the same HTTP/2 connection still completes.
	echo := invokeGet(t, ctx, conn, "side")
	if echo != "echo:side" {
		t.Fatalf("neighbor = %q", echo)
	}
	gate.Release()
	r := <-pending
	st, _ := status.FromError(r.err)
	if r.msg != "" || st.Code() != codes.Unavailable || st.Message() != "504" {
		t.Fatalf("after hold msg=%q err=%v", r.msg, r.err)
	}
}

func TestHTTPStatusStays200(t *testing.T) {
	up := startDemo(t, demo{script: []string{"one", "two", "three", "four"}})
	eng := loadRules(t, "grpc-third-504.yaml")
	proc := startProxy(t, eng, clock.NewFake(), up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tr := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+proc.addr+"/demo.v1.Events/Watch", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("content-type", "application/grpc+proto")
	req.Header.Set("te", "trailers")
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("http status = %d", resp.StatusCode)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if got := resp.Trailer.Get("grpc-status"); got != "14" {
		t.Fatalf("grpc-status = %q trailers=%v", got, resp.Trailer)
	}
	if got := resp.Trailer.Get("grpc-message"); got != "504" {
		t.Fatalf("grpc-message = %q", got)
	}
}

func TestShapesAndBytes(t *testing.T) {
	up := startDemo(t, demo{script: []string{"one", "two", "three", "four"}})
	proc := startProxy(t, nil, clock.Real{}, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr)

	t.Run("unary", func(t *testing.T) {
		if got := invokeGet(t, ctx, conn, "ping"); got != "echo:ping" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("server-stream", func(t *testing.T) {
		got, err := readWatch(ctx, conn)
		if err != io.EOF {
			t.Fatalf("err = %v messages=%v", err, got)
		}
		if strings.Join(got, ",") != "one,two,three,four" {
			t.Fatalf("got %v", got)
		}
	})
	t.Run("client-stream", func(t *testing.T) {
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Collect")
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{"a", "b", "c"} {
			if err := stream.SendMsg(wrapperspb.String(s)); err != nil {
				t.Fatal(err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		var out wrapperspb.StringValue
		if err := stream.RecvMsg(&out); err != nil {
			t.Fatal(err)
		}
		if out.GetValue() != "a,b,c" {
			t.Fatalf("got %q", out.GetValue())
		}
		if err := stream.RecvMsg(&out); err != io.EOF {
			t.Fatalf("end = %v", err)
		}
	})
	t.Run("bidi", func(t *testing.T) {
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Echo")
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{"a", "b"} {
			if err := stream.SendMsg(wrapperspb.String(s)); err != nil {
				t.Fatal(err)
			}
			var out wrapperspb.StringValue
			if err := stream.RecvMsg(&out); err != nil {
				t.Fatal(err)
			}
			if out.GetValue() != s {
				t.Fatalf("got %q want %q", out.GetValue(), s)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		var out wrapperspb.StringValue
		if err := stream.RecvMsg(&out); err != io.EOF {
			t.Fatalf("end = %v", err)
		}
	})
}

func TestRawBytesUnchanged(t *testing.T) {
	up := startRaw(t)
	proc := startProxy(t, nil, clock.Real{}, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr, grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})))
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Echo")
	if err != nil {
		t.Fatal(err)
	}
	payloads := [][]byte{{0x00, 0x01, 0xff, 0x10}, {}, []byte("grpc-bytes")}
	for _, p := range payloads {
		if err := stream.SendMsg(&rawMessage{b: append([]byte(nil), p...)}); err != nil {
			t.Fatal(err)
		}
		var got rawMessage
		if err := stream.RecvMsg(&got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.b, p) {
			t.Fatalf("got %x want %x", got.b, p)
		}
	}
}

func TestHeadersAreNotIndexed(t *testing.T) {
	eng := mustRules(t, `
version: 1
rules:
  - name: drop-one
    match:
      protocol: grpc
      service: demo.v1.Events
      method: Watch
      direction: upstream_to_client
      index: 1
    drop: true
  - name: third
    match:
      protocol: grpc
      service: demo.v1.Events
      method: Watch
      direction: upstream_to_client
      index: 3
    grpc_status:
      code: UNAVAILABLE
      message: "504"
`)
	up := startDemo(t, demo{script: []string{"one", "two"}, header: true})
	proc := startProxy(t, eng, clock.Real{}, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr)
	stream := openWatch(t, ctx, conn)
	md, err := stream.Header()
	if err != nil {
		t.Fatal(err)
	}
	if got := md.Get("x-demo"); len(got) != 1 || got[0] != "header" {
		t.Fatalf("header = %v", md)
	}
	if got := recvString(t, stream); got != "two" {
		t.Fatalf("delivered %q", got)
	}
	if err := stream.RecvMsg(&wrapperspb.StringValue{}); err != io.EOF {
		t.Fatalf("end = %v", err)
	}
	if got := stream.Trailer().Get("x-demo"); len(got) != 1 || got[0] != "trailer" {
		t.Fatalf("trailer = %v", stream.Trailer())
	}
	proc.stop(t)
	counts := map[string]uint64{}
	for _, c := range proc.res.Counts {
		counts[c.Name] = c.Fires
	}
	if counts["drop-one"] != 1 || counts["third"] != 0 {
		t.Fatalf("counts = %v", counts)
	}
}

func TestHeadOfLineDelay(t *testing.T) {
	eng := mustRules(t, `
version: 1
rules:
  - name: hold-first
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    delay: 2s
`)
	up := startDemo(t, demo{script: []string{"one", "two", "three"}})
	gate := newGate()
	defer gate.Release()
	proc := startProxy(t, eng, gate, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := openWatch(t, ctx, dialProxy(t, proc.addr))
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	pending := recvAsync(stream)
	expectQuiet(t, pending)
	gate.Release()
	first := <-pending
	if first.err != nil || first.msg != "one" {
		t.Fatalf("first = %+v", first)
	}
	if got := recvString(t, stream); got != "two" {
		t.Fatalf("second = %q", got)
	}
	if got := recvString(t, stream); got != "three" {
		t.Fatalf("third = %q", got)
	}
}

func TestRewriteDrop(t *testing.T) {
	up := startRaw(t)
	eng := mustRules(t, `
version: 1
rules:
  - name: rw
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    rewrite:
      body: changed
  - name: drop-two
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 2
    drop: true
`)
	proc := startProxy(t, eng, clock.Real{}, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr, grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})))
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Echo")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"a", "b", "c"} {
		if err := stream.SendMsg(&rawMessage{b: []byte(p)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		var m rawMessage
		err := stream.RecvMsg(&m)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(m.b))
	}
	if strings.Join(got, ",") != "changed,c" {
		t.Fatalf("got %v", got)
	}
}

func TestGzipRoundTrip(t *testing.T) {
	var cap captureStats
	up := startDemo(t, demo{script: []string{"zipped"}}, grpc.StatsHandler(&cap))
	proc := startProxy(t, nil, clock.Real{}, up, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var client captureStats
	conn := dialProxy(t, proc.addr,
		grpc.WithStatsHandler(&client),
		grpc.WithDefaultCallOptions(grpc.UseCompressor(gzip.Name)),
	)
	if got := invokeGet(t, ctx, conn, "zipped"); got != "echo:zipped" {
		t.Fatalf("got %q", got)
	}
	if cap.get() != gzip.Name {
		t.Fatalf("upstream encoding = %q", cap.get())
	}
	if client.get() != gzip.Name {
		t.Fatalf("client encoding = %q", client.get())
	}
}

func TestStub(t *testing.T) {
	t.Run("unimplemented", func(t *testing.T) {
		proc := startProxy(t, nil, clock.Real{}, "", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := dialProxy(t, proc.addr).Invoke(ctx, "/demo.v1.Events/Get", wrapperspb.String("ping"), &wrapperspb.StringValue{})
		st, _ := status.FromError(err)
		if st.Code() != codes.Unimplemented {
			t.Fatalf("status = %v", err)
		}
	})
	t.Run("status answers", func(t *testing.T) {
		eng := mustRules(t, `
version: 1
rules:
  - name: fail
    match:
      protocol: grpc
      direction: client_to_upstream
      index: 1
    grpc_status:
      code: UNAVAILABLE
      message: "504"
`)
		proc := startProxy(t, eng, clock.NewFake(), "", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := dialProxy(t, proc.addr).Invoke(ctx, "/demo.v1.Events/Get", wrapperspb.String("ping"), &wrapperspb.StringValue{})
		st, _ := status.FromError(err)
		if st.Code() != codes.Unavailable || st.Message() != "504" {
			t.Fatalf("status = %v", err)
		}
	})
	t.Run("inject keeps call", func(t *testing.T) {
		eng := mustRules(t, `
version: 1
rules:
  - name: pong
    match:
      protocol: grpc
      direction: client_to_upstream
      index: 1
    drop: true
    inject:
      direction: upstream_to_client
      body: pong
`)
		proc := startProxy(t, eng, clock.Real{}, "", nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn := dialProxy(t, proc.addr, grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})))
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Echo")
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.SendMsg(&rawMessage{b: []byte("ping")}); err != nil {
			t.Fatal(err)
		}
		var got rawMessage
		if err := stream.RecvMsg(&got); err != nil {
			t.Fatal(err)
		}
		if string(got.b) != "pong" {
			t.Fatalf("got %q", got.b)
		}
		if err := stream.SendMsg(&rawMessage{b: []byte("later")}); err != nil {
			t.Fatal(err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		if err := stream.RecvMsg(&got); err != io.EOF {
			t.Fatalf("end = %v payload=%q", err, got.b)
		}
		waitLog(t, proc.stderr, "dropped_no_upstream")
		proc.stop(t)
		if proc.res.Counts[0].Fires != 1 {
			t.Fatalf("counts = %+v", proc.res.Counts)
		}
	})
}

func TestOversize(t *testing.T) {
	up := startDemo(t, demo{})
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) {
		s.MaxMessageBytes = 32
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := dialProxy(t, proc.addr).Invoke(ctx, "/demo.v1.Events/Get", wrapperspb.String(strings.Repeat("x", 80)), &wrapperspb.StringValue{})
	st, _ := status.FromError(err)
	if st.Code() != codes.ResourceExhausted {
		t.Fatalf("status = %v", err)
	}
	// RecvMsg reports the size error to the client before the pump records it.
	waitLog(t, proc.stderr, "oversize")
	proc.stop(t)
	if proc.res.Oversize == 0 {
		t.Fatal("oversize was not counted")
	}
}

func TestStreamLimit(t *testing.T) {
	up := startDemo(t, demo{})
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) {
		s.MaxStreams = 1
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr)
	held, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/demo.v1.Events/Echo")
	if err != nil {
		t.Fatal(err)
	}
	defer held.CloseSend()
	if err := held.SendMsg(wrapperspb.String("hold")); err != nil {
		t.Fatal(err)
	}
	var echoed wrapperspb.StringValue
	if err := held.RecvMsg(&echoed); err != nil {
		t.Fatal(err)
	}
	// The first RPC is still open. The next one is refused before its body is read.
	err = conn.Invoke(ctx, "/demo.v1.Events/Get", wrapperspb.String("x"), &wrapperspb.StringValue{})
	st, _ := status.FromError(err)
	if st.Code() != codes.Unavailable {
		t.Fatalf("status = %v", err)
	}
}

type demo struct {
	script []string
	header bool
}

func (d demo) handle(_ any, ss grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(ss)
	switch method {
	case "/demo.v1.Events/Watch":
		if d.header {
			if err := ss.SendHeader(metadata.Pairs("x-demo", "header")); err != nil {
				return err
			}
			ss.SetTrailer(metadata.Pairs("x-demo", "trailer"))
		}
		for _, s := range d.script {
			if err := ss.SendMsg(wrapperspb.String(s)); err != nil {
				return err
			}
		}
		return nil
	case "/demo.v1.Events/Get":
		var in wrapperspb.StringValue
		if err := ss.RecvMsg(&in); err != nil {
			return err
		}
		return ss.SendMsg(wrapperspb.String("echo:" + in.GetValue()))
	case "/demo.v1.Events/Collect":
		var b strings.Builder
		for {
			var in wrapperspb.StringValue
			err := ss.RecvMsg(&in)
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			if b.Len() > 0 {
				b.WriteByte(',')
			}
			b.WriteString(in.GetValue())
		}
		return ss.SendMsg(wrapperspb.String(b.String()))
	case "/demo.v1.Events/Echo":
		for {
			var in wrapperspb.StringValue
			err := ss.RecvMsg(&in)
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if err := ss.SendMsg(wrapperspb.String(in.GetValue())); err != nil {
				return err
			}
		}
	default:
		return status.Error(codes.Unimplemented, method)
	}
}

func startDemo(t *testing.T, d demo, opt ...grpc.ServerOption) string {
	t.Helper()
	opts := append([]grpc.ServerOption{grpc.UnknownServiceHandler(d.handle)}, opt...)
	return serveTCP(t, grpc.NewServer(opts...))
}

func startRaw(t *testing.T) string {
	t.Helper()
	srv := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(func(_ any, ss grpc.ServerStream) error {
			for {
				var m rawMessage
				err := ss.RecvMsg(&m)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				if err := ss.SendMsg(&m); err != nil {
					return err
				}
			}
		}),
	)
	return serveTCP(t, srv)
}

func serveTCP(t *testing.T, srv *grpc.Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	if _, ok := ln.Addr().(*net.TCPAddr); !ok {
		t.Fatalf("fixture is not a TCP listener: %T", ln.Addr())
	}
	return ln.Addr().String()
}

type proxyProc struct {
	addr   string
	stdout *lockedBuf
	stderr *lockedBuf
	res    Result
	err    error
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func startProxy(t *testing.T, eng *rules.Engine, clk clock.Clock, upstream string, tweak func(*Server)) *proxyProc {
	t.Helper()
	pr, pw := io.Pipe()
	stdout := &lockedBuf{}
	stderr := &lockedBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{
		Listen:          "127.0.0.1:0",
		Upstream:        upstream,
		MaxMessageBytes: proxy.DefaultMaxMessageBytes,
		QueueSlots:      proxy.DefaultQueueSlots,
		MaxBufferBytes:  proxy.DefaultMaxBufferBytes,
		MaxStreams:      proxy.DefaultMaxStreams,
		InspectSlots:    proxy.DefaultInspectSlots,
		Print:           true,
		Grace:           time.Second,
		Logger:          slog.New(slog.NewJSONHandler(stderr, nil)),
		Stdout:          pw,
		Stderr:          stderr,
		Engine:          eng,
		Clock:           clk,
	}
	if tweak != nil {
		tweak(srv)
	}
	p := &proxyProc{stdout: stdout, stderr: stderr, cancel: cancel, done: make(chan struct{})}
	go func() {
		p.res, p.err = srv.Serve(ctx)
		_ = pw.Close()
		close(p.done)
	}()
	rd := bufio.NewReader(pr)
	line, err := rd.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "addr=") {
		cancel()
		<-p.done
		t.Fatalf("addr line = %q err=%v stderr=%s", line, err, stderr.String())
	}
	_, _ = stdout.Write([]byte(line))
	p.addr = strings.TrimPrefix(strings.TrimRight(line, "\r\n"), "addr=")
	if _, ok := mustTCP(t, p.addr); !ok {
		t.Fatalf("proxy addr %q is not tcp", p.addr)
	}
	go func() { _, _ = io.Copy(stdout, rd) }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func mustTCP(t *testing.T, addr string) (*net.TCPAddr, bool) {
	t.Helper()
	tcp, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil || tcp.IP == nil || !tcp.IP.IsLoopback() || tcp.Port == 0 {
		return nil, false
	}
	return tcp, true
}

func (p *proxyProc) stop(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		p.cancel()
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			t.Errorf("proxy did not exit")
		}
	})
}

func dialProxy(t *testing.T, addr string, opt ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithDisableRetry(),
	}
	opts = append(opts, opt...)
	conn, err := grpc.NewClient(dialTarget(addr), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func openWatch(t *testing.T, ctx context.Context, conn *grpc.ClientConn) grpc.ClientStream {
	t.Helper()
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/demo.v1.Events/Watch")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func readWatch(ctx context.Context, conn *grpc.ClientConn) ([]string, error) {
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/demo.v1.Events/Watch")
	if err != nil {
		return nil, err
	}
	if err := stream.CloseSend(); err != nil {
		return nil, err
	}
	var got []string
	for {
		var m wrapperspb.StringValue
		err := stream.RecvMsg(&m)
		if err != nil {
			return got, err
		}
		got = append(got, m.GetValue())
	}
}

func recvString(t *testing.T, stream grpc.ClientStream) string {
	t.Helper()
	var m wrapperspb.StringValue
	if err := stream.RecvMsg(&m); err != nil {
		t.Fatalf("recv: %v", err)
	}
	return m.GetValue()
}

func invokeGet(t *testing.T, ctx context.Context, conn *grpc.ClientConn, body string) string {
	t.Helper()
	var out wrapperspb.StringValue
	if err := conn.Invoke(ctx, "/demo.v1.Events/Get", wrapperspb.String(body), &out); err != nil {
		t.Fatalf("get: %v", err)
	}
	return out.GetValue()
}

type recvResult struct {
	msg string
	err error
}

func recvAsync(stream grpc.ClientStream) <-chan recvResult {
	ch := make(chan recvResult, 1)
	go func() {
		var m wrapperspb.StringValue
		err := stream.RecvMsg(&m)
		ch <- recvResult{msg: m.GetValue(), err: err}
	}()
	return ch
}

func expectQuiet(t *testing.T, ch <-chan recvResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("message during hold: %q err=%v", r.msg, r.err)
	case <-time.After(150 * time.Millisecond):
	}
}

type gateClock struct {
	entered chan time.Duration
	release chan struct{}
	once    sync.Once
}

func newGate() *gateClock {
	return &gateClock{entered: make(chan time.Duration, 1), release: make(chan struct{})}
}

func (g *gateClock) Now() time.Time { return time.Unix(0, 0).UTC() }

func (g *gateClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case g.entered <- d:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.release:
		return nil
	}
}

func (g *gateClock) Release() { g.once.Do(func() { close(g.release) }) }

type captureStats struct {
	mu  sync.Mutex
	enc string
}

func (c *captureStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (c *captureStats) HandleRPC(_ context.Context, st stats.RPCStats) {
	h, ok := st.(*stats.InHeader)
	if !ok {
		return
	}
	c.mu.Lock()
	c.enc = h.Compression
	c.mu.Unlock()
}
func (c *captureStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (c *captureStats) HandleConn(context.Context, stats.ConnStats) {}

func (c *captureStats) get() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.enc
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func waitLog(t *testing.T, buf *lockedBuf, sub string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), sub) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("log missing %q: %s", sub, buf.String())
}

func mustRules(t *testing.T, y string) *rules.Engine {
	t.Helper()
	e, err := rules.Parse("rules.yaml", []byte(y))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func loadRules(t *testing.T, name string) *rules.Engine {
	t.Helper()
	e, err := rules.LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", name)})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestCodecNameAndCopy(t *testing.T) {
	if (rawCodec{}).Name() != "proto" {
		t.Fatal((rawCodec{}).Name())
	}
	var msg rawMessage
	in := []byte{1, 2, 3}
	if err := (rawCodec{}).Unmarshal(in, &msg); err != nil {
		t.Fatal(err)
	}
	in[0] = 9
	if msg.b[0] != 1 {
		t.Fatal("unmarshal did not copy")
	}
	out, err := (rawCodec{}).Marshal(&msg)
	if err != nil || !bytes.Equal(out, []byte{1, 2, 3}) {
		t.Fatalf("marshal %x %v", out, err)
	}
	md := filterMD(metadata.Pairs("content-type", "application/grpc", "x-demo", "1", ":authority", "proxy"))
	if md.Get("x-demo")[0] != "1" || len(md.Get("content-type")) != 0 || len(md.Get(":authority")) != 0 {
		t.Fatalf("md = %v", md)
	}
	if statusErr(int(codes.Unavailable), "504").Error() == "" {
		t.Fatal("empty status")
	}
	if err := statusErr(int(codes.OK), ""); err != nil {
		t.Fatal(err)
	}
}
