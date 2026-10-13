package postgres

import (
	"context"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/since-sync/since/internal/engine"
)

// TestPushLatency measures a 100-row push through a proxy that adds a
// delay to every packet in each direction, the way a managed database a
// few milliseconds away behaves. It compares the batched path with the
// transaction-per-change path. Set SINCE_TEST_LATENCY=1 to run it.
func TestPushLatency(t *testing.T) {
	if os.Getenv("SINCE_TEST_LATENCY") == "" {
		t.Skip("SINCE_TEST_LATENCY not set")
	}
	direct := testDB(t)
	oneWay := 5 * time.Millisecond
	proxy := delayProxy(t, net.JoinHostPort(direct.Host, strconv.Itoa(direct.Port)), oneWay)
	slow := *direct
	host, port, _ := net.SplitHostPort(proxy)
	slow.Host = host
	slow.Port, _ = strconv.Atoi(port)

	cfg := testConfig(t, pushCfg)
	cat, err := Open(context.Background(), &slow, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	r := NewReader(cat, cfg)
	h := newHarness(t) // a direct connection, for setup
	const n = 100
	h.exec(`DELETE FROM employees WHERE id BETWEEN u(1000) AND u(1999)`)
	h.exec(`INSERT INTO employees (id, tenant_id, site_id, first_name, title)
	        SELECT u(i), 42, 7, 'L' || i, 'Tech' FROM generate_series(1000, 1000 + $1 - 1) i`, n)
	defer h.exec(`DELETE FROM employees WHERE id BETWEEN u(1000) AND u(1999)`)

	run := func(name string, p *engine.Pusher, title string) time.Duration {
		changes := make([]engine.PushChange, n)
		for i := range changes {
			id := uid(int64(1000 + i))
			_, base := h.row("employees", id)
			changes[i] = engine.PushChange{Table: "employees", Key: map[string]any{"id": id}, Base: &base, Values: map[string]any{"title": title}}
		}
		start := time.Now()
		res := mustPush(t, p, context.Background(), h.site7, 0, changes)
		took := time.Since(start)
		for _, r := range res {
			if r.Status != engine.Applied {
				t.Fatalf("%s: %+v", name, r)
			}
		}
		t.Logf("%-22s %d rows, %v round trip: %v", name, n, 2*oneWay, took.Round(time.Millisecond))
		return took
	}
	seq := run("transaction per change", engine.NewPusher(cfg, cat.tables, sequentialOnly{r}, r, nil), "Lead")
	batch := run("batched", engine.NewPusher(cfg, cat.tables, r, r, nil), "Tech II")
	if batch*5 > seq {
		t.Errorf("batched push (%v) should be far faster than per-change (%v)", batch, seq)
	}
}

// delayProxy forwards TCP to target, sleeping before passing on each chunk
// in either direction.
func delayProxy(t *testing.T, target string, delay time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			pipe := func(dst, src net.Conn) {
				buf := make([]byte, 64<<10)
				for {
					k, err := src.Read(buf)
					if k > 0 {
						time.Sleep(delay)
						if _, werr := dst.Write(buf[:k]); werr != nil {
							break
						}
					}
					if err != nil {
						break
					}
				}
				dst.Close()
				src.Close()
			}
			go pipe(out, in)
			go pipe(in, out)
		}
	}()
	return ln.Addr().String()
}
