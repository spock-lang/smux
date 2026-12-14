package smux

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type timeoutBlockPipe struct {
	r       *io.PipeReader
	w       *io.PipeWriter
	mu      sync.Mutex
	stallCh chan struct{}
	closed  atomic.Bool
}

func newTimeoutBlockPipePair() (*timeoutBlockPipe, *timeoutBlockPipe) {
	r1, w1 := io.Pipe()
	r2, w2 := io.Pipe()
	return &timeoutBlockPipe{r: r1, w: w2}, &timeoutBlockPipe{r: r2, w: w1}
}

func (p *timeoutBlockPipe) Stall(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on && p.stallCh == nil {
		p.stallCh = make(chan struct{})
	} else if !on && p.stallCh != nil {
		close(p.stallCh)
		p.stallCh = nil
	}
}

func (p *timeoutBlockPipe) Read(b []byte) (int, error) { return p.r.Read(b) }
func (p *timeoutBlockPipe) Write(b []byte) (int, error) {
	p.mu.Lock()
	ch := p.stallCh
	p.mu.Unlock()
	if ch != nil {
		<-ch
	}
	if p.closed.Load() {
		return 0, io.ErrClosedPipe
	}
	return p.w.Write(b)
}
func (p *timeoutBlockPipe) Close() error {
	p.closed.Store(true)
	p.Stall(false)
	_ = p.r.Close()
	return p.w.Close()
}

func TestWriteTimeoutCancelsQueuedFrameAndPreservesV2Window(t *testing.T) {
	cConn, sConn := newTimeoutBlockPipePair()
	cfg := DefaultConfig()
	cfg.Version = 2
	cfg.KeepAliveDisabled = true
	cfg.MaxFrameSize = 32768
	cfg.MaxStreamBuffer = 65536
	cfg.MaxReceiveBuffer = 262144

	client, err := Client(cConn, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	cfg2 := *cfg
	server, err := Server(sConn, &cfg2)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	srvCh := make(chan *Stream, 2)
	go func() {
		for i := 0; i < 2; i++ {
			st, err := server.AcceptStream()
			if err != nil {
				return
			}
			srvCh <- st
		}
	}()

	st1, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Close()
	st2, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	srv1 := <-srvCh
	defer srv1.Close()
	srv2 := <-srvCh
	defer srv2.Close()
	if srv1.ID() != st1.ID() {
		srv1, srv2 = srv2, srv1
	}

	// Stall underlying connection and occupy sendLoop with a write on st1.
	cConn.Stall(true)
	st1Done := make(chan error, 1)
	go func() {
		_, err := st1.Write([]byte("blocker"))
		st1Done <- err
	}()
	time.Sleep(20 * time.Millisecond)

	// Issue 8 timed-out 32KiB writes on st2 (total 256KiB == initialPeerWindow).
	// Each frame is queued behind st1 in shaper/sq (never popped by sendLoop)
	// and times out. Mutating buf after Write returns must also be race-free.
	buf := bytes.Repeat([]byte("A"), 32768)
	for i := 0; i < 8; i++ {
		_ = st2.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
		n, werr := st2.Write(buf)
		if werr != ErrTimeout || n != 0 {
			t.Fatalf("attempt %d: got n=%d err=%v, want 0, ErrTimeout", i, n, werr)
		}
		buf[0] = byte('B' + i)
	}

	// Unstall connection and drain st1.
	cConn.Stall(false)
	b1 := make([]byte, 7)
	if _, err := io.ReadFull(srv1, b1); err != nil {
		t.Fatalf("srv1 read: %v", err)
	}
	if err := <-st1Done; err != nil {
		t.Fatalf("st1 write: %v", err)
	}

	// Subsequent writes on st2 must succeed (v2 send window was not leaked)
	// and srv2 must receive ONLY the sentinel (no phantom timed-out frames).
	_ = st2.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	sentinel := []byte("SENTINEL")
	nw, werr := st2.Write(sentinel)
	if werr != nil || nw != len(sentinel) {
		t.Fatalf("post-timeout Write failed: nw=%d err=%v", nw, werr)
	}
	if err := st2.CloseWrite(); err != nil {
		t.Fatalf("st2 CloseWrite: %v", err)
	}
	got, err := io.ReadAll(srv2)
	if err != nil {
		t.Fatalf("srv2 ReadAll: %v", err)
	}
	if !bytes.Equal(got, sentinel) {
		t.Fatalf("srv2 received %d bytes, want %d (%q)", len(got), len(sentinel), sentinel)
	}
}
