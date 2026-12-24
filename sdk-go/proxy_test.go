package flux

// Un proxy TCP delante del broker, para lo que un broker sano no hace: perder un acuse, callarse o tardar.

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type proxy struct {
	URL    string
	ln     net.Listener
	target string
	// delay retrasa lo que va del broker al cliente.
	delay time.Duration
	// cut corta la conexión en cuanto el broker conteste: el cliente ha enviado y no recibe el acuse.
	cut atomic.Bool
	// mute tira todo lo que manda el broker.
	mute atomic.Bool

	mu    sync.Mutex
	conns []net.Conn
}

func newProxy(t *testing.T, b *simpleBroker, delay time.Duration) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{URL: "nats://" + ln.Addr().String(), ln: ln, target: b.URL[len("nats://"):], delay: delay}
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.conns {
			c.Close()
		}
	})
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", p.target)
			if err != nil {
				client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			p.mu.Unlock()
			go p.pipe(client, server, 0, false)
			go p.pipe(server, client, p.delay, true)
		}
	}()
	return p
}

func (p *proxy) pipe(from, to net.Conn, delay time.Duration, fromBroker bool) {
	type chunk struct {
		data []byte
		at   time.Time
	}
	ch := make(chan chunk, 1024)
	go func() {
		for c := range ch {
			time.Sleep(time.Until(c.at))
			if _, err := to.Write(c.data); err != nil {
				break
			}
		}
		to.Close()
		for range ch {
		}
	}()
	defer close(ch)
	buf := make([]byte, 64*1024)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			if fromBroker && p.cut.CompareAndSwap(true, false) {
				from.Close()
				return
			}
			if !fromBroker || !p.mute.Load() {
				ch <- chunk{append([]byte(nil), buf[:n]...), time.Now().Add(delay)}
			}
		}
		if err != nil {
			return
		}
	}
}
