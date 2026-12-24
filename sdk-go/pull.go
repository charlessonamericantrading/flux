// El bucle de consumo, uno para eventos (client.go) y estado (state.go).
// Contrato normativo: specification/03-delivery.md §2.3 y §2.5
//
// Por qué no `Consume()` de nats.go: pide 500 mensajes de golpe y los guarda, y `ack_wait` corre desde que salen del
// broker. Medido con v1.37.0 (A-280): con `ack_wait` 1 s y un handler de 0,3 s, 20 eventos dan 31 ejecuciones; `Stop()`
// abandona lo pedido sin `nak` y `Drain()` lo ejecuta entero. Aquí se pide por lotes que caben en ~1 s de trabajo, y
// TODO lo que se tiene en la mano mantiene vivo su plazo con `WIP`.

package flux

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// `delivery.pull` y `delivery.shutdown` de protocol.json.
const (
	pullMaxBatch     = 100
	pullInitialBatch = 1
	pullTargetBatch  = time.Second
	pullExpires      = 30 * time.Second
	pullHeartbeat    = 5 * time.Second
	shutdownMaxWait  = 25 * time.Second
	// Lo que se espera a lo que el broker ya envió cuando se deja de pedir: un viaje de ida y vuelta.
	inFlightWait = 2 * time.Second
)

// pulled es un mensaje entregado por un pull.
type pulled struct{ m *nats.Msg }

func (p pulled) Data() []byte                         { return p.m.Data }
func (p pulled) Subject() string                      { return p.m.Subject }
func (p pulled) Metadata() (*nats.MsgMetadata, error) { return p.m.Metadata() }
func (p pulled) Ack() error                           { return p.m.Ack() }
func (p pulled) Nak() error                           { return p.m.Nak() }
func (p pulled) NakWithDelay(d time.Duration) error   { return p.m.NakWithDelay(d) }
func (p pulled) Term() error                          { return p.m.Term() }
func (p pulled) InProgress() error                    { return p.m.InProgress() }

// nextBatch es lo que cabe en ~1 s según lo que viene tardando el handler. 1 mientras no se sabe: el primer mensaje de
// un handler de 20 s no debe llegar acompañado de otros 99.
func nextBatch(avg time.Duration, known bool) int {
	if !known {
		return pullInitialBatch
	}
	return int(min(int64(pullMaxBatch), max(1, int64(pullTargetBatch/max(avg, time.Microsecond)))))
}

// pullRequest es la petición en curso.
type pullRequest struct {
	subject    string // el inbox de respuesta: identifica los estados de ESTA petición
	want, got  int
	seen       time.Time // el último mensaje o latido
	reconnects uint64
	done       bool
	status     string // el estado con el que la cerró el broker, o ""
}

type puller struct {
	b               *Bus
	stream, durable string
	// what es lo que se consume, para el log.
	what string
	// dispatch procesa UN mensaje y lo resuelve, o lo deja sin resolver para que se reentregue. `stopped` se cierra al
	// pedir la parada.
	dispatch func(stopped <-chan struct{}, m pulled)
	// verify comprueba el durable al reabrir: uno recreado con otro filtro entregaría lo que no se pidió, sin error.
	verify func(jetstream.ConsumerConfig) error

	sub       *nats.Subscription
	inbox     string
	drained   chan struct{}
	wake      chan struct{}
	stopped   chan struct{}
	exited    chan struct{}
	once      sync.Once
	drainOnce sync.Once

	mu       sync.Mutex
	held     []pulled
	active   *pulled
	req      pullRequest
	seq      int
	stopping bool
	worker   uint64 // la goroutine que ejecuta el handler
	avg      time.Duration
	avgKnown bool
}

// average es la duración media del handler. Exige p.mu.
func (p *puller) average() (time.Duration, bool) { return p.avg, p.avgKnown }

func (b *Bus) ackWait() time.Duration {
	if b.tune.ackWait > 0 {
		return b.tune.ackWait
	}
	return DefaultAckWait
}

// backOff es el canónico, con el primer escalón igual a ack_wait.
func (b *Bus) backOff() []time.Duration {
	bo := CanonicalBackOff()
	bo[0] = b.ackWait()
	return bo
}

// startPuller abre el consumo. El primer pull sale antes de devolver.
func (b *Bus) startPuller(stream, durable, what string, dispatch func(<-chan struct{}, pulled),
	verify func(jetstream.ConsumerConfig) error) (*puller, error) {
	p := &puller{
		b: b, stream: stream, durable: durable, what: what, dispatch: dispatch, verify: verify,
		inbox: b.nc.NewInbox(), drained: make(chan struct{}), wake: make(chan struct{}, 1),
		stopped: make(chan struct{}), exited: make(chan struct{}),
	}
	sub, err := b.nc.Subscribe(p.inbox+".*", p.receive)
	if err != nil {
		return nil, err
	}
	_ = sub.SetPendingLimits(-1, -1)
	// La librería lo llama también al cerrar la conexión.
	sub.SetClosedHandler(func(string) { p.markDrained() })
	p.sub = sub
	p.request()
	go p.keepAlive()
	go p.run()
	return p, nil
}

// receive corre en la goroutine de la suscripción: lo que llega pasa a `held` en el acto, o no recibiría WIP ni se
// podría devolver al parar.
func (p *puller) receive(m *nats.Msg) {
	defer p.signal()
	p.mu.Lock()
	if status := m.Header.Get("Status"); status != "" && len(m.Data) == 0 {
		if m.Subject == p.req.subject {
			p.req.seen = time.Now()
			if status != "100" {
				p.req.done, p.req.status = true, strings.TrimSpace(status+" "+m.Header.Get("Description"))
			}
		}
		p.mu.Unlock()
		return
	}
	p.req.seen = time.Now()
	p.req.got++
	if p.req.got >= p.req.want {
		p.req.done = true
	}
	if p.stopping {
		p.mu.Unlock()
		_ = m.Nak() // ya en camino al parar: otra copia lo toma ya y no dentro de ack_wait
		return
	}
	p.held = append(p.held, pulled{m})
	p.mu.Unlock()
}

func (p *puller) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *puller) request() {
	p.mu.Lock()
	p.seq++
	avg, known := p.average()
	p.req = pullRequest{subject: p.inbox + "." + strconv.Itoa(p.seq), want: nextBatch(avg, known), seen: time.Now(),
		reconnects: p.b.nc.Stats().Reconnects}
	subject, want := p.req.subject, p.req.want
	p.mu.Unlock()
	body, _ := json.Marshal(map[string]any{"batch": want, "expires": pullExpires, "idle_heartbeat": pullHeartbeat})
	// Sin conexión no se encola (ReconnectBufSize -1): la petición caduca y se repite.
	_ = p.b.nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT."+p.stream+"."+p.durable, subject, body)
}

// keepAlive envía WIP cada ack_wait/2 por todo lo que hay en la mano: ningún mensaje pasa más de medio plazo sin renovarse.
func (p *puller) keepAlive() {
	t := time.NewTicker(p.b.ackWait() / 2)
	defer t.Stop()
	for {
		select {
		case <-p.exited:
			return
		case <-t.C:
			p.mu.Lock()
			held := append([]pulled(nil), p.held...)
			if p.active != nil {
				held = append(held, *p.active)
			}
			p.mu.Unlock()
			for _, m := range held {
				_ = m.InProgress() // un error es que ya está resuelto, o que no hay conexión
			}
		}
	}
}

func (p *puller) run() {
	defer close(p.exited)
	p.mu.Lock()
	p.worker = goroutineID()
	p.mu.Unlock()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var avg time.Duration
	known := false
	for {
		p.mu.Lock()
		if p.stopping {
			p.mu.Unlock()
			return
		}
		if len(p.held) > 0 {
			m := p.held[0]
			p.held = p.held[1:]
			p.active = &m
			p.mu.Unlock()
			start := time.Now()
			p.one(m)
			// Media móvil: reacciona en pocos mensajes a un handler que se vuelve lento, sin que uno solo decida el lote.
			if took := time.Since(start); known {
				avg = (avg*7 + took*3) / 10
			} else {
				avg, known = took, true
			}
			p.mu.Lock()
			p.active, p.avg, p.avgKnown = nil, avg, known
			p.mu.Unlock()
			continue
		}
		req := p.req
		p.mu.Unlock()

		connected := p.b.nc.Status() == nats.CONNECTED
		lost := req.reconnects != p.b.nc.Stats().Reconnects || time.Since(req.seen) > 2*pullHeartbeat+time.Second
		switch {
		case p.b.nc.IsClosed():
			p.b.logf(slog.LevelError, "%s deja de consumir: la conexión se cerró sin pedirlo.", p.what)
			return
		case connected && req.done && consumerGone(req.status):
			if !p.reopen(req.status) {
				return
			}
			p.request()
		case connected && req.done && req.status != "" && !strings.HasPrefix(req.status, "404") && !strings.HasPrefix(req.status, "408"):
			p.b.logf(slog.LevelWarn, "se interrumpió el consumo de %s (%s): %s. Se vuelve a pedir.", p.what, p.durable, req.status)
			p.pause(time.Second)
			p.request()
		case connected && (req.done || lost):
			p.request()
		default:
			select {
			case <-p.wake:
			case <-tick.C:
			case <-p.stopped:
			}
		}
	}
}

// consumerGone: 503 es que nadie atiende la petición (el durable no existe o JetStream no contesta).
func consumerGone(status string) bool {
	return strings.HasPrefix(status, "503") || strings.HasPrefix(status, "404 Consumer") ||
		(strings.HasPrefix(status, "409") && strings.Contains(status, "Consumer Deleted"))
}

func (p *puller) one(m pulled) {
	// Un fallo inesperado del despacho no puede romper el bucle: un consumidor muerto con la conexión viva parece sano.
	defer func() {
		if r := recover(); r != nil {
			p.b.logf(slog.LevelError, "fallo inesperado despachando %s: %v. El mensaje no se confirma y será reentregado.", p.what, r)
		}
	}()
	p.dispatch(p.stopped, m)
}

func (p *puller) pause(d time.Duration) {
	select {
	case <-time.After(d):
	case <-p.stopped:
	}
}

// reopen espera a que el durable vuelva a existir, con espera creciente (100 ms … 5 s) y diciéndolo. Solo usa
// CONSUMER.INFO, que el servicio ya tiene: recrearlo es cosa de operación (06-security.md §3.6).
func (p *puller) reopen(cause string) bool {
	p.b.logf(slog.LevelWarn, "el durable %s se borró o dejó de responder con %s en marcha (%s): se vuelve a abrir el "+
		"consumo cuando exista de nuevo.", p.durable, p.what, cause)
	last := ""
	for i := 1; ; i++ {
		p.pause(min(100*time.Millisecond<<min(i-1, 6), 5*time.Second))
		select {
		case <-p.stopped:
			p.b.logf(slog.LevelWarn, "%s se detuvo sin haber podido reabrir el consumo de %s", p.what, p.durable)
			return false
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), apiTimeout)
		c, err := p.b.js.Consumer(ctx, p.stream, p.durable)
		cancel()
		if err == nil {
			err = p.verify(c.CachedInfo().Config)
		}
		if err == nil {
			p.b.logf(slog.LevelWarn, "consumo de %s reabierto (intento %d).", p.durable, i)
			return true
		}
		// La primera vez, cada 10 y siempre que la causa cambie: un durable recreado con otra configuración no es
		// «aún no existe».
		if reason := err.Error(); i == 1 || i%10 == 0 || reason != last {
			p.b.logf(slog.LevelWarn, "no se pudo reabrir el consumo de %s (intento %d): %s. Se reintenta.", p.durable, i, reason)
			last = reason
		}
	}
}

func (p *puller) markDrained() { p.drainOnce.Do(func() { close(p.drained) }) }

// stop deja de pedir y devuelve lo que tenía sin empezar, incluido lo que aún viaja. NO espera al handler en curso:
// para eso está wait.
func (p *puller) stop() {
	p.once.Do(func() {
		// La baja ANTES de los `nak`: al revés, el broker nos devolvería a nosotros lo que soltamos (A-274). La suscripción
		// sigue recibiendo lo que ya viajaba, hasta el PONG.
		if err := p.sub.Drain(); err != nil {
			p.markDrained()
		}
		p.mu.Lock()
		p.stopping = true
		held := p.held
		p.held = nil
		p.mu.Unlock()
		for _, m := range held {
			_ = m.Nak()
		}
		close(p.stopped)
	})
}

// wait espera a que termine el handler en curso y su `ack`, y a lo que viajaba. Con tope: un handler colgado no debe
// impedir un despliegue. Quien se para desde su propio handler no se espera a sí mismo.
func (p *puller) wait(deadline <-chan struct{}) {
	select {
	case <-p.drained:
	case <-time.After(inFlightWait):
	}
	p.mu.Lock()
	self := p.worker == goroutineID()
	p.mu.Unlock()
	if self {
		return
	}
	select {
	case <-p.exited:
	case <-deadline:
		p.b.logf(slog.LevelWarn, "el handler de %s sigue en marcha tras pedir la parada: se cierra sin esperarlo. Si no "+
			"llega a confirmar, el mensaje se reentregará (03-delivery.md §2.5).", p.what)
	}
}

// shutdownDeadline se cierra cuando se agota lo que se espera a los handlers.
func (b *Bus) shutdownDeadline() (<-chan struct{}, context.CancelFunc) {
	d := shutdownMaxWait
	if b.tune.shutdown > 0 {
		d = b.tune.shutdown
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	return ctx.Done(), cancel
}

// goroutineID lee el identificador de la goroutine actual de su traza: es la única forma de saber si quien para un
// consumo es su propio handler, sin cambiar la firma de Close y Unsubscribe.
func goroutineID() uint64 {
	var buf [32]byte
	f := bytes.Fields(buf[:runtime.Stack(buf[:], false)])
	if len(f) < 2 {
		return 0
	}
	id, _ := strconv.ParseUint(string(f[1]), 10, 64)
	return id
}
