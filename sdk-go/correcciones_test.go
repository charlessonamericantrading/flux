package flux

// Una prueba por cada corrección de entrega y de seguridad, contra un nats-server real.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ─── Ayudas ──────────────────────────────────────────────────────────────────

const (
	subjPedido    = "pedidos.pedido.v1.creado"
	contratoCli   = "clientes.cliente.v1"
	subjectEstado = "state." + contratoCli
)

func jsBroker(t *testing.T) *simpleBroker {
	t.Helper()
	b := newSimpleBroker(t, "js")
	b.Start()
	return b
}

func conecta(t *testing.T, url, service string, mut func(*ConnectOptions)) (*Bus, *logSink) {
	t.Helper()
	sink := &logSink{}
	o := ConnectOptions{Servers: url, Service: service, Environment: "test", Version: "1.0.0", TenantID: "acme",
		SchemaBaseURL: "https://schemas.internal", Logger: sink.Logger()}
	if mut != nil {
		mut(&o)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	bus, err := Connect(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close() })
	return bus, sink
}

func opsJS(t *testing.T, url string) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(url, nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return nc, js
}

// streamDeEstado crea lo que en producción crea `flux provision`.
func streamDeEstado(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	_, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "STATE_CLIENTES",
		Subjects: []string{"state.clientes.>"}, Storage: jetstream.FileStorage, MaxMsgsPerSubject: 1, AllowDirect: true})
	if err != nil {
		t.Fatal(err)
	}
}

func esperaHasta(t *testing.T, d time.Duration, que string, cond func() bool) {
	t.Helper()
	fin := time.Now().Add(d)
	for !cond() {
		if time.Now().After(fin) {
			t.Fatalf("no llegó en %s: %s", d, que)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func mensajes(t *testing.T, js jetstream.JetStream, stream string) uint64 {
	t.Helper()
	s, err := js.Stream(context.Background(), stream)
	if err != nil {
		return 0
	}
	i, err := s.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return i.State.Msgs
}

func pedido(i int) map[string]any { return map[string]any{"pedidoId": fmt.Sprintf("ped-%d", i)} }

func publica(t *testing.T, bus *Bus, n int, opts ...PublishOption) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := bus.Publish(context.Background(), subjPedido, pedido(i), opts...); err != nil {
			t.Fatal(err)
		}
	}
}

func suscribe(t *testing.T, bus *Bus, h Handler, opts ...SubscribeOption) *Subscription {
	t.Helper()
	s, err := bus.Subscribe(context.Background(), subjPedido, h, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cuenta(n *atomic.Int32) Handler {
	return func(context.Context, Event, Delivery) error { n.Add(1); return nil }
}

// ─── A. Firma y tenants ──────────────────────────────────────────────────────

func TestA_DosTenantsNoSeReparten(t *testing.T) {
	b := jsBroker(t)
	prod, _ := conecta(t, b.URL, "pedidos-api", nil)
	m := NewInMemoryMetrics()
	var acme, globex atomic.Int32
	for tenant, n := range map[string]*atomic.Int32{"acme": &acme, "globex": &globex} {
		bus, _ := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) { o.TenantID, o.Metrics = tenant, m })
		suscribe(t, bus, cuenta(n))
	}
	publica(t, prod, 20, WithTenantID("acme"))
	publica(t, prod, 20, WithTenantID("globex"))
	esperaHasta(t, 20*time.Second, "20 de cada tenant", func() bool { return acme.Load() == 20 && globex.Load() == 20 })
	if r := m.Render(); strings.Contains(r, "__acme") || strings.Contains(r, "__globex") {
		t.Errorf("la etiqueta consumer no lleva el tenant:\n%s", r)
	}
}

func TestA_UnDurableDeOtroSubjectSeRechazaSinTocarlo(t *testing.T) {
	b := jsBroker(t)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	var n atomic.Int32
	suscribe(t, bus, cuenta(&n), WithDurable("compartido"))
	_, err := bus.Subscribe(context.Background(), "pedidos.pedido.v1.anulado", cuenta(&n), WithDurable("compartido"))
	var mismatch *ConsumerConfigMismatchError
	if !errors.As(err, &mismatch) || !strings.Contains(err.Error(), "filter_subject") {
		t.Fatalf("err = %v, se esperaba un desajuste de filter_subject", err)
	}
	_, js := opsJS(t, b.URL)
	c, err := js.Consumer(context.Background(), "EVT_PEDIDOS", "compartido")
	if err != nil || c.CachedInfo().Config.FilterSubject != subjPedido {
		t.Fatalf("el durable se ha tocado: %v %+v", err, c.CachedInfo().Config)
	}
}

func TestA_ElErrorDeUnDurableDeTenantDiceCualEsYDondeSeDeclara(t *testing.T) {
	env := startEnv(t, envOptions{})
	bus, _, err := env.connectAs("facturacion-api", func(o *ConnectOptions) { o.TenantID = "globex" })
	if err != nil {
		t.Fatal(err)
	}
	_, err = bus.Subscribe(context.Background(), subjPedido, func(context.Context, Event, Delivery) error { return nil })
	if err == nil || !strings.Contains(err.Error(), `tenant "globex"`) || !strings.Contains(err.Error(), `"consumes"`) ||
		!strings.Contains(err.Error(), `"tenants": ["globex"]`) {
		t.Fatalf("err = %v", err)
	}
}

// En `warn` cada evento y cada estado cuenta UNA vez, y como invalid_signature — 07-signing.md §7.1.
func TestA_WarnCuentaUnaVezEventosYEstado(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	owner, _ := conecta(t, b.URL, "clientes-api", nil) // sin firmar
	m := NewInMemoryMetrics()
	consumidor, _ := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) {
		o.Metrics, o.Signing = m, SigningOptions{Verify: VerifyWarn, PublicKeys: map[string]string{"otra-api-1": nuevoPar(t).PublicKeyPEM}}
	})
	var n atomic.Int32
	suscribe(t, consumidor, cuenta(&n))
	publica(t, owner, 1)
	if _, err := owner.State().Put(context.Background(), contratoCli, "cli-1", map[string]any{"aggregateVersion": 1}); err != nil {
		t.Fatal(err)
	}
	sub, err := consumidor.State().Watch(context.Background(), contratoCli,
		func(context.Context, StateEntry, StateDelivery) error { n.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	esperaHasta(t, 10*time.Second, "evento y estado", func() bool {
		return n.Load() == 2 && strings.Count(m.Render(), "flux_events_consumed_total{") == 2
	})
	time.Sleep(200 * time.Millisecond)
	r := m.Render()
	for _, s := range []string{subjPedido, subjectEstado} {
		linea := fmt.Sprintf(`outcome="invalid_signature",subject="%s"} 1`, s)
		if !strings.Contains(r, linea) {
			t.Errorf("falta %s en:\n%s", linea, r)
		}
	}
	if strings.Contains(r, `outcome="ok",subject="`+subjPedido) || strings.Contains(r, `outcome="ok",subject="state.`) {
		t.Errorf("no se cuenta además como ok:\n%s", r)
	}
}

func TestA_EnEstadoLaClaveDeOtroServicioEsPoison(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	par := nuevoPar(t)
	owner, _ := conecta(t, b.URL, "clientes-api", nil)
	if _, err := owner.State().Put(context.Background(), contratoCli, "cli-1", map[string]any{"aggregateVersion": 1}); err != nil {
		t.Fatal(err)
	}
	// Bien firmada, pero con la clave de otro servicio.
	stream, _ := js.Stream(context.Background(), "STATE_CLIENTES")
	raw, err := stream.GetLastMsgForSubject(context.Background(), "state.clientes.cliente.v1.acme.cli-1")
	if err != nil {
		t.Fatal(err)
	}
	ev, err := ParseEvent(raw.Data)
	if err != nil {
		t.Fatal(err)
	}
	ev, err = firmante(t, par, "pagos-api-1").Sign(ev)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := Serialize(ev)
	if _, err := js.Publish(context.Background(), raw.Subject, payload); err != nil {
		t.Fatal(err)
	}
	m := NewInMemoryMetrics()
	var codigo atomic.Value
	var n atomic.Int32
	consumidor, _ := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) {
		o.Metrics = m
		o.Signing = SigningOptions{Verify: VerifyRequire, PublicKeys: map[string]string{"pagos-api-1": par.PublicKeyPEM}}
		o.OnDLQ = func(i DLQEventInfo) { codigo.Store(i.Classification.Code) }
	})
	sub, err := consumidor.State().Watch(context.Background(), contratoCli,
		func(context.Context, StateEntry, StateDelivery) error { n.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	esperaHasta(t, 10*time.Second, "DLQ de estado", func() bool { return codigo.Load() != nil })
	if codigo.Load() != "SIGNING_KEY_MISMATCH" || n.Load() != 0 {
		t.Fatalf("code = %v, ejecuciones = %d", codigo.Load(), n.Load())
	}
	if !strings.Contains(m.Render(), `outcome="invalid_signature",subject="`+subjectEstado+`"} 1`) {
		t.Errorf("la métrica:\n%s", m.Render())
	}
}
