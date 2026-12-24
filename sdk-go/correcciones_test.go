package flux

// Una prueba por cada corrección de entrega y de seguridad, contra un nats-server real.

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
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

// A-296: lo firmó otro lenguaje, con su propia forma de escribir los números. La firma y la DLQ usan los bytes que llegaron.
func TestA_UnEventoFirmadoPorOtroLenguajeLlegaALaDLQConLosMismosBytes(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	par := nuevoPar(t)
	bloque, _ := pem.Decode([]byte(par.PrivateKeyPEM))
	clave, err := x509.ParsePKCS8PrivateKey(bloque.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	const data = `{ "tarifa": 1E5, "b": 2.0, "10": -0.0, "nota": "\u00e1\/", "b": 3 }`
	firmado := func(enviado string) string {
		sobre := `{"specversion":"1.0","id":"` + uuid.NewString() + `","source":"/produccion/pagos-api",` +
			`"type":"com.flux.pedidos.pedido.creado.v1","time":"2026-08-20T10:25:39.412Z","datacontenttype":"application/json",` +
			`"dataschema":"https://schemas.internal/pedidos/pedido/creado/1.0.0.json","correlationid":"c","tenantid":"acme",` +
			`"producerversion":"1.0.0","dataclassification":"internal","signkeyid":"pagos-api-1"`
		firma := ed25519.Sign(clave.(ed25519.PrivateKey), []byte(sobre+`,"data":`+data+"}"))
		return sobre + `,"signature":"` + base64.RawURLEncoding.EncodeToString(firma) + `","data":` + enviado + "}"
	}
	bus, _ := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) {
		o.Signing = SigningOptions{Verify: VerifyRequire, PublicKeys: map[string]string{"pagos-api-1": par.PublicKeyPEM}}
	})
	suscribe(t, bus, rechaza)
	original := firmado(data)
	quitaDLQ := regexp.MustCompile(`"dlqreason".*?"dlqtime":"[^"]*",`)
	for i, c := range []struct{ enviado, razon string }{
		{original, `"dlqreason":"permanent"`},
		{firmado(strings.Replace(data, "2.0", "2", 1)), `"dlqerror":"INVALID_SIGNATURE`},
	} {
		if _, err := js.Publish(context.Background(), "pedidos.pedido.v1.creado", []byte(c.enviado)); err != nil {
			t.Fatal(err)
		}
		esperaHasta(t, 10*time.Second, "la copia en la DLQ", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == uint64(i+1) })
		s, err := js.Stream(context.Background(), "DLQ_PEDIDOS")
		if err != nil {
			t.Fatal(err)
		}
		m, err := s.GetMsg(context.Background(), uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(m.Data), c.razon) {
			t.Errorf("no contiene %s: %s", c.razon, m.Data)
		}
		if got := quitaDLQ.ReplaceAllString(string(m.Data), ""); got != c.enviado {
			t.Errorf("sin las dlq*, no es el original byte a byte:\n%s\n%s", got, c.enviado)
		}
	}
}

// ─── B. Datos sensibles ──────────────────────────────────────────────────────

func cabecera(t *testing.T, js jetstream.JetStream, stream string, seq uint64, clave string) string {
	t.Helper()
	s, err := js.Stream(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.GetMsg(context.Background(), seq)
	if err != nil {
		t.Fatalf("mensaje %d de %s: %v", seq, stream, err)
	}
	return m.Header.Get(clave)
}

func rechaza(context.Context, Event, Delivery) error { return NewPermanentError("no", WithCode("NO")) }

func TestB_LoSensibleCaducaEnElStreamYEnLaDLQ(t *testing.T) {
	b := jsBroker(t)
	nc, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "pedidos-api", func(o *ConnectOptions) { o.TenantID = "" })
	suscribe(t, bus, rechaza)
	casos := []struct {
		clase DataClassification
		ttl   string
	}{{ClassificationInternal, ""}, {ClassificationConfidential, "604800"}, {ClassificationRestricted, "86400"}}
	for i, c := range casos {
		publica(t, bus, 1, WithClassification(c.clase))
		esperaHasta(t, 10*time.Second, "la copia en la DLQ", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == uint64(i+1) })
		for _, stream := range []string{"EVT_PEDIDOS", "DLQ_PEDIDOS"} {
			if got := cabecera(t, js, stream, uint64(i+1), "Nats-TTL"); got != c.ttl {
				t.Errorf("%s en %s: Nats-TTL = %q, se esperaba %q", c.clase, stream, got, c.ttl)
			}
		}
	}
	// POISON: la clasificación que declare su cuerpo, y `confidential` si no se puede leer.
	for i, c := range []struct{ cuerpo, ttl string }{
		{"no es json", "604800"},
		{`{"dataclassification":"restricted"}`, "86400"},
		{`{"dataclassification":"internal"}`, ""},
	} {
		if err := nc.Publish(subjPedido, []byte(c.cuerpo)); err != nil {
			t.Fatal(err)
		}
		seq := uint64(len(casos) + i + 1)
		esperaHasta(t, 10*time.Second, "el POISON en la DLQ", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == seq })
		if got := cabecera(t, js, "DLQ_PEDIDOS", seq, "Nats-TTL"); got != c.ttl {
			t.Errorf("POISON %s: Nats-TTL = %q, se esperaba %q", c.cuerpo, got, c.ttl)
		}
	}
}

func TestB_UnStreamSinAllowMsgTTLEsNotProvisionedYNoSePublica(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "EVT_PEDIDOS", Subjects: []string{"pedidos.>"}}); err != nil {
		t.Fatal(err)
	}
	bus, _ := conecta(t, b.URL, "pedidos-api", nil)
	_, err := bus.Publish(context.Background(), subjPedido, pedido(1), WithClassification(ClassificationConfidential))
	var np *NotProvisionedError
	if !errors.As(err, &np) || !strings.Contains(err.Error(), "flux provision") {
		t.Fatalf("err = %v, se esperaba NOT_PROVISIONED", err)
	}
	if n := mensajes(t, js, "EVT_PEDIDOS"); n != 0 {
		t.Fatalf("se publicaron %d mensajes sin caducidad", n)
	}
}

func TestB_ElEstadoNoCaduca(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	bus, _ := conecta(t, b.URL, "clientes-api", nil)
	if _, err := bus.State().Put(context.Background(), contratoCli, "cli-1", map[string]any{"aggregateVersion": 1},
		WithStateClassification(ClassificationConfidential)); err != nil {
		t.Fatal(err)
	}
	if got := cabecera(t, js, "STATE_CLIENTES", 1, "Nats-TTL"); got != "" {
		t.Errorf("Nats-TTL = %q en estado", got)
	}
}

// ─── C. La DLQ no pierde nada ────────────────────────────────────────────────

func info(t *testing.T, js jetstream.JetStream, stream, durable string) *jetstream.ConsumerInfo {
	t.Helper()
	c, err := js.Consumer(context.Background(), stream, durable)
	if err != nil {
		t.Fatal(err)
	}
	return c.CachedInfo()
}

func guardado(t *testing.T, js jetstream.JetStream, stream string, seq uint64) Event {
	t.Helper()
	s, err := js.Stream(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.GetMsg(context.Background(), seq)
	if err != nil {
		t.Fatal(err)
	}
	e, err := ParseEvent(m.Data)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

const durablePedidos = "facturacion-api__pedidos_pedido_v1_creado__acme"

func TestC_EnLaUltimaEntregaSeInsisteHastaGuardarlo(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, log := conecta(t, b.URL, "facturacion-api", nil)
	bus.tune = tuning{maxDeliver: 1, dlqBudget: 300 * time.Millisecond}
	var dlq atomic.Int32
	bus.opts.OnDLQ = func(DLQEventInfo) { dlq.Add(1) }
	suscribe(t, bus, rechaza)
	if err := js.DeleteStream(context.Background(), "DLQ_PEDIDOS"); err != nil {
		t.Fatal(err)
	}
	publica(t, bus, 1)
	esperaHasta(t, 10*time.Second, "el aviso", func() bool { return log.Contains("Es la ÚLTIMA entrega") })
	time.Sleep(time.Second)
	if log.Contains("se reentregará") || info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending != 1 {
		t.Fatalf("se soltó el mensaje sin guardarlo:\n%s", log.text())
	}
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "DLQ_PEDIDOS", Subjects: []string{"dlq.pedidos.>"}}); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 15*time.Second, "guardado y confirmado", func() bool {
		return dlq.Load() == 1 && mensajes(t, js, "DLQ_PEDIDOS") == 1 && info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending == 0
	})
}

func TestC_SiQuedanEntregasSeSueltaYAlPararSeDiceLaVerdad(t *testing.T) {
	for _, ultima := range []bool{false, true} {
		t.Run(fmt.Sprintf("ultima=%v", ultima), func(t *testing.T) {
			b := jsBroker(t)
			_, js := opsJS(t, b.URL)
			bus, log := conecta(t, b.URL, "facturacion-api", nil)
			bus.tune = tuning{dlqBudget: 300 * time.Millisecond}
			if ultima {
				bus.tune.maxDeliver = 1
			}
			sub := suscribe(t, bus, rechaza)
			if err := js.DeleteStream(context.Background(), "DLQ_PEDIDOS"); err != nil {
				t.Fatal(err)
			}
			publica(t, bus, 1)
			if ultima {
				esperaHasta(t, 10*time.Second, "insiste", func() bool { return log.Contains("se sigue intentando") })
				sub.Unsubscribe()
				esperaHasta(t, 10*time.Second, "se rinde al parar", func() bool { return log.Contains("flux dlq rescue") })
			} else {
				esperaHasta(t, 10*time.Second, "se rinde", func() bool { return log.Contains("se reentregará") })
			}
			if n := info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending; n != 1 {
				t.Fatalf("num_ack_pending = %d: sin DLQ no hay term()", n)
			}
		})
	}
}

// rotas entra en pánico en todos los métodos, también en los opcionales de `state`.
type rotas struct{ MetricsSink }

func (rotas) StateWrite(string, string) { panic("métricas rotas") }

func TestC_ElCodigoDelUsuarioQueFallaNoDecideQuePasaConElEvento(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	bus, log := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) {
		o.Metrics = rotas{} // la interfaz embebida es nil: cualquier métrica entra en pánico
		o.OnPoison = func(PoisonInfo) { panic("aviso roto") }
		o.OnDLQ = func(DLQEventInfo) { panic("aviso roto") }
		o.Classifier.UnknownErrorPolicy = UnknownPermanent
		o.Classifier.Rules = []Rule{func(err error) (Classification, bool) { panic("regla rota") }}
	})
	dueno, _ := conecta(t, b.URL, "crm-api", func(o *ConnectOptions) { o.Metrics = rotas{} })
	pon(t, dueno, "cli-1")
	var mu sync.Mutex
	veces := map[string]int{}
	suscribe(t, bus, func(_ context.Context, e Event, _ Delivery) error {
		var d struct{ Caso string }
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		veces[d.Caso]++
		switch {
		case d.Caso == "permanente":
			return NewPermanentError("no")
		case d.Caso == "desconocido":
			return errors.New("sin código")
		case d.Caso == "reintento" && veces[d.Caso] == 1:
			return NewRetryableError("ocupado", WithRetryAfter(500*time.Millisecond))
		}
		return nil
	})
	observa(t, bus, func(context.Context, StateEntry, StateDelivery) error { return NewPermanentError("no") })
	for _, caso := range []string{"bien", "permanente", "desconocido", "reintento"} {
		if _, err := bus.Publish(context.Background(), subjPedido, map[string]any{"caso": caso}); err != nil {
			t.Fatalf("una métrica rota no hace fallar a Publish: %v", err)
		}
	}
	if _, err := js.Publish(context.Background(), subjPedido, []byte("esto no es un evento")); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 10*time.Second, "los tres en la DLQ, el de estado y el reintento", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return mensajes(t, js, "DLQ_PEDIDOS") == 3 && mensajes(t, js, "DLQ_CLIENTES") == 1 && veces["reintento"] == 2
	})
	esperaHasta(t, 5*time.Second, "nada sin confirmar", func() bool { return info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending == 0 })
	mu.Lock()
	defer mu.Unlock()
	if want := map[string]int{"bien": 1, "permanente": 1, "desconocido": 1, "reintento": 2}; !reflect.DeepEqual(veces, want) {
		t.Fatalf("ejecuciones = %v", veces)
	}
	if !log.Contains("OnPoison entró en pánico") {
		t.Fatalf("no se dice en el log:\n%s", log.text())
	}
}

func TestC_UnReplayQueVuelveAFallarDejaSuSegundaEntrada(t *testing.T) {
	b := jsBroker(t)
	nc, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	suscribe(t, bus, rechaza)
	publica(t, bus, 1)
	esperaHasta(t, 10*time.Second, "la primera", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == 1 })
	s, _ := js.Stream(context.Background(), "EVT_PEDIDOS")
	orig, err := s.GetMsg(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Publish(subjPedido, orig.Data); err != nil { // el replay: mismo `id`, otra secuencia
		t.Fatal(err)
	}
	esperaHasta(t, 10*time.Second, "la segunda", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == 2 })
}

func TestC_ElTamanoMaximoYLoQueNoCabeEnLaDLQ(t *testing.T) {
	b := jsBroker(t)
	nc, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	_, err := bus.Publish(context.Background(), subjPedido, map[string]any{"blob": strings.Repeat("x", MaxEventBytes)})
	var ee *EnvelopeError
	if !errors.As(err, &ee) {
		t.Fatalf("err = %v, se esperaba el rechazo por tamaño", err)
	}
	// Uno ajeno de casi 1 MiB: con las extensiones dlq* ya no cabe.
	chico, err := bus.Publish(context.Background(), subjPedido, map[string]any{"blob": ""})
	if err != nil {
		t.Fatal(err)
	}
	suscribe(t, bus, rechaza)
	esperaHasta(t, 10*time.Second, "el primero", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == 1 })
	base, _ := Serialize(chico)
	grande := chico
	grande.ID = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e10"
	grande.Data = []byte(`{"blob":"` + strings.Repeat("x", MaxMessageBytes-len(base)-100) + `"}`)
	bytes, err := Serialize(grande)
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Publish(subjPedido, bytes); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 15*time.Second, "la referencia en la DLQ", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == 2 })
	want := fmt.Sprintf(`{"omitido":"data","stream":"EVT_PEDIDOS","seq":2,"bytes":%d}`, len(grande.Data))
	if got := string(guardado(t, js, "DLQ_PEDIDOS", 2).Data); got != want {
		t.Errorf("data = %s, se esperaba %s", got, want)
	}

	// Una copia de 1 MiB justo tampoco cabe: el broker cuenta también las cabeceras (A-278).
	enDLQ := guardado(t, js, "DLQ_PEDIDOS", 2)
	enDLQ.ID, enDLQ.Data = "01924f91-5d0b-7c1a-8e22-9a4b3c2d1e11", []byte(`{"blob":""}`)
	copia, _ := Serialize(enDLQ)
	justo := grande
	justo.ID = enDLQ.ID
	justo.Data = []byte(`{"blob":"` + strings.Repeat("x", MaxMessageBytes-len(copia)) + `"}`)
	if bytes, err = Serialize(justo); err != nil {
		t.Fatal(err)
	}
	if err := nc.Publish(subjPedido, bytes); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 15*time.Second, "la copia que roza el límite", func() bool { return mensajes(t, js, "DLQ_PEDIDOS") == 3 })
	if got := string(guardado(t, js, "DLQ_PEDIDOS", 3).Data); !strings.Contains(got, "omitido") {
		t.Errorf("data = %.60s…, se esperaba la referencia", got)
	}
}

// ─── D. Pedir solo lo que cabe ───────────────────────────────────────────────

func TestD_ElTamanoDelLote(t *testing.T) {
	p := protocolJSON(t)["consumer"].(map[string]any)["pull"].(map[string]any)
	if float64(pullMaxBatch) != p["maxBatch"] || float64(pullInitialBatch) != p["initialBatch"] ||
		float64(pullTargetBatch.Milliseconds()) != p["targetBatchMs"] {
		t.Errorf("constantes distintas de protocol.json: %v", p)
	}
	for _, c := range []struct {
		avg   time.Duration
		known bool
		want  int
	}{{0, false, 1}, {0, true, 100}, {time.Microsecond, true, 100}, {100 * time.Millisecond, true, 10}, {800 * time.Millisecond, true, 1}, {20 * time.Second, true, 1}} {
		if got := nextBatch(c.avg, c.known); got != c.want {
			t.Errorf("nextBatch(%v, %v) = %d, se esperaba %d", c.avg, c.known, got, c.want)
		}
	}
}

func TestD_UnHandlerLentoNoProvocaReentregas(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	bus.tune = tuning{ackWait: time.Second}
	publica(t, bus, 1) // crea el stream
	publica(t, bus, 11)
	var n, repetidas atomic.Int32
	suscribe(t, bus, func(_ context.Context, _ Event, d Delivery) error {
		n.Add(1)
		if d.Attempt > 1 {
			repetidas.Add(1)
		}
		time.Sleep(300 * time.Millisecond)
		return nil
	})
	time.Sleep(700 * time.Millisecond)
	if p := info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending; p > 3 {
		t.Errorf("num_ack_pending = %d: se pidió más de lo que cabe en 1 s", p)
	}
	esperaHasta(t, 20*time.Second, "12 procesados", func() bool {
		return info(t, js, "EVT_PEDIDOS", durablePedidos).NumPending == 0 && info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending == 0
	})
	if n.Load() != 12 || repetidas.Load() != 0 {
		t.Errorf("%d ejecuciones para 12 eventos, %d reentregas", n.Load(), repetidas.Load())
	}
}

// Un lote ya pedido tras handlers rápidos, y uno que de pronto tarda más que ack_wait.
func TestD_WIPPorTodoLoQueSeTieneEnLaMano(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	bus.tune = tuning{ackWait: time.Second}
	publica(t, bus, 60)
	var n, repetidas atomic.Int32
	suscribe(t, bus, func(_ context.Context, _ Event, d Delivery) error {
		if d.Attempt > 1 {
			repetidas.Add(1)
		}
		if n.Add(1) == 20 {
			time.Sleep(3 * time.Second)
		}
		return nil
	})
	esperaHasta(t, 20*time.Second, "60 procesados", func() bool {
		i := info(t, js, "EVT_PEDIDOS", durablePedidos)
		return i.NumPending == 0 && i.NumAckPending == 0
	})
	if n.Load() != 60 || repetidas.Load() != 0 {
		t.Errorf("%d ejecuciones para 60 eventos, %d reentregas", n.Load(), repetidas.Load())
	}
}

func TestD_UnDurableBorradoSeVuelveAAbrirYSeAvisa(t *testing.T) {
	for _, enReposo := range []bool{true, false} {
		t.Run(fmt.Sprintf("enReposo=%v", enReposo), func(t *testing.T) {
			b := jsBroker(t)
			_, js := opsJS(t, b.URL)
			bus, log := conecta(t, b.URL, "facturacion-api", nil)
			var n atomic.Int32
			suscribe(t, bus, func(context.Context, Event, Delivery) error {
				n.Add(1)
				if !enReposo {
					time.Sleep(500 * time.Millisecond) // el borrado llega sin ninguna petición abierta
				}
				return nil
			})
			cfg := info(t, js, "EVT_PEDIDOS", durablePedidos).Config
			publica(t, bus, 1)
			esperaHasta(t, 10*time.Second, "el primero", func() bool { return n.Load() == 1 })
			if enReposo {
				time.Sleep(200 * time.Millisecond)
			}
			if err := js.DeleteConsumer(context.Background(), "EVT_PEDIDOS", durablePedidos); err != nil {
				t.Fatal(err)
			}
			esperaHasta(t, 20*time.Second, "el aviso", func() bool { return log.Contains("se borró") }) // o el latido (A-285)
			cfg.DeliverPolicy = jetstream.DeliverNewPolicy
			if _, err := js.CreateConsumer(context.Background(), "EVT_PEDIDOS", cfg); err != nil {
				t.Fatal(err)
			}
			esperaHasta(t, 10*time.Second, "reabierto", func() bool { return log.Contains("reabierto") })
			publica(t, bus, 1)
			esperaHasta(t, 10*time.Second, "el segundo", func() bool { return n.Load() == 2 })
		})
	}
}

// Uno recreado con otro filtro entregaría a este handler lo que no pidió: no se reabre, y se dice por qué.
func TestD_UnDurableRecreadoConOtroFiltroNoSeReabre(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, log := conecta(t, b.URL, "facturacion-api", nil)
	var n atomic.Int32
	suscribe(t, bus, cuenta(&n))
	cfg := info(t, js, "EVT_PEDIDOS", durablePedidos).Config
	if err := js.DeleteConsumer(context.Background(), "EVT_PEDIDOS", durablePedidos); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 20*time.Second, "el aviso", func() bool { return log.Contains("se borró") }) // o el latido (A-285)
	cfg.FilterSubject = "pedidos.pedido.v1.cancelado"
	if _, err := js.CreateConsumer(context.Background(), "EVT_PEDIDOS", cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := bus.Publish(context.Background(), cfg.FilterSubject, pedido(1)); err != nil {
		t.Fatal(err)
	}
	esperaHasta(t, 10*time.Second, "la causa en el log", func() bool { return log.Contains("filter_subject") })
	if n.Load() != 0 || log.Contains("reabierto") {
		t.Errorf("se reabrió un durable de otro subject: %d eventos ajenos", n.Load())
	}
}

// ─── E. Publicar dice la verdad ──────────────────────────────────────────────

func codigoReintentable(err error) string {
	var re *RetryableError
	if errors.As(err, &re) {
		return re.Code
	}
	return ""
}

func TestE_SinConexionEsNotConnectedYNoSePublicaDespues(t *testing.T) {
	b := jsBroker(t)
	bus, _ := conecta(t, b.URL, "pedidos-api", nil)
	publica(t, bus, 1)
	b.Stop()
	esperaHasta(t, 10*time.Second, "la caída", func() bool { return !bus.Connected() })
	// Lo que se envía sin mirar la conexión (un ack, un WIP, una petición) tampoco se guarda para después.
	if err := bus.nc.Publish(subjPedido, []byte("{}")); !errors.Is(err, nats.ErrReconnectBufExceeded) {
		t.Errorf("err = %v: la conexión guarda lo que se envía mientras reconecta", err)
	}
	start := time.Now()
	_, err := bus.Publish(context.Background(), subjPedido, pedido(2))
	if codigoReintentable(err) != CodeNotConnected {
		t.Fatalf("err = %v, se esperaba NOT_CONNECTED", err)
	}
	if d := time.Since(start); d < 4*time.Second || d > 8*time.Second {
		t.Errorf("esperó %v, se esperaban 5 s", d)
	}
	b.Start()
	esperaHasta(t, 20*time.Second, "la vuelta", bus.Connected)
	time.Sleep(time.Second)
	_, js := opsJS(t, b.URL)
	if n := mensajes(t, js, "EVT_PEDIDOS"); n != 1 {
		t.Errorf("hay %d mensajes: el publish fallido salió después", n)
	}
}

func TestE_UnaCaidaCortaSeEsperaYSePublica(t *testing.T) {
	b := jsBroker(t)
	bus, _ := conecta(t, b.URL, "pedidos-api", nil)
	bus.tune = tuning{connectWait: 20 * time.Second}
	publica(t, bus, 1)
	b.Stop()
	esperaHasta(t, 10*time.Second, "la caída", func() bool { return !bus.Connected() })
	go func() { time.Sleep(time.Second); b.Start() }()
	publica(t, bus, 1)
	_, js := opsJS(t, b.URL)
	if n := mensajes(t, js, "EVT_PEDIDOS"); n != 2 {
		t.Errorf("hay %d mensajes, se esperaban 2", n)
	}
}

func TestE_UnAcusePerdidoSeRepiteConElMismoId(t *testing.T) {
	b := jsBroker(t)
	px := newProxy(t, b, 0)
	bus, log := conecta(t, px.URL, "pedidos-api", nil)
	publica(t, bus, 1)
	px.cut.Store(true)
	publica(t, bus, 1)
	_, js := opsJS(t, b.URL)
	if n := mensajes(t, js, "EVT_PEDIDOS"); n != 2 {
		t.Errorf("hay %d mensajes, se esperaban 2 (sin duplicar el repetido)", n)
	}
	if px.cut.Load() || !log.Contains("sin acuse") {
		t.Errorf("la prueba no perdió ningún acuse:\n%s", log.text())
	}
}

func TestE_SinAcuseHastaElTopeEsPublishUnknown(t *testing.T) {
	b := jsBroker(t)
	px := newProxy(t, b, 0)
	bus, _ := conecta(t, px.URL, "pedidos-api", nil)
	bus.tune = tuning{repeatMax: 2 * time.Second}
	publica(t, bus, 1)
	px.mute.Store(true)
	_, err := bus.Publish(context.Background(), subjPedido, pedido(2))
	if codigoReintentable(err) != CodePublishUnknown {
		t.Fatalf("err = %v, se esperaba PUBLISH_UNKNOWN", err)
	}
	_, js := opsJS(t, b.URL)
	if n := mensajes(t, js, "EVT_PEDIDOS"); n != 2 {
		t.Errorf("hay %d mensajes", n)
	}
}

func TestE_UnNoDelBrokerEsUnFalloNormal(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "EVT_PEDIDOS", Subjects: []string{"pedidos.>"}, MaxMsgSize: 10}); err != nil {
		t.Fatal(err)
	}
	bus, _ := conecta(t, b.URL, "pedidos-api", nil)
	start := time.Now()
	_, err := bus.Publish(context.Background(), subjPedido, pedido(1))
	if err == nil || codigoReintentable(err) != "" || time.Since(start) > 2*time.Second {
		t.Fatalf("err = %v en %v", err, time.Since(start))
	}
}

func TestE_UnStreamLlenoSeDiceEnElActo(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: "EVT_PEDIDOS", Subjects: []string{"pedidos.>"}, MaxMsgs: 1, Discard: jetstream.DiscardNew}); err != nil {
		t.Fatal(err)
	}
	bus, _ := conecta(t, b.URL, "pedidos-api", nil)
	publica(t, bus, 1)
	start := time.Now()
	_, err := bus.Publish(context.Background(), subjPedido, pedido(2))
	if err == nil || codigoReintentable(err) != "" || time.Since(start) > 2*time.Second {
		t.Fatalf("err = %v en %v", err, time.Since(start))
	}
}

// ─── F. Parar y estado de la conexión ────────────────────────────────────────

func TestF_CloseEsperaAlHandlerYASuAck(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	var empezados, terminados atomic.Int32
	suscribe(t, bus, func(ctx context.Context, _ Event, _ Delivery) error {
		empezados.Add(1)
		time.Sleep(time.Second)
		// Publicar desde el handler sigue funcionando mientras se cierra.
		_, err := bus.Publish(ctx, "facturacion.factura.v1.emitida", map[string]any{"facturaId": "f-1"})
		if err == nil {
			terminados.Add(1)
		}
		return err
	})
	publica(t, bus, 3)
	esperaHasta(t, 10*time.Second, "empieza", func() bool { return empezados.Load() == 1 })
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	if terminados.Load() != 1 || empezados.Load() != 1 {
		t.Fatalf("empezados %d, terminados %d al volver de Close", empezados.Load(), terminados.Load())
	}
	if i := info(t, js, "EVT_PEDIDOS", durablePedidos); i.NumAckPending+int(i.NumPending) != 2 {
		t.Errorf("num_ack_pending %d, num_pending %d: el primero debía quedar confirmado", i.NumAckPending, i.NumPending)
	}
}

// Lo que el broker ya envió y aún viaja también se devuelve: otra copia lo recibe ya, no dentro de 30 s (A-274).
func TestF_CloseDevuelveLoQueAunViaja(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	px := newProxy(t, b, 400*time.Millisecond)
	bus, _ := conecta(t, px.URL, "facturacion-api", nil)
	var primera, segunda atomic.Int32
	suscribe(t, bus, cuenta(&primera))
	publica(t, bus, 1) // ya se sabe lo que tarda el handler: el siguiente lote es de 100
	esperaHasta(t, 10*time.Second, "el primero", func() bool { return primera.Load() == 1 })
	time.Sleep(time.Second)
	for i := 0; i < 10; i++ {
		orig, err := Serialize(eventoDePrueba(t, i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.Publish(context.Background(), subjPedido, orig); err != nil {
			t.Fatal(err)
		}
	}
	esperaHasta(t, 5*time.Second, "enviados", func() bool { return info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending == 10 })
	if primera.Load() != 1 {
		t.Fatal("la prueba no dejó nada en camino")
	}
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	otra, _ := conecta(t, b.URL, "facturacion-api", nil)
	suscribe(t, otra, cuenta(&segunda))
	esperaHasta(t, 5*time.Second, "la otra copia los recibe", func() bool { return primera.Load()-1+segunda.Load() == 10 })
}

func eventoDePrueba(t *testing.T, i int) Event {
	t.Helper()
	id := fmt.Sprintf("01924f91-5d0b-7c1a-8e22-9a4b3c2d1e%02d", i)
	e, err := BuildEvent(BuildEventInput{Subject: subjPedido, Data: pedido(i), ID: id, Source: "/test/pedidos-api",
		ProducerVersion: "1.0.0", DataSchema: "https://schemas.internal/pedidos/pedido/creado/1.0.0.json", TenantID: "acme",
		CorrelationID: id, DataClassification: ClassificationInternal})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestF_ElEstadoDeLaConexionEsElDeAhora(t *testing.T) {
	b := jsBroker(t)
	m := NewInMemoryMetrics()
	bus, log := conecta(t, b.URL, "facturacion-api", func(o *ConnectOptions) { o.Metrics = m })
	var n atomic.Int32
	suscribe(t, bus, cuenta(&n))
	estado := func(v int, conectado bool) {
		t.Helper()
		esperaHasta(t, 10*time.Second, fmt.Sprintf("flux_connection_state %d", v), func() bool {
			return bus.Connected() == conectado && strings.Contains(m.Render(), fmt.Sprintf("flux_connection_state %d\n", v))
		})
	}
	estado(1, true)
	b.Stop()
	estado(2, false)
	esperaHasta(t, 5*time.Second, "el log de la caída", func() bool { return log.Contains("se perdió la conexión") })
	b.Start()
	estado(1, true)
	esperaHasta(t, 5*time.Second, "el log de la vuelta", func() bool { return log.Contains("recuperada") })
	publica(t, bus, 1) // el consumo sigue tras el reinicio
	esperaHasta(t, 20*time.Second, "consume tras la vuelta", func() bool { return n.Load() == 1 })

	// Y Close termina con el broker caído.
	b.Stop()
	estado(2, false)
	start := time.Now()
	if err := bus.Close(); err != nil {
		t.Errorf("Close con el broker caído: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Close tardó %v", d)
	}
	time.Sleep(200 * time.Millisecond)
	estado(0, false)
}

func TestF_CerrarDesdeElHandlerNoSeEsperaASiMismo(t *testing.T) {
	b := jsBroker(t)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	done := make(chan time.Duration, 1)
	suscribe(t, bus, func(context.Context, Event, Delivery) error {
		start := time.Now()
		_ = bus.Close()
		done <- time.Since(start)
		return nil
	})
	publica(t, bus, 1)
	select {
	case d := <-done:
		if d > 5*time.Second {
			t.Errorf("Close desde el handler tardó %v", d)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Close desde el handler no vuelve")
	}
}

func TestF_CloseDevuelveLoPedidoSinEmpezar(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	bus, _ := conecta(t, b.URL, "facturacion-api", nil)
	var primera, segunda atomic.Int32
	suscribe(t, bus, func(context.Context, Event, Delivery) error {
		if primera.Add(1) == 2 {
			time.Sleep(time.Second)
		}
		return nil
	})
	publica(t, bus, 1) // el siguiente lote es de 100
	esperaHasta(t, 10*time.Second, "el primero", func() bool { return primera.Load() == 1 })
	publica(t, bus, 10)
	esperaHasta(t, 5*time.Second, "el segundo en marcha", func() bool {
		return primera.Load() == 2 && info(t, js, "EVT_PEDIDOS", durablePedidos).NumAckPending == 10
	})
	if err := bus.Close(); err != nil {
		t.Fatal(err)
	}
	otra, _ := conecta(t, b.URL, "facturacion-api", nil)
	suscribe(t, otra, cuenta(&segunda))
	esperaHasta(t, 5*time.Second, "los 9 sin empezar", func() bool { return segunda.Load() == 9 })
	if primera.Load() != 2 {
		t.Errorf("la copia que se cerraba empezó %d", primera.Load())
	}
}

// ─── G. Copias de estado y foto completa ─────────────────────────────────────

func pon(t *testing.T, bus *Bus, clave string) {
	t.Helper()
	if _, err := bus.State().Put(context.Background(), contratoCli, clave, map[string]any{"clienteId": clave, "nombre": "n", "aggregateVersion": 1}); err != nil {
		t.Fatal(err)
	}
}

func observa(t *testing.T, bus *Bus, h StateHandler, opts ...StateOption) *StateSubscription {
	t.Helper()
	w, err := bus.State().Watch(context.Background(), contratoCli, h, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestG_CadaCopiaConReplicaRecibeLaFotoEntera(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	dueno, _ := conecta(t, b.URL, "clientes-api", nil)
	for i := 0; i < 6; i++ {
		pon(t, dueno, fmt.Sprintf("cli-%d", i))
	}
	var a, z atomic.Int32
	cuentaEstado := func(n *atomic.Int32) StateHandler {
		return func(context.Context, StateEntry, StateDelivery) error { n.Add(1); return nil }
	}
	copia0, _ := conecta(t, b.URL, "tienda-web", nil)
	copia1, _ := conecta(t, b.URL, "tienda-web", nil)
	w0 := observa(t, copia0, cuentaEstado(&a), WithReplica(0))
	w1 := observa(t, copia1, cuentaEstado(&z), WithReplica(1))
	if w0.Durable != "tienda-web__state_clientes_cliente_v1__acme__R0" || w1.Durable != "tienda-web__state_clientes_cliente_v1__acme__R1" {
		t.Fatalf("durables %q y %q", w0.Durable, w1.Durable)
	}
	esperaHasta(t, 10*time.Second, "6 en cada copia", func() bool { return a.Load() == 6 && z.Load() == 6 })
	for _, n := range []int{-1, 1000} {
		if _, err := copia0.State().Watch(context.Background(), contratoCli, cuentaEstado(&a), WithReplica(n)); err == nil {
			t.Errorf("WithReplica(%d) aceptado", n)
		}
	}
}

func TestG_OnSyncedCuandoLoPendienteLoTieneOtraCopia(t *testing.T) {
	b := jsBroker(t)
	_, js := opsJS(t, b.URL)
	streamDeEstado(t, js)
	dueno, _ := conecta(t, b.URL, "clientes-api", nil)
	pon(t, dueno, "cli-1")
	vieja, _ := conecta(t, b.URL, "tienda-web", nil)
	suelta := make(chan struct{})
	var dentro, listaVieja, listaNueva atomic.Int32
	observa(t, vieja, func(context.Context, StateEntry, StateDelivery) error { dentro.Add(1); <-suelta; return nil },
		WithOnSynced(func() { listaVieja.Add(1) }))
	esperaHasta(t, 10*time.Second, "la vieja trabaja", func() bool { return dentro.Load() == 1 })
	nueva, _ := conecta(t, b.URL, "tienda-web", nil)
	observa(t, nueva, func(context.Context, StateEntry, StateDelivery) error { return nil }, WithOnSynced(func() { listaNueva.Add(1) }))
	time.Sleep(3 * time.Second)
	if listaNueva.Load() != 0 || listaVieja.Load() != 0 {
		t.Fatal("onSynced con un valor aún sin confirmar")
	}
	close(suelta)
	esperaHasta(t, 10*time.Second, "las dos sincronizadas", func() bool { return listaNueva.Load() == 1 && listaVieja.Load() == 1 })
}
