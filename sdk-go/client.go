// Cliente de flux. Nivel de conformidad: L3 (validación de esquema opt-in, `off` por
// defecto; sin activarla el comportamiento es exactamente el de L2).
// Contrato normativo: specification/00-protocol.md §5
//
// Regla de diseño: este fichero NO expone ningún tipo de NATS en su API pública. Si
// lo hiciera, sustituir el broker dejaría de ser un cambio de capa 0-1 y pasaría a
// tocar las aplicaciones — que es exactamente lo que flux existe para evitar
// (00-protocol.md §3). Los tipos de jetstream viven detrás de campos privados.

package flux

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ─── Opciones ────────────────────────────────────────────────────────────────

// ConnectOptions configura la conexión al bus.
type ConnectOptions struct {
	// Servers es "nats://host:4222", o varios separados por coma para HA.
	Servers string

	// Service es el nombre del servicio. Alimenta `source` y los nombres de durable.
	Service string
	// Environment es "produccion", "staging", "dev". Alimenta `source`.
	Environment string
	// Version es el SemVer del servicio. Va en `producerversion`.
	Version string

	// TenantID por defecto de los eventos publicados, y filtro por defecto al consumir.
	// Vacío significa "system".
	TenantID string

	// TenantIsolation gobierna qué pasa al suscribirse sin filtro de tenant
	// — 09-multitenancy.md §3.
	//
	// Con TenantIsolationStrict, Subscribe devuelve *TenantIsolationError si no hay
	// tenant configurado. Un filtro que hay que acordarse de poner es un filtro que
	// alguien olvidará, y el fallo —ver los datos de otro tenant— no produce ningún
	// error: produce un incidente de privacidad que se descubre semanas después.
	//
	// El cero del tipo es TenantIsolationOff, que es el default del protocolo.
	TenantIsolation TenantIsolation

	// Classification por defecto. Vacío significa "internal" — 06-security.md §5.
	Classification DataClassification

	// Signing configura la firma Ed25519. Extensión OPCIONAL — 07-signing.md.
	//
	// Traslada la autenticidad DEL CANAL AL EVENTO: un evento firmado sigue siendo
	// verificable dentro de un fichero, un backup o un correo, donde ya no hay ACL. El
	// cero del struct no firma ni verifica, que es el default del protocolo.
	Signing SigningOptions

	// Metrics es el destino de las métricas. Nil significa NoMetrics{}.
	//
	// Los nombres y las etiquetas los fija el protocolo (08-observability.md), no la
	// aplicación: si cada SDK nombrara a su manera, un panel del ecosistema sería
	// imposible.
	Metrics MetricsSink

	// Schemas es el mapa exacto subject → URI de `dataschema`. Gana sobre SchemaBaseURL.
	Schemas map[string]string
	// SchemaBaseURL es la base para derivar `dataschema` cuando no está en Schemas.
	SchemaBaseURL string

	// Validation activa la validación L3 del payload contra su JSON Schema.
	//
	// Con Mode = ValidationStrict, publicar un payload que viola su contrato falla en el
	// productor en vez de aparecer como un misterio en un consumidor de otro equipo la
	// semana que viene — 00-protocol.md §5. El cero del struct es "off", que es L2.
	Validation ValidationOptions

	// PendingPollInterval es cada cuánto se sondea `num_pending` de cada consumidor.
	//
	// No es un capricho: flux_consumer_pending es la ÚNICA señal que delata a un
	// consumidor cuyo bucle murió, porque la conexión sigue reportándose sana y el
	// healthcheck dice que todo va bien (08-observability.md §4). Pero el dato solo se
	// obtiene preguntándole al servidor, así que hace falta un sondeo.
	//
	// El CERO significa el default (DefaultPendingPoll, 15 s). Para desactivarlo hay que
	// escribir un valor negativo — PendingPollDisabled.
	//
	// ⚠️ Divergencia deliberada con Node y Python, donde `0` desactiva: en Go el cero de
	// un campo es "no lo he puesto" y no se distingue de "ponlo a cero". Si el cero
	// desactivara, la métrica quedaría apagada en todo servicio que no conozca este
	// campo — es decir, justo en los que nadie está vigilando. Es la misma clase de
	// ambigüedad que documenta DLQAttempts en envelope.go.
	PendingPollInterval time.Duration

	// Classifier es la política de clasificación de errores. Ver classify.go.
	Classifier ClassifierOptions

	// Credentials son las credenciales de NATS: UN método (.creds, nkey, token o usuario y contraseña). Ver
	// Credentials y los constructores CredentialsFrom*. Un valor mal formado falla en Connect() con
	// INVALID_CREDENTIALS, antes de abrir ningún socket (04-errors.md §5.3).
	Credentials Credentials

	// TLS es el TLS del listener (06-security.md §2). Nil no pide TLS; &TLSOptions{} lo EXIGE y verifica contra
	// las CA del sistema; con CAFile, contra una CA propia. Un valor mal formado falla en Connect() con
	// INVALID_TLS_OPTIONS. No hay forma de desactivar la verificación.
	TLS *TLSOptions

	// Traceparent extrae el traceparent W3C del contexto. Ver TraceparentFunc.
	Traceparent TraceparentFunc

	// OnPoison se invoca ante un POISON. Es el único caso que debe despertar a
	// alguien: casi siempre significa que un productor está roto — 04-errors.md §1.3.
	OnPoison func(info PoisonInfo)

	// OnDLQ se invoca al enrutar cualquier evento a la DLQ.
	OnDLQ func(info DLQEventInfo)

	// Logger opcional. Nil significa silencio.
	//
	// ⚠️ Con la capacidad `security` CONFIGÚRALO. Un `ack` denegado por la ACL no falla en ningún sitio: es una
	// publicación sin respuesta, el evento se procesa y se reentrega cada ack_wait para siempre, y la única
	// salida es una línea de este logger (06-security.md §3.7). Sin él, no deja rastro en ninguna parte.
	Logger *slog.Logger
}

// PoisonInfo describe un mensaje que no se pudo interpretar.
type PoisonInfo struct {
	Subject string
	Err     error
	// Raw es el cuerpo tal cual llegó. Es lo único que queda para el forense.
	Raw []byte
}

// DLQEventInfo describe un evento enrutado a la DLQ.
type DLQEventInfo struct {
	Subject        string
	Event          Event
	Classification Classification
}

// ─── Opciones de publicación ─────────────────────────────────────────────────

type publishConfig struct {
	externalKey    *string
	aggregateID    string
	tenantID       string
	classification DataClassification
	when           time.Time
	partitionKey   string
}

// PublishOption ajusta una publicación concreta.
type PublishOption func(*publishConfig)

// WithAggregateID fija el ID del agregado. Va al atributo `subject` de CloudEvents,
// NO al subject de NATS — 01-envelope.md §2.1.
func WithAggregateID(id string) PublishOption {
	return func(c *publishConfig) { c.aggregateID = id }
}

// WithExternalKey publica un hecho IMPORTADO de un sistema externo (el aviso de una pasarela de pagos, que el proveedor
// reenvía durante horas): el `id` deja de ser un UUIDv7 nuevo y se DERIVA de `<source>|<clave>` y del instante del hecho,
// de modo que el mismo hecho reenviado da siempre el mismo `id` y los consumidores lo deduplican (01-envelope.md §2.6.1).
// EXIGE WithEventTime: el instante del hecho EXTERNO es lo que hace estable el `id`; con «ahora», cada reenvío tendría el suyo.
func WithExternalKey(key string) PublishOption {
	return func(c *publishConfig) { c.externalKey = &key }
}

// WithTenantID sobrescribe el tenant para esta publicación.
func WithTenantID(id string) PublishOption {
	return func(c *publishConfig) { c.tenantID = id }
}

// WithClassification sobrescribe la clasificación para esta publicación.
func WithClassification(c DataClassification) PublishOption {
	return func(cfg *publishConfig) { cfg.classification = c }
}

// WithEventTime fija el instante en que OCURRIÓ el hecho, si no es "ahora".
// El `time` de CloudEvents no es el de publicación — 01-envelope.md §2.
func WithEventTime(t time.Time) PublishOption {
	return func(c *publishConfig) { c.when = t }
}

// WithPartitionKey sobrescribe la clave de partición, que por defecto es el
// AggregateID — 03-delivery.md §5.
func WithPartitionKey(k string) PublishOption {
	return func(c *publishConfig) { c.partitionKey = k }
}

// ─── Opciones de suscripción ─────────────────────────────────────────────────

type subscribeConfig struct {
	durable       string
	maxAckPending int
	tenantID      string
}

// SubscribeOption ajusta una suscripción.
type SubscribeOption func(*subscribeConfig)

// WithDurable fija un nombre de durable explícito. Por defecto se deriva del
// servicio y el subject con DurableName.
func WithDurable(name string) SubscribeOption {
	return func(c *subscribeConfig) { c.durable = name }
}

// WithMaxAckPending ajusta la ventana de mensajes sin confirmar.
func WithMaxAckPending(n int) SubscribeOption {
	return func(c *subscribeConfig) { c.maxAckPending = n }
}

// WithTenantFilter descarta —con ack— los eventos de otros tenants antes de invocar
// al handler — 06-security.md §4.
func WithTenantFilter(tenantID string) SubscribeOption {
	return func(c *subscribeConfig) { c.tenantID = tenantID }
}

// ─── Handler ─────────────────────────────────────────────────────────────────

// Delivery son los metadatos de ESTA entrega concreta del evento.
//
// Van como tercer parámetro y no dentro del context.Context a propósito: son datos
// que el handler consulta, no contexto que propague, y esconderlos en el ctx los
// haría invisibles en la firma.
type Delivery struct {
	// Attempt es el número de entrega, empezando en 1. Si es > 1, este evento YA se
	// intentó procesar antes: la idempotencia no es opcional — 03-delivery.md §4.
	Attempt int
	// MaxAttempts es DefaultMaxDeliver, el techo del consumidor. Al alcanzarlo, el
	// SDK enruta a la DLQ — antes si la clasificación del error impone un presupuesto
	// menor, cosa que aquí todavía no se sabe porque el handler aún no ha fallado
	// — 04-errors.md §2.1.
	MaxAttempts int
	// Subject es el subject de NATS por el que llegó el evento.
	Subject string
	// Durable es el nombre del consumidor. Aparece como `dlqconsumer` en la DLQ.
	Durable string
}

// Handler procesa un evento.
//
// Devolver nil ACK-ea el evento. Devolver un error lo clasifica según
// ClassifierOptions y produce nak, term o term+alerta.
//
// ⚠️ Divergencia con Node: allí el handler recibe un ctx con un método ack()
// explícito que además es un no-op (devolver del handler ya hace ack). Aquí
// `return nil` ES el ack explícito. El requisito del protocolo —nunca auto-ack— se
// cumple igual: el SDK jamás confirma un mensaje antes de que el handler termine.
//
// El ctx que llega lleva dentro el EventContext del evento entrante; pásalo a
// Publish para que correlationid y traceparent se propaguen solos. Ver context.go.
//
// El handler DEBE ser idempotente. La garantía es at-least-once: los duplicados
// llegan, no son un fallo — 03-delivery.md §1.
type Handler func(ctx context.Context, event Event, d Delivery) error

// Subscription es una suscripción viva.
type Subscription struct {
	// Subject de NATS suscrito.
	Subject string
	// Durable name del consumidor.
	Durable string

	consume jetstream.ConsumeContext
	// stopPoll para el sondeo de num_pending. Nil si el sondeo está desactivado.
	stopPoll chan struct{}
	bus      *Bus
	once     sync.Once
}

// Unsubscribe detiene la entrega. Los mensajes ya en el búfer se descartan y se
// reentregarán: eso es correcto, y es exactamente el caso que cubre la idempotencia.
func (s *Subscription) Unsubscribe() {
	s.once.Do(func() {
		s.consume.Stop()
		if s.stopPoll != nil {
			// Dentro del once: cerrar dos veces un canal es un pánico, y Close() llama a
			// Unsubscribe de todas las suscripciones vivas.
			close(s.stopPoll)
		}
		s.bus.forget(s)
	})
}

// ─── Errores del cliente ─────────────────────────────────────────────────────

// ConfigDifference es un campo en el que el servidor no honró lo solicitado.
type ConfigDifference struct {
	Field     string
	Requested any
	Effective any
}

// ConsumerConfigMismatchError se devuelve cuando el servidor aplicó una
// configuración distinta de la solicitada.
//
// Requisito L2 — 03-delivery.md §2.1. Es la ÚNICA defensa contra la sobrescritura
// silenciosa de ack_wait por backoff[0]: JetStream acepta la petición, no avisa, y
// devuelve otra cosa. Sin esta comprobación un handler de más de un segundo se
// ejecuta en concurrencia consigo mismo bajo carga y nada lo indica.
type ConsumerConfigMismatchError struct {
	Durable     string
	Differences []ConfigDifference
}

func (e *ConsumerConfigMismatchError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "el servidor devolvió una configuración distinta de la solicitada para %q:\n", e.Durable)
	for _, d := range e.Differences {
		fmt.Fprintf(&b, "  %s: solicitado %v, efectivo %v\n", d.Field, d.Requested, d.Effective)
	}
	b.WriteString("JetStream sobrescribe algunos campos en silencio (03-delivery.md §2.1). " +
		"Si el campo es ack_wait, comprueba que backoff[0] valga exactamente lo mismo.")
	return b.String()
}

// ─── Bus ─────────────────────────────────────────────────────────────────────

// Bus es el cliente de flux: publica y consume eventos.
//
// Es seguro usarlo desde varios goroutines.
type Bus struct {
	nc   *nats.Conn
	js   jetstream.JetStream
	opts ConnectOptions

	classify Classifier
	source   string

	// Se construyen UNA vez en Connect y no por evento: parsear un PEM en la ruta
	// caliente sería tirar el throughput por comodidad de escritura.
	signer   *Signer
	verifier *Verifier
	// validate es nil en modo off: un servicio en L2 no compila ningún esquema.
	validate *schemaValidator
	metrics  MetricsSink
	labels   *tenantLabels // el mismo sumidero que metrics

	// denials reparte las denegaciones de permisos que `nats.go` solo entrega de forma asíncrona. Ver denials.go.
	denials *denialHub

	state *State
	rpc   *rpcClient

	mu            sync.Mutex
	subscriptions map[*Subscription]struct{}
	ensured       map[string]struct{}
}

// Connect abre la conexión al bus.
//
// Espera a un broker que aún no ha arrancado —un servicio que arranca antes que NATS es lo normal en un
// compose— con la misma espera con jitter que la reconexión, pero FALLA DE INMEDIATO ante lo que esperar no
// arregla (03-delivery.md §6.1): credenciales rechazadas o un TLS que no encaja (CONNECTION_REJECTED), y
// opciones mal formadas (INVALID_CREDENTIALS, INVALID_TLS_OPTIONS, antes de abrir ningún socket). El bucle es
// de este SDK y no de la librería: `RetryOnFailedConnect` de nats.go devuelve una conexión «viva», sin error,
// ante esos fallos, y el servicio queda arrancado y mudo (ver security.go).
//
// Una vez conectado, reconecta indefinidamente con backoff y JITTER: sin jitter, mil servicios reconectan en
// el mismo milisegundo y tiran el cluster que acaba de levantarse — 03-delivery.md §6.
//
// El ctx gobierna la ESPERA al broker: si se cancela o vence antes de conectar, Connect devuelve su error.
func Connect(ctx context.Context, opts ConnectOptions) (*Bus, error) {
	if opts.Service == "" || opts.Environment == "" || opts.Version == "" {
		return nil, errors.New("flux: Service, Environment y Version son obligatorios: " +
			"alimentan `source` y `producerversion`, que son atributos obligatorios del envelope")
	}
	inboxPrefix, err := inboxPrefixFor(opts.Service)
	if err != nil {
		return nil, err
	}

	// Todo lo que se puede comprobar sin red se comprueba AQUÍ, ANTES de dialar: una opción mal formada debe
	// fallar con su nombre y no degradarse a «sin credenciales» o a «sin TLS».
	authOpts, err := authOptions(opts.Credentials)
	if err != nil {
		return nil, err
	}
	tlsOpts, err := tlsOptions(opts.TLS)
	if err != nil {
		return nil, err
	}

	// Las claves se validan ANTES de abrir la conexión: una clave mal formada es un
	// fallo de configuración y debe romper el arranque, no la primera publicación.
	signer, err := NewSigner(opts.Signing)
	if err != nil {
		return nil, err
	}
	if signer != nil && SigningKeyService(signer.KeyID()) != opts.Service {
		return nil, &SigningKeyError{Message: fmt.Sprintf(
			"Signing.KeyID = %q no es una clave de este servicio: DEBE ser %q. Quien verifica "+
				"rechaza un evento firmado con la clave de otro (07-signing.md §5.2)",
			signer.KeyID(), opts.Service+"-<n>")}
	}
	verifier, err := NewVerifier(opts.Signing, opts.Logger)
	if err != nil {
		return nil, err
	}

	// Y por lo mismo los esquemas: compilarlos por evento sería tirar el throughput, y un
	// bundle ausente o un esquema roto deben romper el ARRANQUE — 00-protocol.md §5.
	validate, err := newSchemaValidator(opts.Validation, opts.Logger)
	if err != nil {
		return nil, err
	}

	metrics := opts.Metrics
	if metrics == nil {
		metrics = NoMetrics{}
	}
	labels := newTenantLabels(metrics)
	metrics = labels
	denials := newDenialHub(opts.Service, opts.Logger)

	const reconnectWait = 1 * time.Second
	natsOpts := []nats.Option{
		nats.Name(opts.Service + "@" + opts.Environment),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(reconnectWait),
		nats.ReconnectJitter(500*time.Millisecond, 1*time.Second),
		// Inbox PRIVADO, siempre y no configurable: ver inboxPrefixFor. Rige también las peticiones de la
		// API de JetStream y las entregas del pull.
		nats.CustomInboxPrefix(inboxPrefix),
		// NO se usa RetryOnFailedConnect: devuelve una conexión sin error ante una credencial rechazada, una CA
		// que no firmó el certificado, un host fuera de los SAN, TLS exigido sin TLS y un mTLS sin certificado
		// (medido). El bucle de la primera conexión es el de connectWhenAvailable. Lo que viene DESPUÉS de
		// conectar, las reconexiones, sí es de la librería (MaxReconnects(-1)).
		nats.RetryOnFailedConnect(false),
		// Las denegaciones de permisos: la librería solo las entrega aquí (ver denials.go).
		nats.ErrorHandler(denials.handle),

		// flux_connection_state: 1 conectado, 0 desconectado, 2 reconectando
		// — 08-observability.md §2.1. Sin estos callbacks el gauge valdría 1 hasta
		// Close() y no diría nada, que es peor que no publicarlo.
		nats.DisconnectErrHandler(func(*nats.Conn, error) {
			// Con MaxReconnects(-1) una caída SIEMPRE es "reconectando".
			metrics.ConnectionState(StateReconnecting)
		}),
		nats.ReconnectHandler(func(*nats.Conn) { metrics.ConnectionState(StateConnected) }),
		nats.ClosedHandler(func(*nats.Conn) { metrics.ConnectionState(StateDisconnected) }),
	}
	natsOpts = append(natsOpts, authOpts...)
	natsOpts = append(natsOpts, tlsOpts...)

	nc, err := connectWhenAvailable(ctx, opts.Servers, natsOpts, reconnectWait, 500*time.Millisecond)
	if err != nil {
		return nil, err
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("flux: no se pudo inicializar JetStream: %w", err)
	}

	metrics.ConnectionState(StateConnected)
	b := &Bus{
		nc:            nc,
		js:            js,
		opts:          opts,
		classify:      NewClassifier(opts.Classifier),
		source:        SourceURI(opts.Environment, opts.Service),
		signer:        signer,
		verifier:      verifier,
		validate:      validate,
		metrics:       metrics,
		labels:        labels,
		denials:       denials,
		subscriptions: make(map[*Subscription]struct{}),
		ensured:       make(map[string]struct{}),
	}
	b.state = newState(b)
	b.rpc = newRPCClient(b)
	return b, nil
}

// connectWhenAvailable espera a que el broker esté disponible pero NO espera lo que no va a cambiar.
func connectWhenAvailable(ctx context.Context, servers string, opts []nats.Option, wait, jitter time.Duration) (*nats.Conn, error) {
	var ultimo error
	for {
		nc, err := nats.Connect(servers, opts...)
		if err == nil {
			return nc, nil
		}
		if rechazo := permanentConnectError(err, servers); rechazo != nil {
			return nil, rechazo
		}
		if !esTransitorio(err) {
			// Ni el broker que aún no está ni un rechazo que reconozcamos: un bucle sobre un error que no cambia
			// es justo el servicio mudo que esta capa existe para evitar.
			return nil, fmt.Errorf("flux: no se pudo conectar a %q: %w", servers, err)
		}
		ultimo = err
		// Con jitter: mil servicios que esperan a un NATS que arranca no deben llamar a la vez — 03-delivery.md §6.
		espera := wait + time.Duration(rand.Int63n(int64(jitter)+1))
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("flux: no se pudo conectar a %q antes de que terminara el contexto (%v): %w",
				servers, ultimo, ctx.Err())
		case <-time.After(espera):
		}
	}
}

// Connected informa si la conexión sigue viva. Expuesto para el healthcheck que
// exige 03-delivery.md §6.
func (b *Bus) Connected() bool {
	return b.nc != nil && !b.nc.IsClosed()
}

// Close detiene a quien responde, detiene las suscripciones y drena la conexión.
//
// Primero los `Respond`: dejar de escuchar, esperar a lo que está en vuelo y SOLO entonces cerrar. Un
// `nc.Drain()` de la conexión con un handler en vuelo pierde su respuesta: la publicación devuelve
// `connection closed` y quien llamó solo ve un timeout (medido con nats.go: 3 de 3 respuestas perdidas;
// con `Drain` por suscripción, 3 de 3 llegaron — A-83).
func (b *Bus) Close() error {
	b.rpc.stopAll(context.Background())

	b.mu.Lock()
	subs := make([]*Subscription, 0, len(b.subscriptions))
	for s := range b.subscriptions {
		subs = append(subs, s)
	}
	b.mu.Unlock()

	for _, s := range subs {
		s.Unsubscribe()
	}
	b.state.stopAll()
	b.metrics.ConnectionState(StateDisconnected)
	// Drain y no Close: los acks pendientes no se pierden en silencio.
	return b.nc.Drain()
}

func (b *Bus) forget(s *Subscription) {
	b.mu.Lock()
	delete(b.subscriptions, s)
	b.mu.Unlock()
	if b.labels != nil {
		b.labels.forget(s.Durable)
	}
}

// ─── publish ─────────────────────────────────────────────────────────────────

// Publish construye el envelope y publica el evento.
//
// El desarrollador solo escribe subject, data y opcionalmente AggregateID. Todo lo
// demás —id, source, time, specversion, type, dataschema, correlationid,
// causationid, producerversion, traceparent— lo rellena el SDK. Si tu código asigna
// alguno de esos a mano, está mal — 01-envelope.md §5.
//
// El ctx debe ser el que llegó al handler cuando se publica desde dentro de uno: es
// lo que propaga correlationid, causationid y traceparent. Ver context.go.
func (b *Bus) Publish(ctx context.Context, subject string, data any, opts ...PublishOption) (Event, error) {
	parsed, err := ParseSubject(subject) // falla temprano y con un mensaje útil
	if err != nil {
		return Event{}, err
	}

	var cfg publishConfig
	for _, o := range opts {
		o(&cfg)
	}

	if err := b.ensureStream(ctx, parsed.Domain); err != nil {
		return Event{}, err
	}

	schema, err := b.schemaFor(subject, parsed)
	if err != nil {
		return Event{}, err
	}

	// UUIDv7: monotónico en el tiempo, así que ordenar por `id` dentro de un mismo
	// `source` equivale a ordenar por instante de generación — útil al reconstruir
	// historiales desde la DLQ (01-envelope.md §2.2).
	var eventID string
	if cfg.externalKey != nil {
		// Un hecho importado de un sistema externo tiene un `id` DETERMINISTA (01-envelope.md §2.6.1).
		if cfg.when.IsZero() {
			return Event{}, &EnvelopeError{Message: "WithExternalKey exige WithEventTime: el instante del hecho EXTERNO, que es lo que " +
				"hace estable el `id`. Con «ahora» cada reenvío del proveedor tendría su propio `id` y nadie podría deduplicarlo " +
				"(01-envelope.md §2.6.1). Si el proveedor no da un instante, no hay `id` determinista: omite WithExternalKey y " +
				"deduplica por una clave de negocio de `data`"}
		}
		if eventID, err = ExternalEventID(b.source, *cfg.externalKey, cfg.when); err != nil {
			return Event{}, err
		}
	} else {
		id, err := uuid.NewV7()
		if err != nil {
			return Event{}, fmt.Errorf("flux: no se pudo generar el UUIDv7 del evento: %w", err)
		}
		eventID = id.String()
	}

	inherited, hasContext := EventContextFrom(ctx)

	in := BuildEventInput{
		Subject:         subject,
		Data:            data,
		ID:              eventID,
		Source:          b.source,
		ProducerVersion: b.opts.Version,
		DataSchema:      schema,
		Time:            cfg.when,
		AggregateID:     cfg.aggregateID,
		PartitionKey:    cfg.partitionKey,
	}

	// El contexto heredado gana sobre el default de la conexión: un evento derivado
	// pertenece al tenant del evento que lo causó, no al del servicio.
	switch {
	case cfg.tenantID != "":
		in.TenantID = cfg.tenantID
	case hasContext && inherited.TenantID != "":
		in.TenantID = inherited.TenantID
	case b.opts.TenantID != "":
		in.TenantID = b.opts.TenantID
	default:
		in.TenantID = "system"
	}

	switch {
	case cfg.classification != "":
		in.DataClassification = cfg.classification
	case b.opts.Classification != "":
		in.DataClassification = b.opts.Classification
	default:
		in.DataClassification = ClassificationInternal
	}

	// Si el evento no nace de otro, correlationid se inicializa con su propio id
	// — 01-envelope.md §3.1.
	if hasContext && inherited.CorrelationID != "" {
		in.CorrelationID = inherited.CorrelationID
		in.CausationID = inherited.CausationID
	} else {
		in.CorrelationID = eventID
	}

	if hasContext && inherited.TraceParent != "" {
		in.TraceParent = inherited.TraceParent
		in.TraceState = inherited.TraceState
	} else if b.opts.Traceparent != nil {
		in.TraceParent = b.opts.Traceparent(ctx)
	}

	event, err := BuildEvent(in)
	if err != nil {
		return Event{}, err
	}

	// L3: validar ANTES de publicar. Un payload que viola su contrato debe fallar aquí,
	// en el servicio que lo generó, y no aparecer como un misterio en un consumidor de
	// otro equipo la semana que viene — 00-protocol.md §5.
	if b.validate != nil {
		if err := b.validate.check(event, subject); err != nil {
			b.metrics.EventPublished(subject, PublishInvalidSchema)
			return Event{}, err
		}
	}

	// Firmar es LO ÚLTIMO antes de serializar: la firma cubre el envelope completo, así
	// que cualquier atributo añadido después la invalidaría — 07-signing.md §5.
	if b.signer != nil {
		if event, err = b.signer.Sign(event); err != nil {
			return Event{}, err
		}
	}

	payload, err := Serialize(event)
	if err != nil {
		return Event{}, err
	}

	// WithMsgID pone la cabecera Nats-Msg-Id. Deduplica reintentos de PUBLICACIÓN
	// dentro de duplicate_window: un publish que no recibe el ACK del broker por un
	// corte de red y se reintenta no deja dos copias en el stream.
	//
	// NO deduplica reentregas de consumo. Un nak reentrega el mismo mensaje con el
	// mismo Nats-Msg-Id y eso es correcto y deseado. Nunca sustituye a la
	// idempotencia del consumidor — 03-delivery.md §3.
	//
	// Bajo `guard`: un publish a un subject que la ACL no concede no devuelve error —el servidor descarta el
	// mensaje y avisa aparte—, y esperaría el timeout de la API sin decir nada (06-security.md §3.7).
	gctx, done := b.guard(ctx, subject)
	_, err = b.js.PublishMsg(gctx, eventMsg(subject, payload, event.DataClassification), jetstream.WithMsgID(event.ID))
	done()
	if err != nil {
		b.metrics.EventPublished(subject, PublishError)
		if np := b.ttlNotProvisioned(err, StreamName(parsed.Domain), event.DataClassification); np != nil {
			return Event{}, np
		}
		if pd := deniedCause(gctx); pd != nil {
			return Event{}, pd
		}
		return Event{}, fmt.Errorf("flux: fallo al publicar en %q: %w", subject, err)
	}
	b.metrics.EventPublished(subject, PublishOK)
	return event, nil
}

// schemaFor resuelve la URI de `dataschema` del subject.
func (b *Bus) schemaFor(subject string, p ParsedSubject) (string, error) {
	if s, ok := b.opts.Schemas[subject]; ok && s != "" {
		return s, nil
	}
	// El bundle L3 conoce el MINOR real de cada subject: dentro de un mayor todo es
	// BACKWARD-compatible, así que el más alto acepta lo que aceptan los anteriores
	// — 05-compatibility.md §2.
	if s := SchemaURIFor(b.opts.Validation.Bundle, subject); s != "" {
		return s, nil
	}
	if b.opts.SchemaBaseURL == "" {
		return "", fmt.Errorf(
			"flux: no hay dataschema para %q. Declara Schemas[%q], SchemaBaseURL, o pasa un "+
				"bundle en Validation.Bundle (ConnectOptions)",
			subject, subject)
	}
	// Sin bundle ni mapa explícito solo se puede asumir el .0.0 del mayor. Es suficiente
	// para L2 —el atributo es informativo— pero no para L3.
	return fmt.Sprintf("%s/%s/%s/%s/%d.0.0.json",
		strings.TrimRight(b.opts.SchemaBaseURL, "/"), p.Domain, p.Aggregate, p.Event, p.Major), nil
}

// ─── subscribe ───────────────────────────────────────────────────────────────

// Subscribe crea (o reutiliza) el durable consumer canónico y empieza a entregar.
//
// El ctx solo gobierna la creación del consumidor y de los streams; la entrega
// continúa hasta Unsubscribe o Close.
func (b *Bus) Subscribe(ctx context.Context, subject string, handler Handler, opts ...SubscribeOption) (*Subscription, error) {
	parsed, err := ParseSubject(subject)
	if err != nil {
		return nil, err
	}

	var cfg subscribeConfig
	for _, o := range opts {
		o(&cfg)
	}

	// ANTES de tocar el broker: un error de configuración debe romper el arranque, no
	// dejar a medias un consumidor durable en el servidor — 09-multitenancy.md §3.
	tenantFilter, err := resolveTenantFilter(subject, b.opts.TenantID, cfg.tenantID, b.opts.TenantIsolation)
	if err != nil {
		return nil, err
	}
	cfg.tenantID = tenantFilter

	if err := b.ensureStream(ctx, parsed.Domain); err != nil {
		return nil, err
	}
	if err := b.ensureDLQStream(ctx, parsed.Domain); err != nil {
		return nil, err
	}

	durable := cfg.durable
	if durable == "" {
		// Cada tenant, su consumidor: uno compartido se reparte los eventos.
		if durable, err = DurableNameForTenant(b.opts.Service, subject, tenantFilter); err != nil {
			return nil, err
		}
		label, err := DurableName(b.opts.Service, subject)
		if err != nil {
			return nil, err
		}
		b.labels.set(durable, label)
	}
	maxAckPending := cfg.maxAckPending
	if maxAckPending == 0 {
		maxAckPending = DefaultMaxAckPending
	}

	requested := jetstream.ConsumerConfig{
		Durable:       durable,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		// ack_wait DEBE ser backoff[0]: JetStream lo sobrescribe con ese valor sin
		// avisar. Ver 03-delivery.md §2.1 y CanonicalBackOff.
		AckWait:       DefaultAckWait,
		MaxDeliver:    DefaultMaxDeliver,
		BackOff:       CanonicalBackOff(),
		MaxAckPending: maxAckPending,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	}

	stream := StreamName(parsed.Domain)
	// El durable de un tenant existe solo si el manifiesto lo declara — 04-errors.md §5.
	note := ""
	if tenantFilter != "" && cfg.durable == "" {
		note = fmt.Sprintf(" Esta suscripción filtra por el tenant %q y tiene su propio durable: decláralo en "+
			"\"consumes\": [{ \"subject\": %q, \"tenants\": [%q] }], regenera la ACL y ejecuta `flux provision` "+
			"(06-security.md §3.0).", tenantFilter, subject, tenantFilter)
	}
	// Info ANTES de crear: en producción el consumidor lo aprovisiona `flux provision`, y entonces el SDK no
	// necesita permiso de creación (06-security.md §3.4). Si no existe y crearlo está denegado, es
	// NOT_PROVISIONED y no un timeout. Uno que ya existe no se toca: si es de otro subject, lo rechaza
	// assertConfigHonored (A-262).
	consumer, effective, err := b.ensureConsumer(ctx, stream, requested)
	if err != nil {
		return nil, delTenant(err, note)
	}

	// El servidor no siempre devuelve lo que se le pide. Requisito L2.
	if err := assertConfigHonored(durable, requested, effective); err != nil {
		return nil, err
	}

	// Un pull denegado no da error y deja un consumidor inerte que parece sano: `subscribe()` DEBE fallar
	// (06-security.md §3.7). Antes de arrancar el consumo: si falla, no queda nada abierto.
	if err := b.ensurePullAllowed(ctx, stream, durable); err != nil {
		return nil, delTenant(err, note)
	}

	sub := &Subscription{Subject: subject, Durable: durable, bus: b}

	consumeCtx, err := consumer.Consume(func(msg jetstream.Msg) {
		b.dispatch(msg, subject, durable, handler, cfg)
	})
	if err != nil {
		return nil, fmt.Errorf("flux: no se pudo iniciar el consumo de %q: %w", durable, err)
	}
	sub.consume = consumeCtx

	// Sondeo de num_pending. Sin él, flux_consumer_pending solo se alimenta de los
	// metadatos de los mensajes entregados — y si el bucle muere dejan de llegar
	// mensajes, así que el gauge se queda PLANO en vez de crecer. Un panel mostraría una
	// línea horizontal, indistinguible de "no pasa nada" (08-observability.md §2.3 y §4).
	if every := b.pendingPollInterval(); every > 0 {
		sub.stopPoll = make(chan struct{})
		go pollPending(every, sub.stopPoll,
			func() (uint64, error) {
				// Un ctx con plazo: sin él, un servidor que acepta la conexión pero no
				// responde dejaría el sondeo colgado para siempre y la métrica muda.
				ctx, cancel := context.WithTimeout(context.Background(), every)
				defer cancel()
				info, err := consumer.Info(ctx)
				if err != nil {
					return 0, err
				}
				return info.NumPending, nil
			},
			func(pending uint64) { b.metrics.ConsumerPending(subject, durable, int(pending)) },
			func(err error) {
				// Un fallo del sondeo NO DEBE afectar al consumo: es telemetría.
				b.logf(slog.LevelWarn, "no se pudo sondear num_pending de %s: %v", durable, err)
			})
	}

	b.mu.Lock()
	b.subscriptions[sub] = struct{}{}
	b.mu.Unlock()

	return sub, nil
}

// assertConfigHonored verifica que el servidor aplicó lo solicitado.
//
// Requisito L2 y única defensa contra sobrescrituras silenciosas — 03-delivery.md
// §2.1. Se comprueban solo los campos que el SDK pide explícitamente: el resto lo
// rellena el servidor con sus defaults y compararlos daría falsos positivos.
func assertConfigHonored(durable string, requested, effective jetstream.ConsumerConfig) error {
	var diffs []ConfigDifference

	if effective.AckWait != requested.AckWait {
		diffs = append(diffs, ConfigDifference{"ack_wait", requested.AckWait, effective.AckWait})
	}
	if effective.MaxDeliver != requested.MaxDeliver {
		diffs = append(diffs, ConfigDifference{"max_deliver", requested.MaxDeliver, effective.MaxDeliver})
	}
	if effective.MaxAckPending != requested.MaxAckPending {
		diffs = append(diffs, ConfigDifference{"max_ack_pending", requested.MaxAckPending, effective.MaxAckPending})
	}
	// Ojo al leer esto: en el paquete jetstream AckExplicitPolicy vale 0, o sea que es
	// el cero del tipo. La comprobación no es redundante —detecta que el servidor
	// devuelva AckAll o AckNone— pero sí explica por qué "no fijar AckPolicy" produce
	// por casualidad el valor correcto. El protocolo exige ack explícito siempre.
	if effective.AckPolicy != requested.AckPolicy {
		diffs = append(diffs, ConfigDifference{"ack_policy", requested.AckPolicy, effective.AckPolicy})
	}
	if !equalDurations(requested.BackOff, effective.BackOff) {
		diffs = append(diffs, ConfigDifference{"backoff", requested.BackOff, effective.BackOff})
	}

	// Con otro filtro, el durable entrega el subject de otra suscripción y el propio no llega a nadie (A-262).
	filtro := effective.FilterSubject
	if filtro == "" && len(effective.FilterSubjects) == 1 {
		filtro = effective.FilterSubjects[0]
	}
	if filtro != requested.FilterSubject || len(effective.FilterSubjects) > 1 {
		var efectivo any = filtro
		if len(effective.FilterSubjects) > 1 {
			efectivo = effective.FilterSubjects
		}
		diffs = append(diffs, ConfigDifference{"filter_subject", requested.FilterSubject, efectivo})
	}

	// Invariante del protocolo, no solo del SDK: aunque el servidor haya devuelto lo
	// mismo que se le pidió, ack_wait y backoff[0] tienen que coincidir. Si alguien
	// cambia CanonicalBackOff y olvida DefaultAckWait, esto lo caza aquí y no en
	// producción a las 3 de la mañana.
	if len(effective.BackOff) > 0 && effective.AckWait != effective.BackOff[0] {
		diffs = append(diffs, ConfigDifference{
			"ack_wait == backoff[0]", effective.BackOff[0], effective.AckWait})
	}

	if len(diffs) > 0 {
		return &ConsumerConfigMismatchError{Durable: durable, Differences: diffs}
	}
	return nil
}

func equalDurations(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ─── flux_consumer_pending ───────────────────────────────────────────────────

// pendingPollInterval resuelve el intervalo del sondeo, o <= 0 si no procede.
//
// No procede con un valor negativo —desactivado explícitamente— ni con el sumidero nulo:
// sería una petición cada 15 s por consumidor para tirar el resultado.
func (b *Bus) pendingPollInterval() time.Duration {
	sumidero := bareSink(b.metrics)
	if _, mudo := sumidero.(NoMetrics); mudo || sumidero == nil {
		return 0
	}
	switch {
	case b.opts.PendingPollInterval < 0:
		return 0
	case b.opts.PendingPollInterval == 0:
		return DefaultPendingPoll
	default:
		return b.opts.PendingPollInterval
	}
}

// pollPending sondea num_pending hasta que se cierre stop.
//
// Qué mide con precisión: los mensajes del stream AÚN NO ENTREGADOS a este consumidor.
// Un handler lento NO la hace crecer (sus mensajes ya se entregaron y esperan ack: eso se
// ve en el histograma de duración); un consumidor muerto sí, y sin techo, mientras la
// conexión sigue reportándose sana — 08-observability.md §2.3.
//
// Recibe las tres dependencias como funciones para poder probarse sin broker: el error de
// un sondeo NO puede terminar el bucle, y eso solo se demuestra haciéndolo fallar.
func pollPending(
	every time.Duration,
	stop <-chan struct{},
	fetch func() (uint64, error),
	report func(uint64),
	onErr func(error),
) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			pending, err := fetch()
			if err != nil {
				// Se registra y se vuelve a intentar en el siguiente ciclo. Si un error
				// terminara el bucle, la métrica se apagaría para siempre tras un hipo
				// del broker — y nadie se enteraría, porque el consumidor seguiría
				// consumiendo.
				onErr(err)
				continue
			}
			report(pending)
		}
	}
}

// ─── despacho ────────────────────────────────────────────────────────────────

func (b *Bus) dispatch(msg jetstream.Msg, subject, durable string, handler Handler, cfg subscribeConfig) {
	attempt := 1
	if md, err := msg.Metadata(); err == nil {
		if md.NumDelivered > 0 {
			attempt = int(md.NumDelivered)
		}
		// Los metadatos traen NumPending gratis en cada entrega: más fresco que el sondeo
		// y sin coste. Pero NO lo sustituye — si el bucle muere dejan de llegar mensajes
		// y el gauge se quedaría plano en su último valor en vez de crecer, que es
		// exactamente lo contrario de la señal que hace falta (08-observability.md §2.3).
		// Por eso el SDK usa las dos fuentes.
		b.metrics.ConsumerPending(subject, durable, int(md.NumPending))
	}

	// POISON se detecta ANTES del handler: el mensaje no es interpretable, así que el
	// handler nunca llega a verlo — 04-errors.md §1.3.
	event, err := ParseEvent(msg.Data())
	if err != nil {
		b.handlePoison(subject, durable, msg, err)
		return
	}

	// Filtrar ANTES del handler: un evento de otro tenant no es un fallo, no es para
	// nosotros. Se confirma y se descarta — 09-multitenancy.md §3.
	if cfg.tenantID != "" && event.TenantID != cfg.tenantID {
		_ = msg.Ack()
		return
	}

	// WIP mientras el handler vive: resetea el temporizador de reentrega en el
	// servidor y evita que el mismo evento se ejecute en concurrencia consigo mismo.
	// Cada ack_wait/2 para que un ciclo perdido no agote el plazo — 03-delivery.md §2.1.
	stopWIP := make(chan struct{})
	go func() {
		ticker := time.NewTicker(DefaultAckWait / 2)
		defer ticker.Stop()
		for {
			select {
			case <-stopWIP:
				return
			case <-ticker.C:
				// Un error aquí significa que el mensaje ya está resuelto.
				_ = msg.InProgress()
			}
		}
	}()
	defer close(stopWIP)

	// El contexto del evento entrante se inyecta aquí. En Node esto lo hace
	// AsyncLocalStorage de forma implícita; en Go viaja en el ctx y la aplicación
	// DEBE pasarlo a Publish. Ver context.go.
	ctx := WithEventContext(context.Background(), ContextFromEvent(event))

	delivery := Delivery{
		Attempt:     attempt,
		MaxAttempts: DefaultMaxDeliver,
		Subject:     subject,
		Durable:     durable,
	}

	// La firma se comprueba ANTES de invocar al handler: si el evento fue manipulado, su
	// payload puede ser perfectamente válido y aun así no venir del productor que dice
	// — 07-signing.md §5.1. En modo warn se acepta, pero SE CUENTA (§7.1).
	inicio := time.Now()
	avisoFirma, handlerErr := b.verify(event)
	// L3 al consumir: el evento es sintácticamente válido pero incumple su contrato.
	// Reintentarlo dará exactamente el mismo resultado, así que la clasificación correcta
	// es PERMANENT — y la declara el propio error (validation.go), no la política del
	// clasificador. Va DESPUÉS de la firma a propósito: si el evento fue manipulado, su
	// payload puede validar perfectamente y aun así no ser del productor que dice.
	if handlerErr == nil && b.opts.Validation.OnConsume && b.validate != nil {
		handlerErr = b.validate.check(event, subject)
	}
	if handlerErr == nil {
		handlerErr = b.invoke(ctx, handler, event, delivery)
	}
	if handlerErr == nil {
		_ = msg.Ack()
		// Una vez por evento, y el aviso de firma gana sobre el `ok` — 07-signing.md §7.1.
		b.metrics.EventConsumed(subject, durable, firmaODe(avisoFirma != "", ConsumeOK))
		b.metrics.HandlerDuration(subject, durable, time.Since(inicio).Seconds())
		return
	}

	c := b.classify(handlerErr)

	// El presupuesto efectivo es el menor entre el del consumidor y el que la
	// clasificación imponga para ESTE error. Así un error desconocido agota su
	// presupuesto acotado sin recortar los 6 intentos de un ECONNRESET reconocido
	// — 04-errors.md §2.1.
	budget := DefaultMaxDeliver
	if c.MaxAttempts > 0 && c.MaxAttempts < budget {
		budget = c.MaxAttempts
	}

	if c.Class == ClassRetryable && attempt < budget {
		// Retraso explícito según el backoff canónico en vez de dejar expirar
		// ack_wait: no retiene la ranura de max_ack_pending 30 s de más.
		delay := c.RetryAfter
		if delay <= 0 {
			backoff := CanonicalBackOff()
			idx := attempt - 1
			if idx >= len(backoff) {
				idx = len(backoff) - 1
			}
			delay = backoff[idx]
		}
		b.logf(slog.LevelWarn, "RETRYABLE en %s: %s (intento %d/%d), reintento en %s",
			subject, c.Code, attempt, budget, delay)
		b.metrics.EventRetried(subject, durable, attempt)
		// ⚠️ El delay solo se honra en la PRIMERA reentrega: con backoff configurado —y
		// flux lo configura siempre— JetStream manda el array a partir de la segunda y
		// lo ignora sin avisar (03-delivery.md §2.2).
		_ = msg.NakWithDelay(delay)
		return
	}

	reason := DLQReasonPermanent
	switch c.Class {
	case ClassPoison:
		reason = DLQReasonPoison
	case ClassRetryable:
		reason = DLQReasonRetryable // agotó los reintentos
	}

	if err := b.sendToDLQ(subject, event, durable, attempt, reason, c.Code+": "+handlerErr.Error()); err != nil {
		// No se puede hacer más: si el term() se emitiera igualmente, el evento se
		// perdería sin rastro. Se deja sin resolver para que JetStream lo reentregue.
		b.logf(slog.LevelError, "no se pudo enrutar a la DLQ %s: %v — el mensaje se reentregará",
			DLQSubject(subject), err)
		return
	}

	outcome := firmaODe(avisoFirma != "", outcomeFor(reason, c.Code))
	b.metrics.EventConsumed(subject, durable, outcome)
	b.metrics.EventDLQ(subject, durable, reason, c.Code)
	b.metrics.HandlerDuration(subject, durable, time.Since(inicio).Seconds())

	if b.opts.OnDLQ != nil {
		b.opts.OnDLQ(DLQEventInfo{Subject: subject, Event: event, Classification: c})
	}
	b.logf(slog.LevelError, "DLQ (%s) %s en %s tras %d intento(s): %v",
		reason, c.Code, subject, attempt, handlerErr)
	_ = msg.Term()
}

// verify aplica la política de firma, o nil si la extensión está apagada.
//
// El código no vacío es un aviso del modo warn: el evento se acepta, pero hay que contarlo.
func (b *Bus) verify(event Event) (aviso string, err error) {
	if b.verifier == nil {
		return "", nil
	}
	return b.verifier.CheckCode(event)
}

// outcomeFor traduce el motivo de DLQ al valor de la etiqueta `outcome`.
//
// La firma inválida se separa del POISON común porque son dos incidentes distintos
// —basura frente a suplantación— con dos respuestas distintas, y la etiqueta existe para
// eso (08-observability.md §2.1). El `reason` de la DLQ sigue siendo `poison`, que es el
// enum cerrado de 04-errors.md §1.
func outcomeFor(reason DLQReason, code string) ConsumeOutcome {
	switch code {
	case "MISSING_SIGNATURE", "INVALID_SIGNATURE", "UNKNOWN_SIGNING_KEY", "SIGNING_KEY_MISMATCH":
		return ConsumeInvalidSignature
	// Mismo motivo con la validación L3: "este consumidor rechaza el evento" y "el
	// productor publica payloads que violan su contrato" son dos incidentes con dos
	// dueños distintos. El `reason` de la DLQ sigue siendo `permanent`, que es el enum
	// cerrado de 04-errors.md §1.
	case CodeSchemaInvalid, CodeSchemaNotFound:
		return ConsumeInvalidSchema
	}
	switch reason {
	case DLQReasonRetryable:
		return ConsumeRetryable
	case DLQReasonPoison:
		return ConsumePoison
	default:
		return ConsumePermanent
	}
}

// firmaODe: en `warn`, `invalid_signature` ocupa el sitio del resultado.
func firmaODe(aviso bool, outcome ConsumeOutcome) ConsumeOutcome {
	if aviso {
		return ConsumeInvalidSignature
	}
	return outcome
}

// invoke aísla el pánico del handler.
//
// No existe en el SDK de Node porque una excepción de JavaScript ya es un error
// capturable. En Go un nil-pointer dereference dentro del handler mataría el proceso
// entero y con él las demás suscripciones. Se convierte en PERMANENT: un pánico es
// un bug del consumidor, y reintentarlo cinco veces no lo arregla.
func (b *Bus) invoke(ctx context.Context, handler Handler, event Event, d Delivery) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = NewPermanentError(fmt.Sprintf("pánico en el handler de %s: %v", d.Subject, r),
				WithCode("HANDLER_PANIC"))
		}
	}()
	return handler(ctx, event, d)
}

func (b *Bus) handlePoison(subject, durable string, msg jetstream.Msg, err error) {
	if b.opts.OnPoison != nil {
		b.opts.OnPoison(PoisonInfo{Subject: subject, Err: err, Raw: msg.Data()})
	}
	code := "POISON"
	var pe *PoisonError
	if errors.As(err, &pe) && pe.Code != "" {
		code = pe.Code
	}
	b.metrics.EventConsumed(subject, durable, ConsumePoison)
	b.metrics.EventDLQ(subject, durable, DLQReasonPoison, code)
	b.logf(slog.LevelError, "POISON en %s: %v", subject, err)
	if dlqErr := b.sendRawToDLQ(subject, msg.Data(), durable, err.Error()); dlqErr != nil {
		b.logf(slog.LevelError, "no se pudo enrutar el POISON a la DLQ: %v", dlqErr)
		return // sin term(): mejor reentregar que perder el cuerpo sin rastro
	}
	_ = msg.Term()
}

// sendToDLQ publica el CloudEvent original íntegro más las extensiones dlq*.
func (b *Bus) sendToDLQ(subject string, event Event, consumer string, attempts int, reason DLQReason, errText string) error {
	dlqEvent := ToDLQEvent(event, DLQInfo{
		Reason: reason, Attempts: attempts, Consumer: consumer, Error: errText,
	})
	payload, err := Serialize(dlqEvent)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// El msgID incluye el consumidor: dos consumidores distintos del mismo evento
	// producen dos entradas de DLQ, y son dos hechos distintos.
	return b.publishDLQ(ctx, subject, payload, event.DataClassification, "dlq-"+event.ID+"-"+consumer)
}

// sendRawToDLQ guarda un mensaje ininterpretable.
//
// Un POISON no tiene CloudEvent que preservar, así que se envuelve el cuerpo crudo en
// un envelope sintético del dominio `system`. Es la única excepción a la regla de "el
// mensaje de DLQ es el original íntegro": no había original que preservar.
func (b *Bus) sendRawToDLQ(subject string, raw []byte, consumer, errText string) error {
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	eventID := id.String()
	now := FormatTime(time.Now())

	// El base64 se recorta para que el envelope quepa en 1 MiB con margen para el
	// resto de atributos.
	encoded := base64.StdEncoding.EncodeToString(raw)
	if len(encoded) > 700_000 {
		encoded = encoded[:700_000]
	}
	data, err := marshalNoHTMLEscape(map[string]any{
		"originalSubject": subject,
		"rawBase64":       encoded,
		"rawBytes":        len(raw),
	})
	if err != nil {
		return err
	}

	envelope := Event{
		SpecVersion:     SpecVersion,
		ID:              eventID,
		Source:          b.source,
		Type:            "com.flux.system.poison.capturado.v1",
		Time:            now,
		DataContentType: DataContentType,
		DataSchema:      "https://schemas.internal/system/poison/capturado/1.0.0.json",
		CorrelationID:   eventID,
		TenantID:        "system",
		ProducerVersion: b.opts.Version,
		// Lleva el cuerpo entero: hereda lo que diga de sí mismo, y si no se lee puede ser cualquier cosa, también PII.
		DataClassification: declaredClassification(raw),
		DLQReason:          DLQReasonPoison,
		DLQAttempts:        1,
		DLQConsumer:        consumer,
		DLQError:           truncateUTF8Bytes(errText, 1024),
		DLQTime:            now,
		Data:               data,
	}
	payload, err := Serialize(envelope)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return b.publishDLQ(ctx, subject, payload, envelope.DataClassification, "poison-"+eventID)
}

// publishDLQ: la copia de la DLQ caduca como el evento. 90 días de un dato que se prometió borrar a los 7 es la
// misma fuga.
func (b *Bus) publishDLQ(ctx context.Context, subject string, payload []byte, class DataClassification, msgID string) error {
	_, err := b.js.PublishMsg(ctx, eventMsg(DLQSubject(subject), payload, class), jetstream.WithMsgID(msgID))
	if err != nil {
		if p, perr := ParseSubject(subject); perr == nil {
			if np := b.ttlNotProvisioned(err, DLQStreamName(p.Domain), class); np != nil {
				return np
			}
		}
	}
	return err
}

// declaredClassification es la clasificación que declara un cuerpo ilegible como evento, o `confidential`.
func declaredClassification(raw []byte) DataClassification {
	var body struct {
		C DataClassification `json:"dataclassification"`
	}
	if json.Unmarshal(raw, &body) == nil && body.C.IsValid() {
		return body.C
	}
	return ClassificationConfidential
}

// ─── provisión de streams ────────────────────────────────────────────────────

func (b *Bus) ensureStream(ctx context.Context, domain string) error {
	return b.ensure(ctx, StreamName(domain), jetstream.StreamConfig{
		Name:     StreamName(domain),
		Subjects: []string{domain + ".>"},
		Storage:  jetstream.FileStorage,
		// LimitsPolicy: el stream retiene por edad, no hasta que alguien consuma. Un consumidor lento no debe
		// poder hacer crecer el disco sin límite.
		Retention: jetstream.LimitsPolicy,
		Discard:   jetstream.DiscardOld,
		MaxAge:    StreamMaxAge,
		// Duplicates solo aplica a publicaciones. Ver DuplicateWindow.
		Duplicates: DuplicateWindow,
	})
}

func (b *Bus) ensureDLQStream(ctx context.Context, domain string) error {
	// Prefijo `dlq.`, nunca sufijo: con sufijo encajaría con `<domain>.>` y el stream
	// principal capturaría sus propios muertos — 02-naming.md §3.1.
	return b.ensure(ctx, DLQStreamName(domain), jetstream.StreamConfig{
		Name:      DLQStreamName(domain),
		Subjects:  []string{"dlq." + domain + ".>"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		Discard:   jetstream.DiscardOld,
		MaxAge:    DLQStreamMaxAge,
	})
}

// ensure comprueba que el stream existe y, solo si NO existe, lo crea.
//
// No se usa CreateOrUpdateStream a propósito: un SDK que actualiza streams ajenos en cada arranque puede
// pisar en silencio la configuración que puso el equipo de plataforma (replicas, límites, mirrors). En
// producción los streams los provisiona infraestructura (`flux provision`); crearlos aquí es una comodidad
// de desarrollo. Si crearlo está denegado, es NOT_PROVISIONED; si ni siquiera se puede CONSULTAR, es
// PERMISSION_DENIED: no se sabe si falta (04-errors.md §5).
//
// Replicas se deja sin fijar: la spec pide 3, pero un cluster de un solo nodo —el
// docker-compose de desarrollo— rechazaría la creación.
func (b *Bus) ensure(ctx context.Context, name string, cfg jetstream.StreamConfig) error {
	b.mu.Lock()
	if _, ok := b.ensured[name]; ok {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	// La consulta bajo `guard`: con una ACL sin `STREAM.INFO` la librería no devuelve error, espera su timeout.
	gctx, done := b.guard(ctx, "$JS.API.STREAM.INFO."+name)
	_, err := b.js.Stream(gctx, name)
	done()
	switch {
	case err == nil:
	case errors.Is(err, jetstream.ErrStreamNotFound):
		// Solo «no existe» autoriza a crearlo. Antes cualquier fallo de la consulta —un permiso denegado,
		// un JetStream apagado— caía en la creación, y el error que llegaba era el de crear.
		cctx, cdone := b.guard(ctx, "$JS.API.STREAM.CREATE."+name)
		err = b.createStream(cctx, cfg)
		cdone()
		if pd := deniedCause(cctx); pd != nil {
			return newNotProvisioned(ResourceStream, name, "", b.opts.Service, pd.Subject, "", pd)
		}
		if err != nil {
			return fmt.Errorf("flux: no se pudo crear el stream %q: %w", name, err)
		}
	default:
		if pd := deniedCause(gctx); pd != nil {
			return pd
		}
		return fmt.Errorf("flux: no se pudo consultar el stream %q: %w", name, err)
	}

	b.mu.Lock()
	b.ensured[name] = struct{}{}
	b.mu.Unlock()
	return nil
}

// ensureConsumer toma el consumidor durable si existe y, solo si no existe, lo crea.
//
// Se pregunta ANTES de crear: en producción lo aprovisiona `flux provision`, y entonces el SDK no necesita
// permiso de creación. Intentar crear primero provocaba una denegación espuria en cada arranque (una
// `Publish Violation` en el log del servidor, que es una señal de alerta: una por arranque la vuelve ruido y
// tapa las reales) y obligaba a conceder `CONSUMER.CREATE` a quien no lo usa nunca (06-security.md §3.4).
// Que el consumidor ya exista con otra config no es un error de aquí: lo decide assertConfigHonored.
//
// Si no existe y crearlo está DENEGADO, no es un fallo de red ni un timeout: es que nadie lo aprovisionó —
// NOT_PROVISIONED—. Si ni siquiera se puede consultar, es PERMISSION_DENIED.
func (b *Bus) ensureConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, jetstream.ConsumerConfig, error) {
	durable := cfg.Durable
	gctx, done := b.guard(ctx, "$JS.API.CONSUMER.INFO."+stream+"."+durable)
	c, err := b.js.Consumer(gctx, stream, durable)
	done()
	switch {
	case err == nil:
		return c, c.CachedInfo().Config, nil
	case errors.Is(err, jetstream.ErrStreamNotFound):
		return nil, cfg, newNotProvisioned(ResourceStream, stream, "", b.opts.Service,
			"$JS.API.CONSUMER.INFO."+stream+"."+durable, "", err)
	case !errors.Is(err, jetstream.ErrConsumerNotFound):
		if pd := deniedCause(gctx); pd != nil {
			return nil, cfg, pd
		}
		return nil, cfg, fmt.Errorf("flux: no se pudo consultar el consumidor %q de %q: %w", durable, stream, err)
	}

	// `CONSUMER.CREATE.<stream>.<durable>.<filtro>`: la librería compone el subject, con el filtro detrás.
	prefijo := "$JS.API.CONSUMER.CREATE." + stream + "." + durable
	cctx, cdone := b.guardMatch(ctx, func(d denial) bool {
		return d.op == "publish" && (d.subject == prefijo || strings.HasPrefix(d.subject, prefijo+"."))
	})
	c, err = b.js.CreateConsumer(cctx, stream, cfg)
	cdone()
	if pd := deniedCause(cctx); pd != nil {
		return nil, cfg, newNotProvisioned(ResourceConsumer, durable, stream, b.opts.Service, pd.Subject, "", pd)
	}
	if err != nil {
		// Otra instancia del servicio pudo crearlo entre la pregunta y la creación.
		if c2, err2 := b.js.Consumer(ctx, stream, durable); err2 == nil {
			return c2, c2.CachedInfo().Config, nil
		}
		return nil, cfg, fmt.Errorf("flux: no se pudo crear el consumidor %q en %q: %w", durable, stream, err)
	}
	return c, c.CachedInfo().Config, nil
}

// pullProbeTimeout es cuánto espera la sonda del permiso de pull antes de darse por no concluyente. Una
// respuesta o una denegación llegan en ~0,3 ms; 2 s solo se agotan con un broker que no contesta, y entonces
// el SDK sigue —no poder comprobar un permiso no es lo mismo que no tenerlo— y avisa por el Logger.
const pullProbeTimeout = 2 * time.Second

// ensurePullAllowed comprueba que el servicio PUEDE pedir mensajes de su consumidor, o falla con
// PERMISSION_DENIED nombrando el subject denegado.
//
// Por qué una sonda y no mirar el primer pull de la librería: un pull denegado no da error. El servidor
// descarta el mensaje y manda un `-ERR` aparte (A-20, A-28), y `nats.go` lo entrega a un goroutine que corre
// DESPUÉS: tras un `Flush()` la denegación aún no se había notificado en 180 de 2 000 intentos. Lo
// determinista es no depender del pull de la librería: se pregunta lo mismo sobre EL MISMO subject
// (`$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>`) con una petición propia y se compite su respuesta con la
// denegación. El cuerpo es un JSON truncado, `{`, a propósito: el servidor lo contesta `400 Bad Request` al
// instante, sin apuntar la petición como pendiente y sin sacar ningún mensaje del consumidor —cualquier pull
// válido podría llevarse uno, que quedaría sin ack hasta `ack_wait`—. Medido contra nats-server 2.14.5: `400
// Bad Request - unexpected end of JSON input` en ~0,3 ms. Lo único que importa es que NO sea una denegación.
func (b *Bus) ensurePullAllowed(ctx context.Context, stream, durable string) error {
	subject := "$JS.API.CONSUMER.MSG.NEXT." + stream + "." + durable
	gctx, done := b.guard(ctx, subject)
	defer done()
	pctx, cancel := context.WithTimeout(gctx, pullProbeTimeout)
	defer cancel()
	msg, err := b.nc.RequestWithContext(pctx, subject, []byte("{"))
	if pd := deniedCause(gctx); pd != nil {
		return newPermissionDenied(b.opts.Service, "publish", pd.Subject, fmt.Sprintf(
			"Es el permiso de PEDIR MENSAJES del consumidor %q del stream %q: sin él el consumidor se quedaría "+
				"inerte, sin recibir nada y sin ningún error, y por eso Subscribe falla al arrancar y no en silencio. "+
				"Se concede exacto por durable (06-security.md §3.4, §3.7).", durable, stream), nil)
	}
	if err == nil && msg.Header.Get("Status") == "400" {
		return nil
	}
	if b.opts.Logger != nil {
		motivo := "sin respuesta"
		if err != nil {
			motivo = err.Error()
		} else {
			motivo = "respuesta " + msg.Header.Get("Status")
		}
		b.logf(slog.LevelWarn, "no se pudo comprobar el permiso de pull de %s en %s: la sonda no obtuvo el 400 esperado (%s). "+
			"Si la ACL no concede %s, el consumidor se quedará inerte y solo lo dirá este logger",
			durable, stream, motivo, subject)
	}
	return nil
}

func (b *Bus) logf(level slog.Level, format string, args ...any) {
	if b.opts.Logger == nil {
		return
	}
	b.opts.Logger.Log(context.Background(), level, "[flux] "+fmt.Sprintf(format, args...))
}
