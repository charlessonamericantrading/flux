// Cliente de flux. Nivel de conformidad: L3 (la validación de esquema es opt-in).
// Contrato normativo: specification/00-protocol.md §5
//
// Regla de diseño: este fichero es el ÚNICO del SDK que conoce NATS, y NO expone ningún
// tipo de NATS en su API pública. Si lo hiciera, sustituir el broker dejaría de ser un
// cambio de capa 0-1 y pasaría a tocar las aplicaciones — que es exactamente lo que flux
// existe para evitar (00-protocol.md §3).

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using NATS.Client.Core;
using NATS.Client.JetStream;
using NATS.Client.JetStream.Models;

namespace Flux;

/// <summary>
/// Logger mínimo del SDK.
/// </summary>
/// <remarks>
/// Una interfaz de dos métodos y no <c>ILogger</c> de
/// <c>Microsoft.Extensions.Logging</c>: un SDK de protocolo no debería imponer un
/// contenedor de dependencias ni un paquete de logging a quien solo quiere publicar un
/// evento. Adaptarlo a <c>ILogger</c>, Serilog o <c>Console</c> son tres líneas en la
/// aplicación.
/// </remarks>
public interface IFluxLogger
{
    /// <summary>Algo que merece atención pero no ha roto nada (un RETRYABLE, p. ej.).</summary>
    void Warn(string message);

    /// <summary>Algo que ha roto: un evento a la DLQ, un POISON, un despacho fallido.</summary>
    void Error(string message);
}

/// <summary>
/// Credenciales de NATS. NUNCA versionadas — 06-security.md §2. Se admite UN solo método.
/// </summary>
/// <remarks>
/// <list type="table">
/// <listheader><term>Método</term><description>Campos</description></listheader>
/// <item><term><c>.creds</c> (JWT + nkey), el recomendado</term><description><see cref="CredsFile"/> (ruta) o <see cref="CredsContent"/> (contenido)</description></item>
/// <item><term>nkey</term><description><see cref="NkeySeed"/></description></item>
/// <item><term>token</term><description><see cref="Token"/></description></item>
/// <item><term>usuario y contraseña</term><description><see cref="User"/> + <see cref="Password"/></description></item>
/// </list>
/// Un valor vacío (casi siempre una variable de entorno sin definir), <c>User</c> sin
/// <c>Password</c>, más de un método, un <c>.creds</c> ilegible o una semilla que no es de usuario
/// lanzan <see cref="InvalidCredentialsException"/> en <see cref="FluxBus.ConnectAsync"/>, antes de
/// abrir ningún socket: nunca se degradan a «sin credenciales».
/// </remarks>
public sealed record NatsCredentials
{
    /// <summary>
    /// Ruta a un fichero <c>.creds</c>. Es la forma recomendada. Se lee al conectar: rotarlo
    /// exige crear un bus nuevo.
    /// </summary>
    public string? CredsFile { get; init; }

    /// <summary>Contenido de un <c>.creds</c>, por ejemplo leído de un gestor de secretos.</summary>
    public string? CredsContent { get; init; }

    /// <summary>Semilla de una nkey de USUARIO (<c>SU…</c>).</summary>
    public string? NkeySeed { get; init; }

    /// <summary>Token de autenticación.</summary>
    public string? Token { get; init; }

    /// <summary>Usuario.</summary>
    public string? User { get; init; }

    /// <summary>Contraseña.</summary>
    public string? Password { get; init; }
}

/// <summary>Un mensaje que no se pudo interpretar.</summary>
/// <param name="Subject">Subject de NATS por el que llegó.</param>
/// <param name="Error">Por qué no se pudo interpretar.</param>
/// <param name="Raw">El cuerpo tal cual llegó. Es lo único que queda para el forense.</param>
public sealed record PoisonInfo(string Subject, Exception Error, byte[] Raw);

/// <summary>Un evento enrutado a la DLQ.</summary>
/// <param name="Subject">Subject original, sin el prefijo <c>dlq.</c>.</param>
/// <param name="Event">El evento, ya con las extensiones <c>dlq*</c>.</param>
/// <param name="Classification">Cómo se clasificó el error que lo mató.</param>
public sealed record DlqEventInfo(string Subject, FluxEvent Event, Classification Classification);

/// <summary>Configuración de la conexión al bus.</summary>
public sealed record ConnectOptions
{
    /// <summary><c>nats://host:4222</c>, o varios separados por coma para HA.</summary>
    public required string Servers { get; init; }

    /// <summary>
    /// Nombre del servicio. Alimenta <c>source</c> y los nombres de durable consumer, así
    /// que se valida contra <see cref="Protocol.ServicePattern"/> en
    /// <see cref="FluxBus.ConnectAsync"/> — 02-naming.md §4.
    /// </summary>
    public required string Service { get; init; }

    /// <summary><c>produccion</c>, <c>staging</c>, <c>dev</c>. Alimenta <c>source</c>.</summary>
    public required string Environment { get; init; }

    /// <summary>SemVer del servicio. Va en <c>producerversion</c>.</summary>
    public required string Version { get; init; }

    /// <summary>Tenant por defecto de los eventos publicados. Vacío significa <c>"system"</c>.</summary>
    public string? TenantId { get; init; }

    /// <summary>
    /// Aislamiento entre tenants. Default <see cref="Flux.TenantIsolation.Off"/>
    /// — 09-multitenancy.md §3.
    /// </summary>
    /// <remarks>
    /// Con <see cref="Flux.TenantIsolation.Strict"/>, toda suscripción filtra por tenant y
    /// suscribirse sin ninguno lanza <see cref="TenantIsolationException"/> antes de crear
    /// el consumidor.
    /// </remarks>
    // El nombre de la propiedad coincide con el de su tipo (el caso "Color Color" que el
    // lenguaje permite). Se cualifica el valor por defecto para que no dependa de esa regla:
    // es gratis y se lee sin tener que recordarla.
    public TenantIsolation TenantIsolation { get; init; } = Flux.TenantIsolation.Off;

    /// <summary>
    /// Firma los eventos al publicar. <see langword="null"/> (default) no firma.
    /// </summary>
    /// <remarks>
    /// La implementación Ed25519 está en el paquete <c>Flux.Signing</c>, que no es una
    /// dependencia de éste: Ed25519 no existe en la BCL de .NET 8 y una extensión OPCIONAL
    /// del protocolo no debe añadir una librería de criptografía a todo servicio que solo
    /// quiera publicar un evento sin firmar. Ver README §"Firma".
    /// <code>
    /// var (signer, verifier) = Ed25519Signing.Create(new SigningOptions
    /// {
    ///     PrivateKeyPem = File.ReadAllText("pedidos-api-1.key"),
    ///     KeyId         = "pedidos-api-1",
    ///     PublicKeys    = clavesConocidas,
    ///     Verify        = VerificationMode.Require,
    /// });
    /// </code>
    /// </remarks>
    public IEventSigner? Signer { get; init; }

    /// <summary>
    /// Verifica la firma de los eventos entrantes. <see langword="null"/> (default) no
    /// verifica, que es el modo <see cref="VerificationMode.Off"/> de 07-signing.md §7.
    /// </summary>
    public IEventVerifier? Verifier { get; init; }

    /// <summary>
    /// Validación L3 contra el JSON Schema del evento — 00-protocol.md §5.
    /// </summary>
    /// <remarks>
    /// Con <see cref="ValidationMode.Strict"/>, publicar un payload que viola su contrato
    /// falla en el productor en vez de aparecer como un misterio en un consumidor de otro
    /// equipo la semana que viene. <see langword="null"/> (default) es L2.
    /// <para>
    /// El evaluador de esquemas vive en el paquete <c>Flux.Validation</c>, que no es una
    /// dependencia de éste. Ver <see cref="ValidationOptions"/>.
    /// </para>
    /// </remarks>
    public ValidationOptions? Validation { get; init; }

    /// <summary>
    /// Cada cuánto sondear el <c>num_pending</c> de cada consumidor.
    /// <see cref="TimeSpan.Zero"/> lo desactiva. Default 15 s.
    /// </summary>
    /// <remarks>
    /// No es un capricho de configuración: <c>flux_consumer_pending</c> tiene DOS fuentes y
    /// hacen falta las dos (08-observability.md §2.3). Los metadatos del mensaje entregado
    /// son gratis y frescos, pero <b>si el bucle del consumidor muere dejan de llegar
    /// mensajes</b> y el gauge se queda PLANO en su último valor en vez de crecer — una
    /// línea horizontal indistinguible de "no pasa nada". El sondeo sigue corriendo y
    /// reporta el pending creciente. Ésa es la señal.
    /// </remarks>
    public TimeSpan PendingPollInterval { get; init; } = FluxBus.DefaultPendingPollInterval;

    /// <summary>
    /// Destino de las métricas. <see langword="null"/> usa <see cref="NoMetrics.Instance"/>.
    /// </summary>
    /// <remarks>
    /// Los nombres y las etiquetas los fija el protocolo (08-observability.md), no la
    /// aplicación: si cada SDK nombrara a su manera, un panel del ecosistema sería
    /// imposible.
    /// </remarks>
    public IMetricsSink? Metrics { get; init; }

    /// <summary>Clasificación por defecto. <see langword="null"/> significa <c>internal</c> — 06-security.md §5.</summary>
    public DataClassification? Classification { get; init; }

    /// <summary>Mapa exacto subject → URI de <c>dataschema</c>. Gana sobre <see cref="SchemaBaseUrl"/>.</summary>
    public IReadOnlyDictionary<string, string>? Schemas { get; init; }

    /// <summary>Base para derivar <c>dataschema</c> cuando el subject no está en <see cref="Schemas"/>.</summary>
    public string? SchemaBaseUrl { get; init; }

    /// <summary>Política de clasificación de errores. Ver <see cref="ClassifierOptions"/>.</summary>
    public ClassifierOptions? Classifier { get; init; }

    /// <summary>
    /// Réplicas de los streams que el SDK crea si no existen.
    /// </summary>
    /// <remarks>
    /// El default es 1 porque el auto-provisionado es una comodidad de desarrollo: con 3 no
    /// arrancaría contra un NATS de un solo nodo. <b>En producción los streams se
    /// provisionan por IaC con <c>replicas: 3</c></b> (02-naming.md §3.2), no desde el SDK
    /// — dejar que un servicio cualquiera cree el stream compartido de su dominio con la
    /// configuración que le apetezca es una carrera esperando a ocurrir.
    /// </remarks>
    public int StreamReplicas { get; init; } = 1;

    /// <summary>Credenciales. NUNCA versionadas — 06-security.md §2. Ver <see cref="NatsCredentials"/>.</summary>
    public NatsCredentials? Credentials { get; init; }

    /// <summary>
    /// TLS contra el listener de NATS, con CA propia y certificado de cliente opcionales.
    /// <b>Obligatorio en producción</b> — 06-security.md §2. Ver <see cref="TlsOptions"/>:
    /// pasarlo (aunque sea vacío) EXIGE TLS y no baja a texto plano.
    /// </summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// Origen del <c>traceparent</c> W3C. <see langword="null"/> usa
    /// <see cref="FluxContext.ActiveTraceparent"/>, que lee <c>Activity.Current</c>.
    /// </summary>
    public Func<string?>? TraceparentProvider { get; init; }

    /// <summary>
    /// Se invoca ante un POISON. Es el único caso que debe despertar a alguien: casi
    /// siempre significa que un productor está roto — 04-errors.md §1.3.
    /// </summary>
    public Action<PoisonInfo>? OnPoison { get; init; }

    /// <summary>Se invoca al enrutar cualquier evento a la DLQ.</summary>
    public Action<DlqEventInfo>? OnDlq { get; init; }

    /// <summary>Logger opcional. <see langword="null"/> significa silencio.</summary>
    public IFluxLogger? Logger { get; init; }

    // Los plazos del protocolo, ajustables solo por las pruebas.
    internal TimeSpan WipInterval { get; init; } = Protocol.WorkInProgressInterval;

    internal TimeSpan ShutdownWait { get; init; } = TimeSpan.FromSeconds(25);

    internal TimeSpan DlqBudget { get; init; } = TimeSpan.FromSeconds(15);

    internal TimeSpan SyncPollInterval { get; init; } = TimeSpan.FromSeconds(2);

    internal TimeSpan PublishConnectWait { get; init; } = TimeSpan.FromSeconds(5);

    internal TimeSpan PublishRepeatMax { get; init; } = TimeSpan.FromSeconds(60);

    internal TimeSpan PublishAttemptTimeout { get; init; } = TimeSpan.FromSeconds(5);
}

/// <summary>Ajustes de una publicación concreta.</summary>
public sealed record PublishOptions
{
    /// <summary>
    /// Id del agregado. Va al atributo <c>subject</c> de CloudEvents, NO al subject de
    /// NATS — 01-envelope.md §2.1.
    /// </summary>
    public string? AggregateId { get; init; }

    /// <summary>Sobrescribe el tenant para esta publicación.</summary>
    public string? TenantId { get; init; }

    /// <summary>Sobrescribe la clasificación para esta publicación.</summary>
    public DataClassification? Classification { get; init; }

    /// <summary>
    /// Instante en que OCURRIÓ el hecho, si no es "ahora". El <c>time</c> de CloudEvents no
    /// es el de publicación — 01-envelope.md §2.
    /// </summary>
    public DateTimeOffset? Time { get; init; }

    /// <summary>Sobrescribe la clave de partición, que por defecto es el <see cref="AggregateId"/>.</summary>
    public string? PartitionKey { get; init; }
}

/// <summary>Ajustes de una suscripción.</summary>
public sealed record SubscribeOptions
{
    /// <summary>
    /// Nombre de durable explícito. Por defecto se deriva del servicio y el subject con
    /// <see cref="Protocol.DurableName(string, string)"/>.
    /// </summary>
    public string? Durable { get; init; }

    /// <summary>Ventana de mensajes sin confirmar. Cero usa <see cref="Protocol.DefaultMaxAckPending"/>.</summary>
    public int MaxAckPending { get; init; }

    /// <summary>
    /// Descarta —con ack— los eventos de otros tenants antes de invocar al handler
    /// — 06-security.md §4 y 09-multitenancy.md §3.
    /// </summary>
    /// <remarks>
    /// Gana sobre <see cref="ConnectOptions.TenantId"/>. Si ninguno de los dos está puesto
    /// no se filtra nada, salvo que <see cref="ConnectOptions.TenantIsolation"/> sea
    /// <see cref="TenantIsolation.Strict"/>, en cuyo caso suscribirse es un error.
    /// <para>
    /// El evento descartado se ACK-ea: no es un fallo, no es para nosotros. Nakearlo lo
    /// reentregaría seis veces y acabaría en la DLQ, convirtiendo el aislamiento en una
    /// fábrica de ruido.
    /// </para>
    /// </remarks>
    public string? TenantId { get; init; }
}

/// <summary>
/// Metadatos de ESTA entrega concreta del evento.
/// </summary>
/// <param name="Attempt">
/// Número de entrega, empezando en 1. Si es &gt; 1, este evento YA se intentó procesar
/// antes: la idempotencia no es opcional — 03-delivery.md §4.
/// </param>
/// <param name="MaxAttempts">
/// El techo del consumidor (<see cref="Protocol.DefaultMaxDeliver"/>). Al alcanzarlo, el
/// SDK enruta a la DLQ — antes si la clasificación del error impone un presupuesto menor,
/// cosa que aquí todavía no se sabe porque el handler aún no ha fallado — 04-errors.md §2.1.
/// </param>
/// <param name="Subject">Subject de NATS por el que llegó el evento.</param>
/// <param name="Durable">Nombre del consumidor. Aparece como <c>dlqconsumer</c> en la DLQ.</param>
public sealed record Delivery(int Attempt, int MaxAttempts, string Subject, string Durable);

/// <summary>
/// Procesa un evento.
/// </summary>
/// <remarks>
/// <b>Volver del handler sin excepción ACK-ea el evento.</b> Lanzar lo clasifica según
/// <see cref="ClassifierOptions"/> y produce <c>nak</c>, <c>term</c> o <c>term</c>+alerta.
/// <para>
/// ⚠️ Divergencia con Node: allí el handler recibe un <c>ctx</c> con un método
/// <c>ack()</c> explícito que además es un no-op (volver del handler ya hace ack). Aquí,
/// como en Go, volver ES el ack explícito. El requisito del protocolo —nunca auto-ack— se
/// cumple igual: el SDK jamás confirma un mensaje antes de que el handler termine.
/// </para>
/// <para>
/// El handler DEBE ser idempotente. La garantía es <i>at-least-once</i>: los duplicados
/// llegan, no son un fallo — 03-delivery.md §1.
/// </para>
/// </remarks>
/// <param name="evento">El evento entrante.</param>
/// <param name="entrega">Metadatos de esta entrega.</param>
/// <param name="cancellationToken">
/// Al cerrar la suscripción o el bus se ESPERA al handler en curso; el token solo se cancela si sigue en marcha pasados 25 s.
/// </param>
public delegate Task FluxHandler(FluxEvent evento, Delivery entrega, CancellationToken cancellationToken);

/// <summary>Una suscripción viva.</summary>
public interface IFluxSubscription : IAsyncDisposable
{
    /// <summary>Subject de NATS suscrito.</summary>
    string Subject { get; }

    /// <summary>Nombre del durable consumer.</summary>
    string Durable { get; }

    /// <summary>
    /// Deja de pedir, devuelve lo que no se empezó y espera al handler en curso y a su <c>ack</c> (25 s como máximo)
    /// — 03-delivery.md §2.5.
    /// </summary>
    Task UnsubscribeAsync();
}

/// <summary>
/// El cliente de flux: publica y consume eventos. Es seguro usarlo desde varios hilos.
/// </summary>
public sealed class FluxBus : IAsyncDisposable
{
    private const string PoisonType = "com.flux.system.poison.capturado.v1";
    private const string PoisonSchema = "https://schemas.internal/system/poison/capturado/1.0.0.json";

    /// <summary>Tope del base64 del cuerpo crudo en la DLQ, para que el envelope quepa en 1 MiB.</summary>
    private const int MaxRawBase64Chars = 700_000;

    /// <summary>
    /// Periodo por defecto del sondeo de <c>num_pending</c> — 08-observability.md §2.3.
    /// </summary>
    public static readonly TimeSpan DefaultPendingPollInterval = TimeSpan.FromSeconds(15);

    private readonly NatsConnection _connection;
    private readonly NatsJSContext _jetStream;
    private readonly ConnectOptions _options;
    private readonly Classifier _classifier;
    private readonly TenantLabels _metrics;
    private readonly string _source;
    private readonly ConcurrentDictionary<Subscription, byte> _subscriptions = new();
    private readonly ConcurrentDictionary<string, byte> _ensuredStreams = new(StringComparer.Ordinal);
    private readonly DenialLog _denials;
    private readonly string _inboxPrefix;
    private readonly ConcurrentDictionary<object, Func<Task>> _tracked = new();
    private volatile bool _closing;
    private int _down;

    private FluxBus(
        NatsConnection connection,
        NatsJSContext jetStream,
        ConnectOptions options,
        DenialLog denials,
        string inboxPrefix)
    {
        var user = new UserCode(options.Logger);
        options = user.Isolate(options);
        _connection = connection;
        _jetStream = jetStream;
        _options = options;
        _denials = denials;
        _inboxPrefix = inboxPrefix;
        _classifier = new Classifier(options.Classifier);
        _metrics = new TenantLabels(options.Metrics ?? NoMetrics.Instance, user);
        _source = Protocol.SourceUri(options.Environment, options.Service);
        _metrics.ConnectionState(Flux.ConnectionState.Connected);
        _connection.ConnectionDisconnected += OnDisconnected;
        _connection.ReconnectFailed += OnReconnectFailed;
        _connection.ConnectionOpened += OnReconnected;
        _denials.Recorded += ReportDenial;
        State = new StateClient(this);
        Rpc = new RpcClient(this);
    }

    /// <summary>
    /// Estado replicado — la capacidad <c>state</c> (specification/10-state.md): <c>PutAsync</c>, <c>DeleteAsync</c>, <c>GetAsync</c> y
    /// <c>WatchAsync</c>. El valor ACTUAL de un agregado, que su dueño publica y los demás observan; sustituye a
    /// <c>GET /clientes/123</c>, a la carga inicial y al polling de datos.
    /// </summary>
    public StateClient State { get; }

    /// <summary>
    /// Petición/respuesta — la capacidad <c>rpc</c> (specification/11-request-reply.md): <c>RequestAsync</c> y <c>RespondAsync</c>. Una llamada con
    /// respuesta inmediata entre dos servicios flux, con el mismo sobre, el mismo tenant, la misma clasificación de errores y los mismos permisos que
    /// el resto del protocolo. Por core NATS: sin stream, sin reentrega y sin DLQ.
    /// </summary>
    public RpcClient Rpc { get; }

    // ─── lo que los clientes de capacidad (State, Rpc) necesitan del bus ─────

    internal NatsConnection Connection => _connection;

    internal string InboxPrefix => _inboxPrefix;

    internal NatsJSContext JetStream => _jetStream;

    internal ConnectOptions Options => _options;

    internal DenialLog Denials => _denials;

    internal string Source => _source;

    internal IMetricsSink Metrics => _metrics;

    internal Classifier Classifier => _classifier;

    internal string? CurrentTraceparent() => _options.TraceparentProvider?.Invoke() ?? FluxContext.ActiveTraceparent();

    /// <summary>Registra algo que <see cref="DisposeAsync"/> debe parar antes de cerrar la conexión.</summary>
    internal void Track(object key, Func<Task> stop) => _tracked[key] = stop;

    internal void Untrack(object key) => _tracked.TryRemove(key, out _);

    /// <summary>La DLQ de estado: sin <c>Nats-TTL</c>, porque su entrada no lleva el dato.</summary>
    internal Task PublishToDlqRawAsync(string dlqSubject, FluxEvent dlqEvent, string msgId, CancellationToken cancellationToken) =>
        PublishToDlqAsync(dlqSubject[4..], dlqEvent, msgId, caduca: false, cancellationToken);

    /// <summary>
    /// Abre la conexión al bus.
    /// </summary>
    /// <remarks>
    /// <b>Primera conexión</b> (03-delivery.md §6.1): espera a un broker que aún no ha arrancado, con la
    /// misma espera con jitter que la reconexión, pero NO espera lo que no cambia por esperar: una
    /// credencial rechazada o un certificado que no verifica fallan de inmediato. <b>Una vez
    /// conectado</b>, reconecta indefinidamente con backoff y JITTER: sin jitter, mil servicios
    /// reconectan en el mismo milisegundo y tiran el cluster que acaba de levantarse — 03-delivery.md §6.
    /// <para>
    /// El inbox es <c>_INBOX.&lt;servicio&gt;</c>, fijado por el SDK y no configurable
    /// — 06-security.md §3.3.
    /// </para>
    /// </remarks>
    /// <exception cref="ArgumentException">Falta algún dato obligatorio del envelope, o la lista de servidores no se entiende.</exception>
    /// <exception cref="InvalidServiceNameException">El nombre de servicio no cumple 02-naming.md §4.</exception>
    /// <exception cref="InvalidCredentialsException">Las credenciales están mal formadas (<c>INVALID_CREDENTIALS</c>). Antes de abrir ningún socket.</exception>
    /// <exception cref="InvalidTlsOptionsException">Las opciones TLS están mal formadas (<c>INVALID_TLS_OPTIONS</c>). Antes de abrir ningún socket.</exception>
    /// <exception cref="ConnectionRejectedException">El broker rechazó la conexión por algo que esperar no arregla (<c>CONNECTION_REJECTED</c>, motivo <c>auth</c> o <c>tls</c>).</exception>
    public static async Task<FluxBus> ConnectAsync(ConnectOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (string.IsNullOrEmpty(options.Service) ||
            string.IsNullOrEmpty(options.Environment) ||
            string.IsNullOrEmpty(options.Version))
        {
            throw new ArgumentException(
                "Service, Environment y Version son obligatorios: alimentan `source` y " +
                "`producerversion`, que son atributos obligatorios del envelope (01-envelope.md §2)",
                nameof(options));
        }

        // Se valida aquí y no solo al derivar el durable: NATS aceptaría sin rechistar un
        // consumidor llamado `FacturacionAPI__pedidos_…`, y el incumplimiento del patrón
        // solo se descubriría al parsear nombres de consumidor en una herramienta
        // — protocol.json naming.service.
        Protocol.ValidateService(options.Service);

        if (options.Signer?.KeyId is { } keyId &&
            !string.Equals(EventSigning.KeyService(keyId), options.Service, StringComparison.Ordinal))
        {
            throw new SigningKeyException(
                $"SigningOptions.KeyId = \"{keyId}\" no es una clave de este servicio: DEBE ser " +
                $"\"{options.Service}-<n>\". Quien verifica rechaza un evento firmado con la clave de otro " +
                "(07-signing.md §5.2)");
        }

        // Un modo de validación encendido SIN evaluador no es "validación degradada": es
        // creer que se valida cuando no se valida, que es peor que no validar. Falla aquí,
        // al arrancar, y diciendo exactamente qué paquete falta — 00-protocol.md §5.
        if (options.Validation is { Mode: not ValidationMode.Off, Validator: null })
        {
            throw new ArgumentException(
                $"Validation.Mode = {options.Validation.Mode} pero Validation.Validator es null. " +
                "El evaluador de JSON Schema vive en el paquete Flux.Validation, que no es una " +
                "dependencia de Flux porque L3 es opt-in y System.Text.Json no valida esquemas:\n" +
                "  dotnet add package Flux.Validation\n" +
                "  Validation = new ValidationOptions { Mode = …, Bundle = … }.WithSchemaValidator()",
                nameof(options));
        }

        // Todo lo que se puede comprobar SIN red se comprueba ANTES de abrir ningún socket
        // — 04-errors.md §5.3: un valor mal formado falla con su nombre y no se reintenta.
        var inboxPrefix = ConnectSecurity.InboxPrefixFor(options.Service);
        var auth = ConnectSecurity.BuildAuth(options.Credentials);
        var tls = ConnectSecurity.BuildTls(options.Tls);
        var servers = ValidateServers(options.Servers);

        var denials = new DenialLog { InboxPrefix = inboxPrefix };
        var natsOptions = NatsOpts.Default with
        {
            Url = servers,
            Name = options.Service + "@" + options.Environment,
            // Inbox PRIVADO, siempre y no configurable: ver ConnectSecurity.InboxPrefixFor.
            InboxPrefix = inboxPrefix,
            // -1 = reconexión indefinida. Un corte largo del broker no debe matar el
            // servicio: los acks pendientes se reentregan y la idempotencia los cubre.
            // Esto solo rige UNA VEZ conectado; la primera conexión es de ConnectWhenAvailableAsync.
            MaxReconnectRetry = -1,
            ReconnectWaitMin = TimeSpan.FromSeconds(1),
            // Lo que tarda en volver a llegar el dato tras una caída larga: con 30 s eran 19 medidos.
            ReconnectWaitMax = TimeSpan.FromSeconds(5),
            ReconnectJitter = TimeSpan.FromSeconds(1),
            AuthOpts = auth,
            TlsOpts = tls ?? NatsTlsOpts.Default,
            // La librería no entrega las denegaciones de permisos: solo las escribe en su logger.
            // Ver Denials.cs.
            LoggerFactory = denials,
        };

        var connection = await ConnectWhenAvailableAsync(natsOptions, options, cancellationToken)
            .ConfigureAwait(false);

        // PING/PONG: el protocolo es ordenado, así que si el servidor denegó la suscripción al
        // inbox (que NATS.Net hace al conectar) su `-ERR` llega ANTES que este PONG. Sin él, la
        // primera operación aún no sabría que ninguna respuesta puede llegar (A-210).
        try
        {
            await connection.PingAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return new FluxBus(connection, new NatsJSContext(connection), options, denials, inboxPrefix);
    }

    /// <summary>
    /// Una lista de servidores que se entiende, o <see cref="ArgumentException"/>. No es ninguno de
    /// los tres códigos de <c>connect()</c> (04-errors.md §5.3): no es un rechazo del broker.
    /// </summary>
    private static string ValidateServers(string servers)
    {
        var partes = servers.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (partes.Length == 0)
        {
            throw new ArgumentException("Servers está vacío: indica al menos un `nats://host:4222`", nameof(servers));
        }

        foreach (var parte in partes)
        {
            var conEsquema = parte.Contains("://", StringComparison.Ordinal) ? parte : "nats://" + parte;
            if (!Uri.TryCreate(conEsquema, UriKind.Absolute, out var uri) ||
                uri.Scheme is not ("nats" or "tls" or "ws" or "wss") ||
                string.IsNullOrEmpty(uri.Host))
            {
                throw new ArgumentException(
                    $"no se entiende el servidor \"{ConnectSecurity.RedactServers(parte)}\": se espera " +
                    "`nats://host:4222` (o `tls://host:4222`), con varios separados por coma",
                    nameof(servers));
            }
        }

        return servers;
    }

    /// <summary>
    /// Espera a que el broker esté disponible —un servicio que arranca antes que NATS es lo normal en
    /// un compose— pero NO espera lo que no va a cambiar — 03-delivery.md §6.1.
    /// </summary>
    /// <remarks>
    /// NATS.Net 2.5.16 no reintenta la primera conexión por su cuenta: falla en milisegundos, con la
    /// causa dentro (A-211). No tiene el defecto de <c>waitOnFirstConnect</c> (Node, A-24: se cuelga) ni
    /// el de <c>retry_on_initial_connect</c> (<c>async-nats</c>, A-30: queda arrancado y mudo). Pero
    /// tampoco distingue «el broker aún no está» de «esto no cambia por esperar», así que el bucle es
    /// del SDK: <see cref="ConnectSecurity.PermanentConnectError"/> decide qué se espera y qué no.
    /// Con la misma espera con jitter que la reconexión —sin jitter, mil servicios que esperan a un
    /// NATS que arranca llaman a la vez—.
    /// </remarks>
    private static async Task<NatsConnection> ConnectWhenAvailableAsync(
        NatsOpts natsOptions,
        ConnectOptions options,
        CancellationToken cancellationToken)
    {
        var warned = false;
        for (;;)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Una conexión NUEVA por intento: tras un fallo la anterior queda a medias.
            var connection = new NatsConnection(natsOptions);
            try
            {
                await connection.ConnectAsync().AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
                return connection;
            }
            catch (Exception e)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                if (e is OperationCanceledException && cancellationToken.IsCancellationRequested)
                {
                    throw;
                }

                var permanent = ConnectSecurity.PermanentConnectError(e, options.Servers);
                if (permanent is not null)
                {
                    throw permanent;
                }

                if (!warned)
                {
                    warned = true;
                    options.Logger?.Warn(
                        "[flux] el broker " + ConnectSecurity.RedactServers(options.Servers) +
                        " no está disponible; se reintenta con espera y jitter hasta que arranque: " +
                        e.GetType().Name + ": " + e.Message);
                }
            }

            var espera = natsOptions.ReconnectWaitMin +
                         TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * natsOptions.ReconnectJitter.TotalMilliseconds);
            await Task.Delay(espera, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Informa si la conexión sigue viva. Expuesto para el healthcheck que exige
    /// 03-delivery.md §6.
    /// </summary>
    public bool Connected => _connection.ConnectionState == NatsConnectionState.Open;

    // Un aviso por caída y otro por vuelta; la métrica, en cada cambio — 08-observability.md §2.1.
    private ValueTask OnDisconnected(object? sender, NatsEventArgs e)
    {
        if (!_closing)
        {
            _metrics.ConnectionState(Flux.ConnectionState.Disconnected);
            if (Interlocked.Exchange(ref _down, 1) == 0)
            {
                _options.Logger?.Warn("[flux] se perdió la conexión con el broker; se reintenta sin límite.");
            }
        }

        return ValueTask.CompletedTask;
    }

    private ValueTask OnReconnectFailed(object? sender, NatsEventArgs e)
    {
        if (!_closing)
        {
            _metrics.ConnectionState(Flux.ConnectionState.Reconnecting);
        }

        return ValueTask.CompletedTask;
    }

    private ValueTask OnReconnected(object? sender, NatsEventArgs e)
    {
        if (!_closing)
        {
            _metrics.ConnectionState(Flux.ConnectionState.Connected);
            if (Interlocked.Exchange(ref _down, 0) == 1)
            {
                _options.Logger?.Warn("[flux] conexión con el broker recuperada.");
            }
        }

        return ValueTask.CompletedTask;
    }

    private async Task WaitConnectedAsync(string subject, CancellationToken cancellationToken)
    {
        var inicio = Stopwatch.GetTimestamp();
        while (!Connected)
        {
            if (_closing || Stopwatch.GetElapsedTime(inicio) >= _options.PublishConnectWait)
            {
                _metrics.EventPublished(subject, PublishOutcome.Error);
                throw new RetryableException(
                    $"sin conexión con el broker: NO se ha publicado nada en \"{subject}\". Se puede repetir sin riesgo (03-delivery.md §6).",
                    "NOT_CONNECTED");
            }

            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
        }
    }

    // ─── publish ─────────────────────────────────────────────────────────────

    /// <summary>
    /// Construye el envelope y publica el evento.
    /// </summary>
    /// <remarks>
    /// El desarrollador solo escribe subject, <paramref name="data"/> y opcionalmente
    /// <see cref="PublishOptions.AggregateId"/>. Todo lo demás —<c>id</c>, <c>source</c>,
    /// <c>time</c>, <c>specversion</c>, <c>type</c>, <c>dataschema</c>,
    /// <c>correlationid</c>, <c>causationid</c>, <c>producerversion</c>,
    /// <c>traceparent</c>— lo rellena el SDK. Si tu código asigna alguno de esos a mano,
    /// está mal — 01-envelope.md §5.
    /// <para>
    /// Se publica SIEMPRE por JetStream y nunca por core NATS. Verificado contra NATS
    /// 2.14.5: un publish de core a un subject que ningún stream captura no da ningún error
    /// y el evento se evapora sin rastro; el de JetStream sí falla, porque espera el acuse
    /// del stream. Es la única red de seguridad automática contra una errata de subject
    /// — 02-naming.md §1.1.
    /// </para>
    /// </remarks>
    /// <param name="subject">Subject de NATS, 4 tokens en minúsculas.</param>
    /// <param name="data">Payload. Debe ser un objeto JSON en la raíz.</param>
    /// <param name="options">Ajustes opcionales de esta publicación.</param>
    /// <param name="cancellationToken">Cancelación.</param>
    /// <returns>El evento tal y como se publicó.</returns>
    public async Task<FluxEvent> PublishAsync(
        string subject,
        object data,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var parsed = Protocol.ParseSubject(subject); // falla temprano y con un mensaje útil
        var publishOptions = options ?? new PublishOptions();

        // Antes que nada: la librería guarda lo que se le da sin conexión y lo envía al volver, y el error sería falso.
        await WaitConnectedAsync(subject, cancellationToken).ConfigureAwait(false);
        await EnsureStreamAsync(parsed.Domain, cancellationToken).ConfigureAwait(false);

        // UUIDv7: monotónico en el tiempo, así que ordenar por `id` dentro de un mismo
        // `source` equivale a ordenar por instante de generación — útil al reconstruir
        // historiales desde la DLQ (01-envelope.md §2.4).
        var eventId = Protocol.NewEventId().ToString();
        var inherited = FluxContext.CurrentContext;

        var traceparent = inherited?.TraceParent
                          ?? _options.TraceparentProvider?.Invoke()
                          ?? FluxContext.ActiveTraceparent();

        var evento = Envelope.BuildEvent(new Envelope.BuildEventInput
        {
            Subject = subject,
            Data = data,
            Id = eventId,
            Source = _source,
            ProducerVersion = _options.Version,
            // El contexto heredado gana sobre el default de la conexión: un evento derivado
            // pertenece al tenant del evento que lo causó, no al del servicio.
            TenantId = publishOptions.TenantId
                       ?? inherited?.TenantId
                       ?? _options.TenantId
                       ?? "system",
            DataClassification = publishOptions.Classification
                                 ?? _options.Classification
                                 ?? DataClassification.Internal,
            DataSchema = SchemaFor(subject, parsed),
            // Si el evento no nace de otro, correlationid se inicializa con su propio id
            // — 01-envelope.md §3.1.
            CorrelationId = inherited?.CorrelationId ?? eventId,
            CausationId = inherited?.CausationId,
            Time = publishOptions.Time,
            AggregateId = publishOptions.AggregateId,
            PartitionKey = publishOptions.PartitionKey,
            TraceParent = traceparent,
            TraceState = inherited?.TraceState ?? FluxContext.ActiveTracestate(),
        });

        // L3: validar ANTES de publicar. Un payload que viola su contrato debe fallar aquí,
        // en el servicio que lo generó, y no aparecer como un misterio en un consumidor de
        // otro equipo la semana que viene — 00-protocol.md §5.
        if (_options.Validation?.Validator is { } validator)
        {
            try
            {
                validator.Check(evento, subject);
            }
            catch (ClassifiedException e) when (MetricLabels.IsSchemaCode(e.FluxCode))
            {
                // `invalid_schema` y no `error`: "el broker rechazó la publicación" y "el
                // productor publicó basura" son dos incidentes distintos con dos respuestas
                // distintas, y la etiqueta existe justo para separarlos
                // — 08-observability.md §2.1.
                //
                // `throw;` a secas conserva la pila: lo único que añade este catch es la
                // anotación de la métrica.
                _metrics.EventPublished(subject, PublishOutcome.InvalidSchema);
                throw;
            }
        }

        // Firmar es lo ÚLTIMO antes de serializar: la firma cubre el envelope COMPLETO, así
        // que cualquier atributo añadido después la invalidaría — 07-signing.md §5.
        if (_options.Signer is not null)
        {
            evento = _options.Signer.Sign(evento);
        }

        var payload = Envelope.Serialize(evento);
        if (payload.Length > Protocol.MaxEventBytes)
        {
            throw new EnvelopeException(
                $"evento de {payload.Length} bytes: el máximo es {Protocol.MaxEventBytes}, para que quepa en la DLQ con sus extensiones. " +
                "Sube el contenido a almacenamiento de objetos y publica {uri, sha256, bytes} (01-envelope.md §6)");
        }

        // MsgId pone la cabecera Nats-Msg-Id. Deduplica reintentos de PUBLICACIÓN dentro de
        // duplicate_window: un publish que no recibe el ACK del broker por un corte de red
        // y se reintenta no deja dos copias en el stream.
        //
        // NO deduplica reentregas de consumo. Un nak reentrega el mismo mensaje con el
        // mismo Nats-Msg-Id y eso es correcto y deseado. Nunca sustituye a la idempotencia
        // del consumidor — 03-delivery.md §3.
        try
        {
            // Guardado: un publish denegado no contesta nunca. Se compite con el `-ERR` del broker — Denials.cs.
            await GuardAsync(
                new[] { subject },
                async token =>
                {
                    await Publisher.UntilKnownAsync(
                        limite => Publisher.SendAsync(
                            _connection, subject, payload, evento.Id, TtlHeaders(evento.DataClassification), limite, token),
                        subject,
                        () => Connected,
                        () => _closing,
                        _options.PublishRepeatMax,
                        _options.PublishAttemptTimeout,
                        _options.Logger,
                        token).ConfigureAwait(false);
                    return true;
                },
                "publicar el evento",
                cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSApiException e) when (e.Error.ErrCode == TtlDisabled)
        {
            _metrics.EventPublished(subject, PublishOutcome.Error);
            throw TtlNotProvisioned(Protocol.StreamName(parsed.Domain), evento, e);
        }
        catch
        {
            // `throw;` a secas y no `throw e;`: conserva la pila original. El llamante
            // sigue recibiendo exactamente la excepción del cliente de NATS; lo único que
            // añade este catch es la anotación de la métrica.
            _metrics.EventPublished(subject, PublishOutcome.Error);
            throw;
        }

        _metrics.EventPublished(subject, PublishOutcome.Ok);
        return evento;
    }

    /// <summary>Resuelve la URI de <c>dataschema</c> del subject.</summary>
    private string SchemaFor(string subject, Protocol.ParsedSubject parsed)
    {
        if (_options.Schemas is not null &&
            _options.Schemas.TryGetValue(subject, out var explicitSchema) &&
            !string.IsNullOrEmpty(explicitSchema))
        {
            return explicitSchema;
        }

        // El bundle L3 conoce el MINOR real de cada subject: dentro de un mayor todo es
        // BACKWARD-compatible, así que el más alto acepta lo que aceptan los anteriores
        // — 00-protocol.md §5.
        if (_options.Validation?.Bundle?.SchemaUriFor(subject) is { Length: > 0 } fromBundle)
        {
            return fromBundle;
        }

        if (string.IsNullOrEmpty(_options.SchemaBaseUrl))
        {
            throw new EnvelopeException(
                $"no hay dataschema para \"{subject}\". Declara Schemas[\"{subject}\"], " +
                "SchemaBaseUrl, o pasa un bundle en Validation.Bundle (ConnectOptions) " +
                "(01-envelope.md §2)");
        }

        // Sin bundle ni mapa explícito solo se puede asumir el .0.0 del mayor. Es suficiente
        // para L2 —el atributo es informativo— pero no para L3 — 00-protocol.md §5.
        var baseUrl = _options.SchemaBaseUrl.TrimEnd('/');
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{baseUrl}/{parsed.Domain}/{parsed.Aggregate}/{parsed.Event}/{parsed.Major}.0.0.json");
    }

    // ─── subscribe ───────────────────────────────────────────────────────────

    /// <summary>
    /// Crea (o reutiliza) el durable consumer canónico y empieza a entregar.
    /// </summary>
    /// <param name="subject">Subject de NATS, 4 tokens en minúsculas.</param>
    /// <param name="handler">Handler idempotente. Volver sin excepción ACK-ea.</param>
    /// <param name="options">Ajustes opcionales de la suscripción.</param>
    /// <param name="cancellationToken">Gobierna la creación del consumidor, no la entrega.</param>
    /// <exception cref="ConsumerConfigMismatchException">
    /// El servidor aplicó una configuración distinta de la solicitada — requisito L2,
    /// 03-delivery.md §2.1.
    /// </exception>
    public async Task<IFluxSubscription> SubscribeAsync(
        string subject,
        FluxHandler handler,
        SubscribeOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);

        var parsed = Protocol.ParseSubject(subject);
        var subscribeOptions = options ?? new SubscribeOptions();

        // El filtro efectivo se resuelve ANTES de tocar el broker: si el aislamiento es
        // estricto y falta el tenant, la suscripción no debe llegar ni a crear el durable.
        var tenantFilter = TenantFilterPolicy.Require(
            subject, _options.TenantIsolation, subscribeOptions.TenantId, _options.TenantId);

        await EnsureStreamAsync(parsed.Domain, cancellationToken).ConfigureAwait(false);
        await EnsureDlqStreamAsync(parsed.Domain, cancellationToken).ConfigureAwait(false);

        // Cada tenant, su consumidor: uno compartido se reparte los eventos.
        var durable = subscribeOptions.Durable ?? Protocol.DurableName(_options.Service, subject, tenantFilter);
        if (subscribeOptions.Durable is null)
        {
            _metrics.Set(durable, Protocol.DurableName(_options.Service, subject));
        }

        var maxAckPending = subscribeOptions.MaxAckPending > 0
            ? subscribeOptions.MaxAckPending
            : Protocol.DefaultMaxAckPending;

        var requested = new ConsumerConfig(durable)
        {
            DurableName = durable,
            FilterSubject = subject,
            AckPolicy = ConsumerConfigAckPolicy.Explicit,
            // ack_wait DEBE ser backoff[0]: JetStream lo sobrescribe con ese valor sin
            // avisar. Ver 03-delivery.md §2.1 y Protocol.CanonicalBackoff.
            AckWait = Protocol.DefaultAckWait,
            MaxDeliver = Protocol.DefaultMaxDeliver,
            Backoff = Protocol.CanonicalBackoff.Select(ToNanos).ToArray(),
            MaxAckPending = maxAckPending,
            DeliverPolicy = ConsumerConfigDeliverPolicy.All,
            ReplayPolicy = ConsumerConfigReplayPolicy.Instant,
        };

        var stream = Protocol.StreamName(parsed.Domain);
        var hint = tenantFilter is not null && subscribeOptions.Durable is null
            ? TenantDurableHint(tenantFilter, $"\"consumes\": [{{ \"subject\": \"{subject}\", \"tenants\": [\"{tenantFilter}\"] }}]", "consumes[].tenants")
            : null;
        var consumer = await EnsureConsumerAsync(stream, durable, requested, cancellationToken, hint)
            .ConfigureAwait(false);

        // El servidor no siempre devuelve lo que se le pide. Requisito L2 — 03-delivery.md §2.1.
        ConsumerConfigVerifier.AssertHonored(
            durable,
            ConsumerConfigSnapshot.Canonical(maxAckPending),
            Snapshot(consumer.Info.Config));

        // El pull denegado NO da error y deja un consumidor inerte que parece sano: hay que
        // comprobarlo ANTES de devolver, no basta con registrarlo — 06-security.md §3.7.
        await EnsurePullAllowedAsync(stream, durable, cancellationToken, hint).ConfigureAwait(false);

        var subscription = new Subscription(this, subject, durable, stream);
        _subscriptions[subscription] = 0;
        async Task Verificar(CancellationToken token)
        {
            var actual = await _jetStream.GetConsumerAsync(stream, durable, token).ConfigureAwait(false);
            ConsumerConfigVerifier.AssertHonored(
                durable, ConsumerConfigSnapshot.Canonical(maxAckPending), Snapshot(actual.Info.Config));
            var filtro = actual.Info.Config.FilterSubject;
            if (!string.Equals(filtro, subject, StringComparison.Ordinal))
            {
                throw new ConsumerConfigMismatchException(
                    durable, [new ConfigDifference("filter_subject", subject, filtro ?? "(ninguno)")]);
            }
        }

        try
        {
            await subscription.StartAsync(handler, tenantFilter, Verificar, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await subscription.UnsubscribeAsync().ConfigureAwait(false);
            throw;
        }

        return subscription;
    }

    /// <summary>Lo que se le dice a quien no tiene declarado el durable de un tenant — 04-errors.md §5.</summary>
    internal static string TenantDurableHint(string tenant, string declaracion, string campo) =>
        $"Esta suscripción filtra por el tenant \"{tenant}\" y tiene su propio durable: el manifiesto tiene que declararlo en " +
        $"`{campo}` —{declaracion}— y hay que regenerar la ACL y ejecutar `flux provision` (06-security.md §3.0). Si el " +
        "servicio atiende a todos los tenants, no debe conectar con uno.";

    /// <summary>
    /// Traduce la config que devuelve el servidor al snapshot que sabe verificar
    /// <see cref="ConsumerConfigVerifier"/>.
    /// </summary>
    /// <remarks>
    /// Este método es la frontera: a partir de aquí no hay tipos de NATS. Es lo que permite
    /// probar la verificación L2 en un test unitario, sin broker.
    /// </remarks>
    // ⚠️ NATS.Net tipa las dos duraciones del mismo objeto de forma DISTINTA:
    //   ConsumerConfig.AckWait  → TimeSpan
    //   ConsumerConfig.Backoff  → ICollection<long> en NANOSEGUNDOS
    //
    // Y son precisamente los dos campos que el protocolo obliga a mantener iguales
    // (ack_wait == backoff[0], 03-delivery.md §2.1). Comparar un TimeSpan con un long
    // de nanos "parece" correcto y da 30 vs 30000000000 sin que nada avise, así que la
    // conversión se hace explícita y vive solo aquí: es la frontera de la capa 1 del
    // protocolo (00-protocol.md §3).
    private static long ToNanos(TimeSpan t) => t.Ticks * 100L;

    private static TimeSpan FromNanos(long nanos) => TimeSpan.FromTicks(nanos / 100L);

    internal static ConsumerConfigSnapshot Snapshot(ConsumerConfig config) => new()
    {
        AckWait = config.AckWait,
        MaxDeliver = (int)config.MaxDeliver,
        MaxAckPending = (int)config.MaxAckPending,
        AckPolicy = config.AckPolicy switch
        {
            ConsumerConfigAckPolicy.Explicit => "explicit",
            ConsumerConfigAckPolicy.All => "all",
            ConsumerConfigAckPolicy.None => "none",
            _ => "desconocida",
        },
        Backoff = config.Backoff?.Select(FromNanos).ToArray() ?? Array.Empty<TimeSpan>(),
    };

    // ─── despacho ────────────────────────────────────────────────────────────

    private async Task DispatchAsync(
        PulledMessage message,
        string subject,
        string durable,
        FluxHandler handler,
        string? tenantFilter,
        CancellationToken stopping,
        CancellationToken cancellationToken)
    {
        // NumDelivered empieza en 1 en la primera entrega, no en 0.
        var delivered = message.Metadata?.NumDelivered ?? 1;
        var attempt = delivered < 1 ? 1 : (int)delivered;
        var raw = message.Data ?? Array.Empty<byte>();

        // `NumPending` viene en los metadatos del propio mensaje: gratis y más fresco que el
        // sondeo, porque se actualiza en CADA entrega. Es una de las dos fuentes
        // obligatorias de la métrica.
        //
        // Pero NO sustituye al sondeo de PollPendingAsync: si el bucle del consumidor muere
        // dejan de llegar mensajes, y una métrica alimentada solo desde aquí se queda PLANA
        // en su último valor en vez de crecer — que es exactamente lo contrario de la señal
        // que hace falta (08-observability.md §2.3).
        if (message.Metadata is { } metadata)
        {
            _metrics.ConsumerPending(subject, durable, (long)metadata.NumPending);
        }

        // POISON se detecta ANTES del handler: el mensaje no es interpretable, así que el
        // handler nunca llega a verlo — 04-errors.md §1.3.
        FluxEvent evento;
        try
        {
            evento = Envelope.ParseEvent(raw);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            // Cualquier fallo al interpretar el mensaje es, por definición, POISON: no hay
            // CloudEvent que entregar al handler — 04-errors.md §1.3.
            await HandlePoisonAsync(message, subject, durable, raw, e, attempt, stopping).ConfigureAwait(false);
            return;
        }

        // Filtrar ANTES del handler: un evento de otro tenant no es un fallo y no es para
        // nosotros. Se confirma y se descarta — 09-multitenancy.md §3, punto 2. Tampoco se
        // contabiliza como consumido: no lo hemos consumido, lo hemos ignorado.
        if (tenantFilter is not null &&
            !string.Equals(evento.TenantId, tenantFilter, StringComparison.Ordinal))
        {
            await message.AckAsync().ConfigureAwait(false);
            return;
        }

        // El `WIP` lo envía el bucle, por este mensaje y por los que esperan detrás (PullLoop).
        var comienzo = Stopwatch.GetTimestamp();
        Exception? handlerError = null;
        var avisoFirma = false;
        try
        {
            var delivery = new Delivery(attempt, Protocol.DefaultMaxDeliver, subject, durable);

            // La firma se comprueba ANTES que nada: si el evento fue manipulado, su payload
            // puede validar perfectamente y aun así no ser del productor que dice ser. En
            // modo Require esto lanza una PoisonException que recorre exactamente la misma
            // ruta que un fallo del handler —clasificación, DLQ, métricas y term— porque un
            // camino aparte sería un segundo sitio donde arreglar el enrutado a la DLQ
            // — 07-signing.md §7.
            // En modo Warn se acepta, pero SE CUENTA (§7.1).
            avisoFirma = _options.Verifier?.CheckCode(evento) is not null;

            // L3 al consumir (opt-in): el evento es sintácticamente válido —ha llegado a
            // parsearse, así que no es POISON— pero incumple su contrato. Reintentarlo dará
            // exactamente el mismo resultado, así que la clasificación correcta es PERMANENT
            // y la declara la propia SchemaValidationException — 04-errors.md §1.2.
            //
            // Va DESPUÉS de la firma: si el evento fue manipulado, su payload puede validar
            // perfectamente y aun así no ser del productor que dice ser.
            if (_options.Validation is { OnConsume: true, Validator: { } consumeValidator })
            {
                consumeValidator.CheckRead(evento, subject);
            }

            // El contexto del evento entrante se instala aquí. En Go esto obliga a pasar el
            // ctx a mano hasta el Publish; AsyncLocal lo propaga solo, igual que el
            // AsyncLocalStorage de Node. Ver EventContext.cs.
            using (FluxContext.Push(FluxContext.FromEvent(evento)))
            {
                await handler(evento, delivery, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Se agotó la espera de la parada: ni confirmado ni a la DLQ, se reentregará.
            return;
        }
        catch (Exception e)
        {
            // Se captura TODO a propósito. En Go hace falta `recover` porque un pánico
            // mataría el proceso; en .NET cualquier excepción del handler es capturable, y
            // dejarla escapar mataría el bucle de consumo de ESTA suscripción. Un
            // consumidor muerto que parece vivo es peor que uno que se cae.
            handlerError = e;
        }

        if (handlerError is null)
        {
            await message.AckAsync().ConfigureAwait(false);
            // Una vez por evento, y el aviso de firma gana sobre el `ok`.
            _metrics.EventConsumed(
                subject, durable, avisoFirma ? ConsumeOutcome.InvalidSignature : ConsumeOutcome.Ok);
            _metrics.HandlerDuration(subject, durable, Elapsed(comienzo));
            return;
        }

        await ResolveFailureAsync(
            message, subject, durable, evento, attempt, handlerError, avisoFirma, comienzo, stopping)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Si hay que arrancar el sondeo de <c>num_pending</c> de una suscripción.
    /// </summary>
    /// <remarks>
    /// <see cref="TimeSpan.Zero"/> lo desactiva —lo permite explícitamente
    /// 08-observability.md §2.3— y sin sink de métricas no habría dónde escribir el gauge,
    /// así que la tarea tampoco se crea: quien no usa la métrica no paga por ella.
    /// <para>
    /// <c>internal</c> para poder probar la decisión sin broker, igual que
    /// <see cref="ConsumerConfigVerifier"/> permite probar la verificación L2.
    /// </para>
    /// </remarks>
    /// <param name="interval">El periodo configurado.</param>
    /// <param name="metrics">El sink de métricas efectivo.</param>
    /// <returns><see langword="true"/> si hay que sondear.</returns>
    internal static bool PendingPollEnabled(TimeSpan interval, IMetricsSink metrics) =>
        interval > TimeSpan.Zero && metrics is not NoMetrics;

    /// <summary>Segundos transcurridos desde una marca de <see cref="Stopwatch.GetTimestamp"/>.</summary>
    private static double Elapsed(long since) =>
        Stopwatch.GetElapsedTime(since).TotalSeconds;


    /// <summary>
    /// El motivo que lleva el aviso de un reintento. El texto de la excepción puede citar <c>data</c>: en un evento
    /// <c>confidential</c> o <c>restricted</c> se omite — 08-observability.md §6.
    /// </summary>
    internal static string RetryCause(FluxEvent evento, Exception error) =>
        evento.DataClassification is DataClassification.Confidential or DataClassification.Restricted
            ? error.GetType().Name + " (el mensaje se omite: el evento es " +
              evento.DataClassification.ToString().ToLowerInvariant() + ")"
            : error.Message;

    private async Task ResolveFailureAsync(
        PulledMessage message,
        string subject,
        string durable,
        FluxEvent evento,
        int attempt,
        Exception handlerError,
        bool avisoFirma,
        long comienzo,
        CancellationToken stopping)
    {
        var classification = _classifier.Classify(handlerError);

        // El presupuesto efectivo es el menor entre el del consumidor y el que la
        // clasificación imponga para ESTE error. Así un error desconocido agota su
        // presupuesto acotado sin recortar los 6 intentos de un ECONNRESET reconocido
        // — 04-errors.md §2.1.
        var budget = Classifier.EffectiveBudget(Protocol.DefaultMaxDeliver, classification);

        if (classification.Class == ErrorClass.Retryable && attempt < budget)
        {
            // Retraso explícito según el backoff canónico en vez de dejar expirar ack_wait:
            // no retiene la ranura de max_ack_pending 30 s de más.
            var delay = classification.RetryAfter
                        ?? Protocol.CanonicalBackoff[Math.Min(attempt - 1, Protocol.CanonicalBackoff.Count - 1)];

            _options.Logger?.Warn(
                "[flux] RETRYABLE " + classification.Code + " en " + subject +
                " (intento " + attempt.ToString(CultureInfo.InvariantCulture) + "/" +
                budget.ToString(CultureInfo.InvariantCulture) + "), reintento en " +
                delay.ToString(null, CultureInfo.InvariantCulture) + ": " + RetryCause(evento, handlerError));

            _metrics.EventRetried(subject, durable, attempt);
            await message.NakAsync(delay: delay).ConfigureAwait(false);
            return;
        }

        var reason = classification.Class.ToDlqReason();
        var dlqEvent = Envelope.ToDlqEvent(evento, new Envelope.DlqInfo(
            reason, attempt, durable, classification.Code + ": " + handlerError.Message));

        // Sin guardarlo no hay term(): terminar borraría el evento sin que esté en ningún sitio — 04-errors.md §3.1.
        var seq = message.Metadata?.Sequence.Stream ?? 0;
        var guardado = await DlqStore.StoreAsync(
            () => PublishToDlqAsync(
                subject,
                FitDlqEvent(dlqEvent, subject, seq, DlqMsgId(evento.Id, durable, seq), _connection.ServerInfo?.MaxPayload),
                DlqMsgId(evento.Id, durable, seq),
                caduca: true,
                CancellationToken.None),
            $"para {subject} (evento {evento.Id})",
            attempt,
            _options.DlqBudget,
            stopping,
            _options.Logger).ConfigureAwait(false);
        if (!guardado)
        {
            return;
        }

        _metrics.EventConsumed(
            subject,
            durable,
            avisoFirma ? ConsumeOutcome.InvalidSignature : MetricLabels.ConsumeOutcomeFor(reason, classification.Code));
        _metrics.EventDlq(subject, durable, reason, classification.Code);
        _metrics.HandlerDuration(subject, durable, Elapsed(comienzo));
        _options.OnDlq?.Invoke(new DlqEventInfo(subject, dlqEvent, classification));
        _options.Logger?.Error(
            "[flux] DLQ (" + reason.ToString().ToLowerInvariant() + ") " + classification.Code +
            " en " + subject + " tras " + attempt.ToString(CultureInfo.InvariantCulture) +
            " intento(s): " + handlerError.Message);

        await message.AckTerminateAsync().ConfigureAwait(false);
    }

    private async Task HandlePoisonAsync(
        PulledMessage message,
        string subject,
        string durable,
        byte[] raw,
        Exception error,
        int attempt,
        CancellationToken stopping)
    {
        _options.OnPoison?.Invoke(new PoisonInfo(subject, error, raw));

        _options.Logger?.Error($"[flux] POISON en {subject}: {error.Message}");

        var seq = message.Metadata?.Sequence.Stream ?? 0;
        var guardado = await DlqStore.StoreAsync(
            () => PublishRawToDlqAsync(subject, raw, durable, error.Message, seq, attempt, CancellationToken.None),
            $"el POISON de {subject} (secuencia {seq})",
            attempt,
            _options.DlqBudget,
            stopping,
            _options.Logger).ConfigureAwait(false);
        if (!guardado)
        {
            return; // no se termina lo que no se ha llegado a guardar
        }

        // El `code` es el estable de la clasificación (MALFORMED_JSON, WRONG_ATTRIBUTE_TYPE,
        // INVALID_SIGNATURE…), nunca el mensaje: un mensaje lleva ids y timestamps y su
        // cardinalidad infinita tumba el almacenamiento de métricas — 08-observability.md §2.2.
        var code = error is ClassifiedException classified ? classified.FluxCode : "POISON";
        _metrics.EventConsumed(subject, durable, MetricLabels.ConsumeOutcomeFor(DlqReason.Poison, code));
        _metrics.EventDlq(subject, durable, DlqReason.Poison, code);

        await message.AckTerminateAsync().ConfigureAwait(false);
    }

    /// <summary>Lleva la secuencia: sin ella, un evento reproducido que vuelve a fallar se descarta como duplicado del primero.</summary>
    private static string DlqMsgId(string id, string consumer, ulong seq) =>
        string.Create(CultureInfo.InvariantCulture, $"dlq-{id}-{consumer}-{seq}");

    /// <summary>
    /// Uno que con sus extensiones <c>dlq*</c> ya no cabe se guarda sin su <c>data</c>, con la referencia a dónde está el original.
    /// <c>PublishAsync</c> deja sitio para ellas: solo ocurre con un productor que no lo hace.
    /// </summary>
    /// <remarks>El broker cuenta las cabeceras en su <c>max_payload</c>: se les deja sitio (A-278).</remarks>
    private static FluxEvent FitDlqEvent(FluxEvent evento, string subject, ulong seq, string msgId, int? maxPayload)
    {
        // 128: la línea de versión, los nombres de las cabeceras y `Nats-TTL`.
        var limite = Math.Min(Protocol.MaxMessageBytes, maxPayload ?? Protocol.MaxMessageBytes) -
                     128 - System.Text.Encoding.UTF8.GetByteCount(msgId);
        if (Envelope.SerializeUnbounded(evento).Length <= limite)
        {
            return evento;
        }

        var data = JsonSerializer.SerializeToElement(
            new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["omitido"] = "data",
                ["stream"] = Protocol.StreamName(Protocol.ParseSubject(subject).Domain),
                ["seq"] = seq,
                ["bytes"] = System.Text.Encoding.UTF8.GetByteCount(evento.Data.GetRawText()),
            },
            Envelope.JsonOptions);
        return evento with { Data = data };
    }

    private async Task PublishToDlqAsync(
        string subject,
        FluxEvent dlqEvent,
        string msgId,
        bool caduca,
        CancellationToken cancellationToken)
    {
        var payload = Envelope.Serialize(dlqEvent);
        var headers = caduca ? TtlHeaders(dlqEvent.DataClassification) : null;
        var dlqSubject = Protocol.DlqSubject(subject);
        try
        {
            // Un «duplicado» es que ya estaba guardado: SendAsync vuelve sin error.
            await GuardAsync(
                new[] { dlqSubject },
                async token =>
                {
                    await Publisher.SendAsync(
                        _connection, dlqSubject, payload, msgId, headers, _options.PublishAttemptTimeout, token).ConfigureAwait(false);
                    return true;
                },
                "enrutar el evento a la DLQ",
                cancellationToken).ConfigureAwait(false);
        }
        catch (NatsJSApiException e) when (e.Error.ErrCode == TtlDisabled)
        {
            throw TtlNotProvisioned(Protocol.DlqStreamName(Protocol.ParseSubject(subject).Domain), dlqEvent, e);
        }
    }

    /// <summary>10166: el stream no tiene <c>allow_msg_ttl</c> y el broker rechaza el mensaje (A-260).</summary>
    private const int TtlDisabled = 10166;

    private static NatsHeaders? TtlHeaders(DataClassification? classification) =>
        Protocol.TtlSeconds(classification) is { } s
            ? new NatsHeaders { [Protocol.TtlHeader] = s.ToString(CultureInfo.InvariantCulture) }
            : null;

    // No se publica sin la cabecera: sería guardar 30 días lo que se prometió guardar 7.
    private NotProvisionedException TtlNotProvisioned(string stream, FluxEvent evento, Exception causa) =>
        new(
            ResourceKind.Stream,
            stream,
            null,
            _options.Service,
            "$JS.API.STREAM.UPDATE." + stream,
            causa,
            $"el stream \"{stream}\" no admite caducidad por mensaje (`allow_msg_ttl`), y un evento " +
            $"`{evento.DataClassification?.ToString().ToLowerInvariant()}` debe borrarse a las " +
            $"{Protocol.TtlSeconds(evento.DataClassification) / 3600} h (06-security.md §5). No se ha guardado. " +
            "Actualízalo con `flux provision <services.json>`, con credenciales de operación; no toca los mensajes que ya tiene.");

    /// <summary>La clasificación que declara un cuerpo que no es un evento válido, si se puede leer.</summary>
    private static DataClassification? DeclaredClassification(byte[] raw)
    {
        try
        {
            using var doc = JsonDocument.Parse(raw);
            return doc.RootElement.ValueKind == JsonValueKind.Object &&
                   doc.RootElement.TryGetProperty("dataclassification", out var c) &&
                   c.ValueKind == JsonValueKind.String
                ? c.GetString() switch
                {
                    "public" => DataClassification.Public,
                    "internal" => DataClassification.Internal,
                    "confidential" => DataClassification.Confidential,
                    "restricted" => DataClassification.Restricted,
                    _ => null,
                }
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// Guarda un mensaje ininterpretable.
    /// </summary>
    /// <remarks>
    /// Un POISON no tiene CloudEvent que preservar, así que se envuelve el cuerpo crudo en
    /// un envelope sintético del dominio <c>system</c>. Es la única excepción a la regla de
    /// "el mensaje de DLQ es el original íntegro": no había original que preservar.
    /// </remarks>
    private async Task PublishRawToDlqAsync(
        string subject,
        byte[] raw,
        string consumer,
        string error,
        ulong seq,
        int attempts,
        CancellationToken cancellationToken)
    {
        var eventId = Protocol.NewEventId().ToString();
        var now = Envelope.FormatTime(DateTimeOffset.UtcNow);

        var encoded = Convert.ToBase64String(raw);
        if (encoded.Length > MaxRawBase64Chars)
        {
            encoded = encoded[..MaxRawBase64Chars];
        }

        var data = JsonSerializer.SerializeToElement(
            new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["originalSubject"] = subject,
                ["rawBase64"] = encoded,
                ["rawBytes"] = raw.Length,
            },
            Envelope.JsonOptions);

        var envelope = new FluxEvent
        {
            SpecVersion = Protocol.SpecVersion,
            Id = eventId,
            Source = _source,
            Type = PoisonType,
            Time = now,
            DataContentType = Protocol.DataContentType,
            DataSchema = PoisonSchema,
            CorrelationId = eventId,
            TenantId = "system",
            ProducerVersion = _options.Version,
            // Lleva el cuerpo entero, así que hereda lo que diga de sí mismo; si no lo dice, puede ser también PII.
            DataClassification = DeclaredClassification(raw) ?? DataClassification.Confidential,
            DlqReason = DlqReason.Poison,
            DlqAttempts = attempts,
            DlqConsumer = consumer,
            DlqError = Text.TruncateUtf8Bytes(error, Envelope.MaxDlqErrorBytes),
            DlqTime = now,
            Data = data,
        };

        // El `id` es nuevo en cada intento: la identidad del mensaje es su secuencia, y con ella un reintento no lo duplica.
        var msgId = string.Create(
            CultureInfo.InvariantCulture,
            $"poison-{Protocol.StreamName(Protocol.ParseSubject(subject).Domain)}-{consumer}-{seq}");
        await PublishToDlqAsync(subject, envelope, msgId, caduca: true, cancellationToken).ConfigureAwait(false);
    }

    // ─── provisión de streams ────────────────────────────────────────────────

    private Task EnsureStreamAsync(string domain, CancellationToken cancellationToken)
    {
        var name = Protocol.StreamName(domain);
        return EnsureStreamAsync(
            name,
            () => new StreamConfig(name, new[] { domain + ".>" })
            {
                Storage = StreamConfigStorage.File,
                // LimitsPolicy: el stream retiene por edad, no hasta que alguien consuma. Un
                // consumidor lento no debe poder hacer crecer el disco sin límite.
                Retention = StreamConfigRetention.Limits,
                Discard = StreamConfigDiscard.Old,
                MaxAge = Protocol.StreamMaxAge,
                // Duplicates solo aplica a PUBLICACIONES. Ver Protocol.DuplicateWindow.
                DuplicateWindow = Protocol.DuplicateWindow,
                NumReplicas = _options.StreamReplicas,
                // Sin esto el broker rechaza un evento `confidential` — 06-security.md §5.
                AllowMsgTTL = true,
            },
            cancellationToken);
    }

    private Task EnsureDlqStreamAsync(string domain, CancellationToken cancellationToken)
    {
        // Prefijo `dlq.`, nunca sufijo: con sufijo encajaría con `<domain>.>` y el stream
        // principal capturaría sus propios muertos — 02-naming.md §3.1.
        var name = Protocol.DlqStreamName(domain);
        return EnsureStreamAsync(
            name,
            () => new StreamConfig(name, new[] { "dlq." + domain + ".>" })
            {
                Storage = StreamConfigStorage.File,
                Retention = StreamConfigRetention.Limits,
                Discard = StreamConfigDiscard.Old,
                // Más larga a propósito: la DLQ es material forense — 02-naming.md §3.3.
                MaxAge = Protocol.DlqStreamMaxAge,
                NumReplicas = _options.StreamReplicas,
                // Sin esto el broker rechaza un evento `confidential` — 06-security.md §5.
                AllowMsgTTL = true,
            },
            cancellationToken);
    }

    /// <summary>
    /// Crea el stream si no existe, y si existe lo deja TAL CUAL.
    /// </summary>
    /// <remarks>
    /// No se actualiza a propósito: un SDK que actualiza streams ajenos en cada arranque
    /// puede pisar en silencio la configuración que puso el equipo de plataforma (réplicas,
    /// límites, mirrors). En producción los streams los provisiona infraestructura; esto es
    /// una comodidad de desarrollo — 02-naming.md §3.2.
    /// </remarks>
    private async Task EnsureStreamAsync(
        string name,
        Func<StreamConfig> configFactory,
        CancellationToken cancellationToken)
    {
        if (_ensuredStreams.ContainsKey(name))
        {
            return;
        }

        var infoSubject = "$JS.API.STREAM.INFO." + name;
        try
        {
            await GuardAsync(
                new[] { infoSubject },
                token => _jetStream.GetStreamAsync(name, cancellationToken: token).AsTask(),
                "abrir el stream `" + name + "`",
                cancellationToken).ConfigureAwait(false);
        }
        // Solo «no existe» autoriza a crearlo. Cualquier otro fallo de la consulta —un permiso
        // denegado, un JetStream apagado— NO cae en el crear: el error que llegaría sería el de
        // crear, que no explica nada de lo que pasó de verdad. Una consulta denegada es
        // PERMISSION_DENIED (no se sabe si falta), no NOT_PROVISIONED — 04-errors.md §5.
        catch (NatsJSApiException e) when (IsNotFound(e, ResourceKind.Stream))
        {
            var createSubject = "$JS.API.STREAM.CREATE." + name;
            try
            {
                await GuardAsync(
                    new[] { createSubject },
                    token => _jetStream.CreateStreamAsync(configFactory(), token).AsTask(),
                    "crear el stream `" + name + "`",
                    cancellationToken).ConfigureAwait(false);
            }
            catch (PermissionDeniedException denied) when (denied.Operation == DeniedOperation.Publish &&
                                                          denied.DeniedSubject == createSubject)
            {
                // «Falta y no puedo crearlo»: la pareja crear → denegado Y consultar → no existe.
                throw new NotProvisionedException(
                    ResourceKind.Stream, name, null, _options.Service, denied.DeniedSubject, denied);
            }
            catch (NatsJSApiException)
            {
                // Otro proceso lo creó entre el GET y el CREATE. No es un error: la carrera
                // es benigna porque ambos piden la misma configuración.
            }
        }

        _ensuredStreams[name] = 0;
    }

    /// <summary>
    /// Toma el consumidor durable si existe y, solo si no existe, lo crea — <b>info antes de
    /// crear</b> — 06-security.md §3.4.
    /// </summary>
    /// <remarks>
    /// En producción lo aprovisiona <c>flux provision</c>, y entonces el SDK no necesita permiso de
    /// creación: intentar crear primero provocaba una denegación espuria en cada arranque. Que ya
    /// exista con otra configuración no es un error de aquí: lo decide
    /// <see cref="ConsumerConfigVerifier"/>. Si no existe y crearlo está DENEGADO, no es un fallo de
    /// red ni un timeout: es que nadie lo aprovisionó — <see cref="NotProvisionedException"/>.
    /// </remarks>
    internal async Task<INatsJSConsumer> EnsureConsumerAsync(
        string stream,
        string durable,
        ConsumerConfig requested,
        CancellationToken cancellationToken,
        string? hint = null)
    {
        var infoSubject = $"$JS.API.CONSUMER.INFO.{stream}.{durable}";
        // El filtro del durable que ya existe se compara antes de crear nada y sin tocarlo: es de otro subject y
        // su suscripción dejaría de recibir sin que nada fallara (A-262).
        async Task<INatsJSConsumer> Info(CancellationToken token)
        {
            var existente = await _jetStream.GetConsumerAsync(stream, durable, token).ConfigureAwait(false);
            var varios = existente.Info.Config.FilterSubjects?.ToList() ?? [];
            var filtro = existente.Info.Config.FilterSubject ?? (varios.Count == 1 ? varios[0] : null);
            if (requested.FilterSubject is { } pedido && !string.Equals(filtro, pedido, StringComparison.Ordinal))
            {
                throw new ConsumerConfigMismatchException(
                    durable, [new ConfigDifference("filter_subject", pedido, filtro ?? "(ninguno)")]);
            }

            return existente;
        }

        var attempt = $"consultar el consumidor `{durable}` del stream `{stream}`";

        try
        {
            return await GuardAsync(new[] { infoSubject }, Info, attempt, cancellationToken, hint).ConfigureAwait(false);
        }
        catch (NatsJSApiException e) when (IsNotFound(e, ResourceKind.Consumer))
        {
            // No existe: se intenta crearlo (desarrollo, o una ACL amplia).
        }

        var createSubject = $"$JS.API.CONSUMER.CREATE.{stream}.{durable}.{requested.FilterSubject}";
        try
        {
            return await GuardAsync(
                new[] { createSubject },
                token => _jetStream.CreateConsumerAsync(stream, requested, token).AsTask(),
                $"crear el consumidor `{durable}` del stream `{stream}`",
                cancellationToken,
                hint).ConfigureAwait(false);
        }
        catch (PermissionDeniedException denied) when (denied.Operation == DeniedOperation.Publish &&
                                                      denied.DeniedSubject == createSubject)
        {
            throw new NotProvisionedException(
                ResourceKind.Consumer, durable, stream, _options.Service, denied.DeniedSubject, denied, hint: hint);
        }
        catch (NatsJSApiException)
        {
            // Otra instancia del servicio pudo crearlo entre la pregunta y la creación.
            return await GuardAsync(new[] { infoSubject }, Info, attempt, cancellationToken, hint).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Comprueba que el servicio PUEDE pedir mensajes de su consumidor, o falla con
    /// <see cref="PermissionDeniedException"/> nombrando el subject denegado.
    /// </summary>
    /// <remarks>
    /// <b>Por qué una sonda y no esperar al primer pull.</b> Un pull denegado no da error: el servidor
    /// descarta el mensaje y manda un <c>-ERR</c> aparte (A-20). NATS.Net publica el primer pull desde
    /// una tarea de fondo, sin orden respecto a quien llama (A-212): mirar «un poco después» es una
    /// carrera, y la detección NO DEBE depender de un temporizador fijo. Lo determinista es no
    /// depender del pull de la librería: se pregunta lo mismo sobre <b>el mismo subject</b>
    /// (<c>$JS.API.CONSUMER.MSG.NEXT.&lt;stream&gt;.&lt;durable&gt;</c>) con una petición propia y se compite
    /// su respuesta con la denegación. El cuerpo es un JSON truncado, <c>{</c>, <b>a propósito</b>: el
    /// servidor lo contesta <c>400 Bad Request</c> al instante, sin apuntar la petición como pendiente
    /// y sin sacar ningún mensaje del consumidor (cualquier pull válido podría llevarse uno, que
    /// quedaría sin ack hasta <c>ack_wait</c>). Medido: 400 en ~11 ms con el permiso, y sin respuesta
    /// más un <c>-ERR</c> sin él.
    /// <para>
    /// Si la sonda no obtiene ni respuesta ni denegación (el broker no contesta, o contesta algo
    /// inesperado) NO se falla: se avisa por el logger y se sigue. No poder comprobarlo no es lo mismo
    /// que estar denegado.
    /// </para>
    /// </remarks>
    internal async Task EnsurePullAllowedAsync(
        string stream, string durable, CancellationToken cancellationToken, string? hint = null)
    {
        var subject = $"$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}";
        // Una denegación de un intento anterior sobre este durable no debe condenar a este.
        _denials.Forget(subject);

        try
        {
            var reply = await GuardAsync(
                new[] { subject },
                token => _connection.RequestAsync<byte[], byte[]>(
                    subject,
                    new byte[] { (byte)'{' },
                    replyOpts: new NatsSubOpts { Timeout = PullProbeTimeout },
                    cancellationToken: token).AsTask(),
                $"pedir mensajes del consumidor `{durable}` del stream `{stream}` (sin ese permiso el " +
                "consumidor se quedaría inerte, sin recibir nada y sin ningún error)",
                cancellationToken,
                hint).ConfigureAwait(false);

            if (reply.Headers?.Code != 400)
            {
                _options.Logger?.Warn(
                    $"[flux] no se pudo comprobar el permiso de pull de `{durable}` en `{stream}`: la sonda no " +
                    $"obtuvo el 400 esperado (respuesta {reply.Headers?.Code}). Si la ACL no concede `{subject}`, " +
                    "el consumidor se quedará inerte y solo lo dirá este logger");
            }
        }
        catch (Exception e) when (e is NatsException or TimeoutException)
        {
            _options.Logger?.Warn(
                $"[flux] no se pudo comprobar el permiso de pull de `{durable}` en `{stream}`: la sonda no obtuvo " +
                $"respuesta ({e.GetType().Name}). Si la ACL no concede `{subject}`, el consumidor se quedará " +
                "inerte y solo lo dirá este logger");
        }
    }

    /// <summary>Cuánto espera la sonda del pull. Una respuesta o una denegación llegan en ~1 ms.</summary>
    private static readonly TimeSpan PullProbeTimeout = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Ejecuta una operación contra el broker <b>y</b> vigila una denegación que la invalide — ver
    /// Denials.cs.
    /// </summary>
    /// <remarks>
    /// Gana la primera: la respuesta del broker, o la denegación de alguno de los
    /// <paramref name="subjects"/> publicados —o de la suscripción al inbox, sin la cual la respuesta
    /// no podría llegar nunca—. Una denegación llega en milisegundos; sin esta carrera, el mismo fallo
    /// es un timeout de 5 a 10 s.
    /// </remarks>
    /// <exception cref="PermissionDeniedException">El broker denegó alguno de esos subjects.</exception>
    internal async Task<T> GuardAsync<T>(
        IReadOnlyCollection<string> subjects,
        Func<CancellationToken, Task<T>> operation,
        string attempt,
        CancellationToken cancellationToken,
        string? hint = null)
    {
        // Sin suscripción al inbox ninguna respuesta puede llegar: no tiene sentido esperarla.
        if (_denials.InboxDenial is { } inbox)
        {
            throw Denied(inbox, attempt);
        }

        using var watch = _denials.StartWatch(d =>
            d.Action == DeniedAction.Publish
                ? subjects.Contains(d.Subject)
                : d.Subject.StartsWith(_inboxPrefix + ".", StringComparison.Ordinal));
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        var work = operation(cts.Token);
        var first = await Task.WhenAny(work, watch.Denied).ConfigureAwait(false);
        if (ReferenceEquals(first, work))
        {
            return await work.ConfigureAwait(false);
        }

        // Gana la denegación. La operación se cancela y su fallo (que será un timeout o una
        // cancelación) se observa para que no quede como excepción sin atender.
        await cts.CancelAsync().ConfigureAwait(false);
        _ = work.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        throw Denied(await watch.Denied.ConfigureAwait(false), attempt, hint);
    }

    private PermissionDeniedException Denied(Denial denial, string attempt, string? hint = null) =>
        new(
            _options.Service,
            denial.Action == DeniedAction.Publish ? DeniedOperation.Publish : DeniedOperation.Subscribe,
            denial.Subject,
            attempt,
            hint is null
                ? null
                : PermissionDeniedException.DefaultHint(
                    denial.Action == DeniedAction.Publish ? DeniedOperation.Publish : DeniedOperation.Subscribe,
                    denial.Subject) + " " + hint);

    /// <summary>
    /// Una denegación que NO tiene a nadie esperándola: un <c>ack</c>, un WIP o el pull de un
    /// consumidor que ya estaba en marcha. Son publicaciones sueltas: sin esto no dejan rastro.
    /// </summary>
    /// <remarks>
    /// Sin permiso de ack, cada evento se procesa bien y se REENTREGA cada <c>ack_wait</c> para
    /// siempre, sin ningún error; sin permiso de pull, el consumidor no recibe nada y parece sano. Dos
    /// fallos de configuración que se manifiestan como «no pasa nada». Se avisa UNA vez por subject
    /// — 06-security.md §3.7.
    /// </remarks>
    private void ReportDenial(Denial denial)
    {
        if (!_denials.FirstTime(denial))
        {
            return;
        }

        var subject = denial.Normalized();
        var efecto = subject.StartsWith("$JS.ACK.", StringComparison.Ordinal)
            ? " Sin permiso de ack, cada evento se procesa y se REENTREGA cada ack_wait, sin fin y sin error."
            : subject.StartsWith("$JS.API.CONSUMER.MSG.NEXT.", StringComparison.Ordinal)
                ? " Sin permiso de pull, el consumidor no recibe nada y parece sano."
                : string.Empty;

        _options.Logger?.Error(
            "[flux] el broker denegó " + (denial.Action == DeniedAction.Publish ? "publicar en" : "suscribirse a") +
            " \"" + subject + "\" a \"" + _options.Service + "\": falta ese permiso en su ACL." + efecto +
            " (06-security.md §3)");
    }

    private static bool IsNotFound(NatsJSApiException e, ResourceKind kind) =>
        e.Error.ErrCode == (kind == ResourceKind.Stream ? 10059 : 10014) ||
        (e.Error.Code == 404 && e.Error.ErrCode == 0);

    // ─── ciclo de vida ───────────────────────────────────────────────────────

    internal void Forget(Subscription subscription)
    {
        _subscriptions.TryRemove(subscription, out _);
        _metrics.Forget(subscription.Durable);
    }

    /// <summary>Detiene todas las suscripciones y cierra la conexión.</summary>
    /// <remarks>
    /// Los mensajes sin ack en el momento del cierre se reentregarán, y eso es correcto: es
    /// exactamente el caso que cubre la idempotencia — 03-delivery.md §6.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        _closing = true;
        // A la vez: el tope de la parada es uno, no uno por suscripción.
        await Task.WhenAll(
                _subscriptions.Keys.Select(x => x.UnsubscribeAsync())
                    .Concat(_tracked.Values.ToList().Select(stop => stop())))
            .ConfigureAwait(false);

        _tracked.Clear();

        _subscriptions.Clear();
        _metrics.ConnectionState(Flux.ConnectionState.Disconnected);
        await _connection.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Una suscripción viva y su bucle de consumo.</summary>
    internal sealed class Subscription : IFluxSubscription
    {
        private readonly FluxBus _bus;
        private readonly string _stream;
        private readonly CancellationTokenSource _cts = new();
        private PullLoop? _loop;
        private Task? _pendingPoll;
        private int _stopped;

        internal Subscription(FluxBus bus, string subject, string durable, string stream)
        {
            _bus = bus;
            Subject = subject;
            Durable = durable;
            _stream = stream;
        }

        /// <inheritdoc />
        public string Subject { get; }

        /// <inheritdoc />
        public string Durable { get; }

        internal async Task StartAsync(
            FluxHandler handler, string? tenantFilter, Func<CancellationToken, Task> verify, CancellationToken cancellationToken)
        {
            PullLoop? loop = null;
            loop = new PullLoop(
                _bus,
                _stream,
                Durable,
                $"la suscripción a {Subject}",
                (m, ct) => _bus.DispatchAsync(m, Subject, Durable, handler, tenantFilter, loop!.Stopping, ct),
                verify);
            _loop = loop;
            await loop.StartAsync(cancellationToken).ConfigureAwait(false);

            // Segunda fuente de flux_consumer_pending. Ver PollPendingAsync y
            // 08-observability.md §2.3.
            if (PendingPollEnabled(
                    _bus._options.PendingPollInterval, _bus._options.Metrics ?? NoMetrics.Instance))
            {
                _pendingPoll = Task.Run(PollPendingAsync, CancellationToken.None);
            }
        }

        /// <summary>
        /// Sondea el <c>num_pending</c> del consumidor cada
        /// <see cref="ConnectOptions.PendingPollInterval"/>.
        /// </summary>
        /// <remarks>
        /// <c>flux_consumer_pending</c> tiene DOS fuentes y un SDK DEBE usar las dos, porque
        /// cada una falla justo donde la otra sirve (08-observability.md §2.3):
        /// <list type="bullet">
        /// <item><description>
        /// Los <b>metadatos</b> del mensaje entregado son gratis y frescos en cada evento,
        /// pero fallan cuando <b>no llegan mensajes</b> — que es exactamente el caso que
        /// importa. Si el bucle del consumidor muere, el gauge se queda plano en su último
        /// valor: un panel mostraría una línea horizontal, indistinguible de "no pasa nada".
        /// </description></item>
        /// <item><description>
        /// El <b>sondeo</b> cuesta una petición cada ~15 s y sigue corriendo aunque no se
        /// entregue nada. Es el que reporta el pending creciente. Ésa es la señal.
        /// </description></item>
        /// </list>
        /// </remarks>
        private async Task PollPendingAsync()
        {
            try
            {
                using var timer = new PeriodicTimer(_bus._options.PendingPollInterval);
                while (await timer.WaitForNextTickAsync(_cts.Token).ConfigureAwait(false))
                {
                    try
                    {
                        // Se pide el consumidor de nuevo en vez de refrescar el que está
                        // consumiendo: así el sondeo no toca en absoluto el objeto del que
                        // depende la entrega. `NumPending` es `ulong` en el modelo de
                        // NATS.Net y el gauge del protocolo es un entero con signo.
                        var consumidor = await _bus._jetStream
                            .GetConsumerAsync(_stream, Durable, _cts.Token)
                            .ConfigureAwait(false);

                        _bus._metrics.ConsumerPending(Subject, Durable, (long)consumidor.Info.NumPending);
                    }
                    catch (Exception e) when (e is not OperationCanceledException)
                    {
                        // Un fallo del sondeo NO DEBE afectar al consumo: esto es telemetría
                        // (08-observability.md §2.3). Y se captura DENTRO del bucle a
                        // propósito: si escapara, un corte de red de dos segundos apagaría
                        // el sondeo para siempre y la métrica dejaría de emitirse sin que
                        // nada lo dijera — que es justo el fallo que esta métrica existe
                        // para que no ocurra.
                        _bus._options.Logger?.Warn(
                            $"[flux] no se pudo sondear num_pending de {Durable}: {e.Message}");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Unsubscribe o cierre del bus. Salida normal.
            }
        }

        /// <inheritdoc />
        public async Task UnsubscribeAsync()
        {
            var primera = Interlocked.Exchange(ref _stopped, 1) == 0;
            if (primera)
            {
                await _cts.CancelAsync().ConfigureAwait(false);
            }

            if (_loop is not null)
            {
                await _loop.StopAsync().ConfigureAwait(false);
            }

            if (!primera)
            {
                return;
            }

            if (_pendingPoll is not null)
            {
                await _pendingPoll.ConfigureAwait(false);
            }

            _bus.Forget(this);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync() => await UnsubscribeAsync().ConfigureAwait(false);
    }
}
