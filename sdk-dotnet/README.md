# flux SDK para .NET

Cliente del **flux Event Protocol v1** — CloudEvents 1.0 sobre NATS JetStream.
Nivel de conformidad: **L3**, con la validación de esquema **opt-in**; sin activarla, el
SDK se comporta exactamente como en L2 y no instala nada de más.

El contrato normativo vive en [`specification/`](../specification/); si algo de este
README diverge de la spec, manda la spec.

```bash
dotnet add package Flux
dotnet add package Flux.Signing      # solo si vas a firmar o verificar eventos
dotnet add package Flux.Validation   # solo si vas a validar contra JSON Schema (L3)
```

Requiere **.NET 8** o superior, `NATS.Net` 2.5+ (el cliente oficial de segunda
generación: namespaces `NATS.Client.Core` / `NATS.Client.JetStream`, no el paquete
`NATS.Client` en mantenimiento) y `System.Text.Json`.

> **`Flux.Signing` es un paquete aparte, y es opt-in.** Ed25519 **no existe en la BCL de
> .NET 8**, así que la firma —una extensión *opcional* del protocolo cuyo default es
> `off`— necesita una librería de criptografía. Meterla en el paquete base castigaría a
> todo servicio que solo quiere publicar un evento sin firmar. Ver §"Firma de eventos".

---

## Publicar

```csharp
using Flux;

await using var bus = await FluxBus.ConnectAsync(new ConnectOptions
{
    Servers       = "nats://localhost:4222",
    Service       = "pedidos-api",
    Environment   = "produccion",
    Version       = "3.4.1",
    TenantId      = "acme",
    SchemaBaseUrl = "https://schemas.internal",
});

await bus.PublishAsync(
    "pedidos.pedido.v1.creado",
    new
    {
        pedidoId         = "ped-123",
        clienteId        = "cli-987",
        aggregateVersion = 1,
        totalCents       = 9990,      // entero en la unidad mínima, nunca decimal ni float
        moneda           = "EUR",
    },
    new PublishOptions { AggregateId = "ped-123" });
```

**Solo escribes subject, `data` y opcionalmente `AggregateId`.** El SDK rellena `id`
(UUIDv7), `source`, `time`, `specversion`, `type`, `dataschema`, `correlationid`,
`causationid`, `producerversion` y `traceparent`. Si tu código asigna alguno de esos a
mano, está mal — [01-envelope.md §5](../specification/01-envelope.md).

> ⚠️ `AggregateId` es el atributo `subject` de CloudEvents (`"ped-123"`), **no** el
> subject de NATS. Son dos cosas distintas con el mismo nombre y confundirlas es el error
> más frecuente al adoptar CloudEvents sobre NATS.

## Consumir

```csharp
await using var suscripcion = await bus.SubscribeAsync(
    "pedidos.pedido.v1.creado",
    async (evento, entrega, ct) =>
    {
        var pedido = evento.DataAs<PedidoCreado>();   // desajuste de tipo → PERMANENT

        if (await YaProcesado(evento.Id, ct)) return; // idempotencia: OBLIGATORIA

        try
        {
            await HacerElTrabajo(pedido, ct);
        }
        catch (HttpRequestException e)
        {
            throw new RetryableException("proveedor caído", innerException: e);
        }

        await MarcarProcesado(evento.Id, ct);
        // volver del handler == ack explícito
    });
```

- **Volver del handler ACK-ea.** Lanzar clasifica el error y produce `nak`, `term` o
  `term`+alerta. El SDK **nunca** confirma antes de que el handler termine.
- **Todo handler DEBE ser idempotente.** La garantía es *at-least-once*: los duplicados
  llegan, no son un fallo. Elige una de las tres estrategias de
  [03-delivery.md §4](../specification/03-delivery.md).
- **Nunca asumas orden.** Incluye `aggregateVersion` en `data` y filtra con
  `WHERE aggregate_version < $n`.
- Un `PublishAsync` desde dentro del handler **hereda solo** `correlationid`,
  `causationid`, `tenantid` y `traceparent`. No hay nada que pasar: ver §"Contexto".

## Entrega, parada y publicación: lo que hace y lo que cambia si ya usabas el SDK

**Lo que hace** ([03-delivery.md](../specification/03-delivery.md), [04-errors.md §3](../specification/04-errors.md)):

- Pide por lotes que quepan en ~1 s de handler (1 al empezar, 100 como máximo), envía `WIP` por **todo** lo que tiene en la mano y reabre el consumo, avisando, si el durable desaparece.
- `DisposeAsync`/`UnsubscribeAsync` dejan de pedir, esperan al handler en curso y a su `ack` (25 s como máximo) y devuelven con `nak` lo pedido y no empezado. Terminan también con el broker caído.
- Si la DLQ no contesta, insiste; en la última entrega, hasta guardarlo o hasta que se pare el servicio. La copia que no cabe va sin `data`, con `{omitido, stream, seq, bytes}`.
- `PublishAsync` sin conexión espera 5 s y falla con `NOT_CONNECTED`; con el acuse perdido repite los mismos bytes hasta 60 s y, si no llega a saberlo, falla con `PUBLISH_UNKNOWN` (puede haberse publicado).
- Con L3 al leer, un MINOR que no está en el bundle se valida con el más alto del mismo mayor, en modo lector ([05-compatibility.md §2](../specification/05-compatibility.md)).

**Lo que cambia para quien ya lo usaba:**

- Cada tenant tiene su durable (`…__<tenant>`): **hay que declararlo** en `consumes[].tenants` / `watches[].tenants` y volver a aprovisionar. La etiqueta `consumer` de las métricas sigue sin el tenant.
- Un durable existente con otro `filter_subject` es `ConsumerConfigMismatchException`; no se toca.
- El `signkeyid` tiene que ser `<servicio>-<n>` del servicio de `source`; con una clave ajena, `ConnectAsync` falla y al consumir es POISON `SIGNING_KEY_MISMATCH`.
- `confidential` y `restricted` se publican con `Nats-TTL`: los streams necesitan `allow_msg_ttl` (`flux provision`) o la publicación es `NOT_PROVISIONED`.
- `PublishAsync` rechaza un evento de más de 1 040 384 bytes.
- El token del handler ya no se cancela al cerrar: solo si sigue en marcha pasados los 25 s.
- `watch` acepta `Replica` (0–999): úsalo si cada copia guarda su propia réplica.
- Si implementas `IEventValidator` a mano, `CheckRead` valida como `Check` mientras no lo redefinas.

**Lo que no hace o no está probado:** con latencia de red real solo está probada la parada con 400 ms de retardo en un intermediario; no hay pruebas con un cluster. Un broker que tarde más de 2 s
en contestar a una petición de pull hace que se vuelva a pedir antes de tiempo.

## Errores

```csharp
throw new RetryableException("proveedor 503", retryAfter: TimeSpan.FromSeconds(5));
throw new PermanentException("pedido ya cancelado", code: "PEDIDO_YA_CANCELADO");
```

| Clase | Qué es | Acción |
|---|---|---|
| `ErrorClass.Retryable` | Timeout, ECONNRESET, HTTP 429/502/503/504 | `nak` + backoff |
| `ErrorClass.Permanent` | Falla el schema, regla de negocio, HTTP 400/403/404/422 | `term` + DLQ inmediato |
| `ErrorClass.Poison` | JSON malformado, falta atributo CloudEvents | `term` + DLQ + alerta |

**Default de lo desconocido: `RETRYABLE` con presupuesto acotado de 2 entregas**
([04-errors.md §2.1](../specification/04-errors.md)).

```
Error reconocido como transitorio (ECONNRESET, 503) → 6 entregas, hasta 51 min
Error desconocido                                   → 2 entregas, ~30 s
Error reconocido como permanente (400, 422)         → 1 entrega, sin espera
```

Las dos opciones obvias fallan cada una en un extremo: `Permanent` manda a la DLQ un
evento válido por un hipo de red y alguien lo reproduce a mano; `Retryable` completo
atasca la cola 51 minutos y el modo de fallo se amplifica con cada mensaje siguiente. El
acotado cuesta 30 segundos de latencia sobre los permanentes genuinos y elimina ambos
problemas — no es un punto medio, es estrictamente mejor.

El presupuesto **no** se configura en `max_deliver`: eso es por consumidor, no por
mensaje, y bajarlo a 2 recortaría también los reintentos de los `RETRYABLE` reconocidos.
El clasificador rellena `Classification.MaxAttempts` solo para los errores desconocidos y
el runtime aplica `Classifier.EffectiveBudget(max_deliver, clasificación)` a ese error
concreto.

```csharp
Classifier = new ClassifierOptions
{
    UnknownErrorPolicy = UnknownPolicy.RetryableBounded, // o Permanent / Retryable
    UnknownRetryBudget = 2,
    TimeoutPolicy      = ErrorClass.Retryable,
    Rules = new Func<Exception, Classification?>[]
    {
        e => e is NpgsqlException { SqlState: "40P01" }   // deadlock
            ? new Classification(ErrorClass.Retryable, "DEADLOCK")
            : null,
    },
}
```

Para que el clasificador reconozca un status HTTP no hace falta hacer nada: lee
`HttpRequestException.StatusCode`, que rellena `HttpClient` desde .NET 5. Si envuelves los
fallos de tu cliente en un tipo propio, implementa `IHttpStatusError` (o usa
`HttpStatusException`).

> ⚠️ **`RetryAfter` es una sugerencia para el PRIMER reintento, y solo para él.** Con
> `backoff` configurado —y flux lo configura siempre— JetStream honra el delay del `nak` en
> la primera reentrega y a partir de la segunda impone el array `backoff`, **sin devolver
> error ni avisar** ([03-delivery.md §2.2](../specification/03-delivery.md), medido contra
> NATS 2.14.5):
>
> ```
> SIN backoff:  0ms → 300ms → 600ms  → 900ms     ← el delay se honra siempre
> CON backoff:  0ms → 300ms → 5300ms → 15300ms   ← solo la primera vez
> ```
>
> Un `Retry-After: 5` de un proveedor acorta el primer reintento y nada más: los siguientes
> seguirán 1 m, 5 m, 15 m, 30 m. No construyas lógica que dependa de que se respete más
> allá de la primera vez.

## Validación L3 (paquete `Flux.Validation`, opcional)

Nivel **L3** de [00-protocol.md §5](../specification/00-protocol.md): el SDK resuelve y
valida el `dataschema` **antes de publicar**, y `PublishAsync` **falla** si el payload no
cumple su propio esquema.

Sin esto, un productor puede publicar un payload que viola su contrato y nadie se entera
hasta que un consumidor —posiblemente de otro equipo, otro lenguaje y otra semana— se
atraganta: el error aparece lejísimos de su causa. Validar al publicar lo convierte en un
fallo del servicio que lo provocó.

```csharp
using Flux;

await using var bus = await FluxBus.ConnectAsync(new ConnectOptions
{
    // …
    Validation = new ValidationOptions
    {
        Mode      = ValidationMode.Strict,                         // Off (default) | Warn | Strict
        Bundle    = SchemaBundle.FromFile("schemas/bundle.json"),
        OnConsume = true,                                          // opcional
    }.WithSchemaValidator(),                                       // ← lo aporta Flux.Validation
});
```

| Modo | Al publicar | Cuándo |
|---|---|---|
| `Off` (default) | no valida | L2. Coste cero: ni se compila un esquema. |
| `Warn` | registra en `ConnectOptions.Logger` y publica | Introducir L3 en un ecosistema en marcha sin romper a nadie el primer día. |
| `Strict` | **lanza `SchemaValidationException`** | L3 de verdad. |

- **Reporta TODOS los errores**, no solo el primero (`SchemaValidationException.Errors`).
  De uno en uno, arreglar un payload con tres campos mal cuesta tres despliegues.
- `OnConsume = true` valida también al consumir. Un fallo ahí es **PERMANENT**, no
  RETRYABLE: el evento es sintácticamente correcto pero incumple su contrato, y reintentarlo
  seis veces da el mismo resultado bloqueando la cola 51 minutos para nada.
- La métrica lo etiqueta `outcome="invalid_schema"` —al publicar y al consumir— mientras que
  el `dlqreason` del evento sigue siendo `permanent`, que es el enum cerrado de
  [04-errors.md §1](../specification/04-errors.md).
- Pasar el `Bundle` **también resuelve el `dataschema` exacto** de cada subject: el MINOR
  real, no el `.0.0` que se asume sin él.
- Con `Mode` distinto de `Off` y sin `Validator`, `ConnectAsync` **falla al arrancar**
  diciendo qué paquete falta. Descubrir en la primera publicación que la validación que
  creías tener encendida no existía es peor que no tenerla.

### El bundle es un dato, no una descarga

El `dataschema` es una URI, pero un SDK L3 **NO DEBE resolverla por red** al publicar
(00-protocol.md §5). Validar está en la ruta caliente —una petición por evento es
inaceptable— y una caché con TTL abre una ventana en la que dos servicios validan contra
versiones distintas del mismo esquema: eso no produce un error, produce dos verdades.

Los esquemas se empaquetan con `node scripts/bundle-schemas.mjs` y se despliegan **con el
servicio**, así que la versión del esquema queda clavada a la versión del servicio — que es
justo lo que `producerversion` promete poder acotar.

`SchemaValidator` no descarga nada: registra los esquemas del bundle en un `SchemaRegistry`
**local** (no el global de la librería, para que dos buses del mismo proceso no se pisen) y
deja el `Fetch` de JsonSchema.Net como viene, que por defecto devuelve `null` en vez de
bajar la URI. Un `$ref` a algo que no está en el bundle es un error explícito en el
arranque, no una petición HTTP silenciosa.

### Por qué es un paquete aparte, y qué librería

**`System.Text.Json` no valida JSON Schema.** Trae `JsonDocument`, `JsonNode` y
serialización, pero no hay evaluador de esquemas en la BCL de .NET 8: hace falta un paquete.
Es la misma situación que con Ed25519 (§"Firma"), y se resuelve igual — con un paquete
opt-in, para que el paquete `Flux` siga dependiendo solo de `NATS.Net` y `System.Text.Json`.

Se elige **`JsonSchema.Net` 8.0.5** (json-everything), la implementación de referencia de
2020-12 en .NET. Las alternativas no sirven aquí:

- **NJsonSchema** está anclado en draft-07. Y el fallo no se manifiesta como "versión no
  soportada": se manifiesta como *no encuentro el esquema `.../2020-12/schema`*, que manda
  al operador a buscar un fichero que no existe. La spec avisa de esta trampa por su nombre.
- **Corvus.JsonSchema** es un **generador de código**: exige los esquemas en tiempo de
  compilación, lo que hace imposible el bundle desplegado con el servicio.

⚠️ **Versión clavada a 8.0.5, y no por costumbre.** La serie **9.x cambia la licencia del
binario**: el código sigue siendo MIT, pero los paquetes 9.x se publican en NuGet bajo el
*Open Source Maintenance Fee* EULA, que cobra una cuota mensual a quien los use en actividad
con ingresos ≥ 10.000 USD anuales. 8.0.5 es la última con licencia MIT limpia en el paquete.
Un SDK de protocolo no debe imponer una obligación de pago a quien solo activa la validación;
quien quiera la 9.x puede subirla en su propio proyecto a sabiendas.

**Coste real de la dependencia** (lo que entra al añadir `Flux.Validation`):

```
JsonSchema.Net 8.0.5 → JsonPointer.Net 6.0.1 → Json.More.Net 2.2.0
                                             → Humanizer.Core 3.0.1
```

Cuatro paquetes, uno de ellos Humanizer. Por eso están aquí y no en `Flux`: un servicio en
L2 no debe pagar nada de esto.

> **Divergencia con Java, y es del ecosistema, no del port.** Allí la validación L3 es una
> `<dependency>` marcada `<optional>true</optional>` dentro del **mismo** artefacto: Maven
> permite que una dependencia no se propague a quien consume la librería. NuGet no tiene
> equivalente —toda `PackageReference` es transitiva—, así que en .NET "opcional" solo puede
> expresarse partiendo el paquete. Es la misma razón por la que `Flux.Signing` existe.

## Firma de eventos (paquete `Flux.Signing`, opcional)

Extensión **opcional** de v1 — [07-signing.md](../specification/07-signing.md). El default
es `off` y **un evento sin firma sigue siendo válido**.

```csharp
using Flux;

var par = Ed25519Signing.GenerateKeyPair();   // PKCS#8 + SPKI en PEM

var (signer, verifier) = Ed25519Signing.Create(new SigningOptions
{
    PrivateKeyPem = par.PrivateKeyPem,        // omitir para solo verificar
    KeyId         = "pedidos-api-1",
    PublicKeys    = new Dictionary<string, string> { ["pedidos-api-1"] = par.PublicKeyPem },
    Verify        = VerificationMode.Require,
});

await using var bus = await FluxBus.ConnectAsync(new ConnectOptions
{
    // …
    Signer   = signer,
    Verifier = verifier,
});
```

### Por qué es un paquete aparte, y qué librería

**Ed25519 no está en la BCL de .NET 8.** `System.Security.Cryptography` trae `RSA`,
`ECDsa` y `ECDiffieHellman`, pero no EdDSA; `ECCurve` modela curvas de Weierstrass y
Ed25519 es de Edwards retorcida, así que ni siquiera cabe como "una curva más". Es la única
diferencia de plataforma real de esta fase: en Node está en `node:crypto`, en Java en
`java.security` desde el JDK 15, en Go en `crypto/ed25519`, y **aquí hace falta un
paquete**.

De los dos candidatos serios se elige **`BouncyCastle.Cryptography` 2.4.0** sobre
`NSec.Cryptography`, y la razón es operativa, no de API:

| | BouncyCastle | NSec |
|---|---|---|
| Implementación | 100 % código gestionado | envoltorio de **libsodium** (nativo) |
| RIDs exóticos (Alpine/musl, ARM64, distroless) | funciona | depende de que el RID traiga la libsodium correcta |
| Single-file / AOT | sin colocar binarios a mano | hay que gestionar el asset nativo |
| Modo de fallo si falta el binario | no aplica | **`DllNotFoundException` en EJECUCIÓN**, la primera vez que alguien firma |
| Rendimiento | menor | mayor (C) |

NSec es más rápido. Da igual: se firma una vez por evento sobre unos cientos de bytes, y
eso no es la ruta caliente de nada. Lo que sí importa es el modo de fallo — un
`DllNotFoundException` en el primer `publish()` de producción es exactamente la forma de
error que este protocolo lleva tres documentos evitando: el servicio arranca, el
healthcheck dice que todo va bien, y se rompe cuando importa.

La versión está **fijada** (`2.4.0`, no un rango): una librería de criptografía que se
actualiza sola en un `restore` es un cambio de comportamiento que nadie ha revisado.

### Cómo queda repartido

| Paquete | Qué lleva | Dependencias |
|---|---|---|
| `Flux` | `IEventSigner`, `IEventVerifier`, `VerificationMode`, `EventSigning.SignablePayload`, los códigos POISON | NATS.Net, System.Text.Json |
| `Flux.Signing` | `Ed25519Signing`, `SigningOptions` — la única criptografía del SDK | `Flux` + BouncyCastle |

Es decir: el paquete base define **el contrato y la política**; el de firma aporta **solo la
primitiva**. Un servicio que no firma no instala BouncyCastle, y aun así puede *leer* un
evento firmado: `signkeyid` y `signature` son atributos raíz válidos con la verificación
apagada. Si no lo fueran, adoptar la firma de forma gradual convertiría en POISON los
eventos de los productores ya migrados.

### Política

| Modo | Evento sin firma | Firma inválida |
|---|---|---|
| `Off` (default) | se acepta | se acepta (no se mira) |
| `Warn` | se registra y se acepta | se registra y se acepta |
| `Require` | **POISON** `MISSING_SIGNATURE` | **POISON** `INVALID_SIGNATURE` / `UNKNOWN_SIGNING_KEY` / `SIGNING_KEY_MISMATCH` |

`Warn` existe porque adoptar la firma en un ecosistema en marcha exige un periodo en el que
unos productores firman y otros no. Pasar directo a `Require` convierte en POISON todo
evento de un servicio aún no migrado.

Tres cosas que conviene tener claras:

- **La clave es del servicio**: `<servicio>-<n>`, y ese servicio tiene que ser el del `source`. Si no,
  quien verifica lo rechaza (`SIGNING_KEY_MISMATCH`) y el SDK no conecta: nadie firma en nombre de otro.
- **`signkeyid` va dentro de lo firmado.** Si quedara fuera, un atacante lo cambiaría por el
  id de una clave suya y la firma seguiría "verificando".
- **Una clave RETIRADA sigue verificando** mientras se conserve su pública. Retirarla impide
  *emitir* con ella, no *verificar* lo ya emitido; tratarla como inválida convierte una
  rotación rutinaria en la invalidación retroactiva de todo el historial. Mínimo de
  retención: **90 días**, la de la DLQ.
- **La firma sobrevive a la DLQ y al replay.** Las extensiones `dlq*` se añaden después de
  firmar y se quitan antes de verificar, así que un evento reproducido conserva su firma
  válida — que es lo correcto: el replay redistribuye un hecho ya emitido.

Lo que **no** resuelve: confidencialidad, replay legítimo, autenticación del broker, ni las
ACLs. La ACL controla **quién puede escribir**; la firma, **quién lo escribió**.

## Métricas

Normativo para L2 — [08-observability.md](../specification/08-observability.md). Los
nombres y las etiquetas son **contrato entre SDKs**: si .NET y Go nombran distinto la tasa
de DLQ, no se pueden sumar y un panel del ecosistema es imposible.

```csharp
var metrics = new InMemoryMetrics();
await using var bus = await FluxBus.ConnectAsync(new ConnectOptions { /* … */ Metrics = metrics });

app.MapGet("/metrics", () => Results.Text(metrics.Render(), "text/plain; version=0.0.4"));
```

El default es `NoMetrics.Instance` (no-op): un SDK de protocolo no impone un backend de
métricas. Para enchufar `System.Diagnostics.Metrics`, prometheus-net u OpenTelemetry,
implementa `IMetricsSink`.

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `flux_events_published_total` | Counter | `subject`, `outcome` |
| `flux_events_consumed_total` | Counter | `subject`, `consumer`, `outcome` |
| `flux_event_handler_duration_seconds` | Histogram | `subject`, `consumer` |
| `flux_events_dlq_total` | Counter | `subject`, `consumer`, `reason`, `code` |
| `flux_events_retried_total` | Counter | `subject`, `consumer`, `attempt` |
| `flux_consumer_pending` | Gauge | `subject`, `consumer` |
| `flux_connection_state` | Gauge | — |

- **`IMetricsSink` tiene un método por métrica con parámetros nombrados, no un
  `IDictionary<string,string>` genérico.** Es deliberado: un diccionario de etiquetas es
  justo por donde se cuela un `tenantid` que multiplica las series temporales. La
  cardinalidad no avisa — funciona con tres tenants en desarrollo y mata a Prometheus con
  diez mil en producción. Etiquetar por `tenantid`, `id` o `correlationid` está
  **prohibido**; para eso están las trazas
  ([§2.2](../specification/08-observability.md)).
- **El último bucket del histograma es `30` porque *es* el `ack_wait`.** Un handler que cae
  ahí está a punto de que su mensaje se reentregue mientras aún se ejecuta. Hay un test que
  lo ata a `Protocol.DefaultAckWait`: cambiar uno sin el otro rompe la suite.
- **`flux_consumer_pending` tiene DOS fuentes y el SDK usa las dos**
  ([§2.3](../specification/08-observability.md)), porque cada una falla justo donde la otra
  sirve:
  1. **Los metadatos** del mensaje entregado (`NumPending`) — gratis y frescos en cada
     evento, pero **fallan cuando no llegan mensajes**, que es el caso que importa: si el
     bucle del consumidor muere, el gauge se queda plano en su último valor y el panel
     muestra una línea horizontal, indistinguible de "no pasa nada".
  2. **El sondeo periódico** de `num_pending` al servidor, cada
     `ConnectOptions.PendingPollInterval` (15 s por defecto, `TimeSpan.Zero` lo desactiva).
     Sigue corriendo aunque no se entregue nada, y es el que reporta el pending creciente.
     Ésa es la señal.

  Un fallo del sondeo **no afecta al consumo**: se registra como `Warn` y el bucle continúa
  —capturar dentro del bucle es deliberado, porque una excepción que escapara apagaría el
  sondeo para siempre tras un corte de red de dos segundos—. Sin `Metrics` configurado no se
  crea ni la tarea.
- **Un payload que incumple su JSON Schema se contabiliza como `outcome="invalid_schema"`**,
  al publicar y al consumir, mientras que el `dlqreason` sigue siendo `permanent`. Ver
  §"Validación L3".
- **Un fallo de firma se contabiliza como `outcome="invalid_signature"`**, aunque el
  `dlqreason` del evento siga siendo `poison`. Son dos incidentes distintos —basura frente
  a suplantación— con dos respuestas distintas. La traducción vive en
  `MetricLabels.ConsumeOutcomeFor` y es el mismo criterio que Go, Rust y PHP.

## Aislamiento entre tenants

[09-multitenancy.md §3](../specification/09-multitenancy.md). flux v1 usa el **Modelo A**:
un stream por dominio con todos los tenants mezclados, y el SDK filtra antes del handler.

```csharp
new ConnectOptions
{
    // …
    TenantId        = "acme",
    TenantIsolation = TenantIsolation.Strict,   // olvidar el filtro LANZA
}
```

- En `Strict`, suscribirse sin tenant configurado lanza `TenantIsolationException` **antes
  de crear el durable consumer**. No es celo: el fallo que previene —ver los datos de otro
  tenant— no produce ninguna señal. No hay excepción, no hay log, no hay métrica; hay un
  incidente de privacidad que se descubre semanas después.
- **`"system"` no cuenta como filtro.** Es la ausencia de tenant, no un tenant: se reserva
  para eventos de plataforma y no debe usarse como comodín ni como valor por defecto.
- El evento de otro tenant se **`Ack`ea y se descarta**. Nakearlo lo reentregaría seis veces
  y acabaría en la DLQ, convirtiendo el aislamiento en una fábrica de ruido.

Con filtro, **cada tenant tiene su propio consumidor** (`…__acme`): compartir uno reparte los
eventos y cada copia perdería los de la otra. Declara el tenant en el manifiesto
(`"consumes": [{ "subject": "…", "tenants": ["acme"] }]`) o la ACL no lo concede. Al estrenar
consumidor se vuelve a recibir la historia del stream.

La política vive en `TenantFilterPolicy`, fuera de `FluxBus` y sin tipos de NATS —igual que
`ConsumerConfigVerifier`— para poder probarla entera sin broker.

Lo que el Modelo A **no** da: todo servicio con acceso al dominio sigue pudiendo leer los
datos de todos los tenants. El aislamiento duro exige una account de NATS por tenant
(Modelo B), y eso es topología, no SDK.

## Contexto

`correlationid`, `causationid`, `tenantid` y `traceparent` se propagan solos a través de
`AsyncLocal<T>` — el equivalente exacto del `AsyncLocalStorage` de Node. Un
`PublishAsync` en cualquier punto de la pila de llamadas de un handler hereda el contexto
del evento entrante sin que nadie pase nada por parámetro, y eso incluye continuaciones de
`await`, `Task.Run` y tareas hijas.

Para reanudar una cadena de correlación desde un trabajo diferido (un `BackgroundService`
que recoge trabajo de una tabla, por ejemplo):

```csharp
using (FluxContext.Push(new EventContext { CorrelationId = idDelFlujo }))
{
    await bus.PublishAsync("facturacion.factura.v1.emitida", payload);
}
```

El `traceparent` sale de `Activity.Current` cuando su formato es W3C, que es el default
desde .NET 5. Con OpenTelemetry, ASP.NET Core o `HttpClient` instrumentados no hay que
configurar nada.

---

## Seguridad: permisos, inbox, TLS y credenciales

[06-security.md §2 y §3](../specification/06-security.md). Lo que sigue **está ejecutado contra un `nats-server` real** en
[`tests/Flux.Tests/Integration/SecurityIntegrationTests.cs`](tests/Flux.Tests/Integration/SecurityIntegrationTests.cs) —con la ACL
que genera `scripts/gen-acl.mjs` y los streams y durables de `flux provision`, no con un broker abierto— y, lo que no necesita
broker, en [`tests/Flux.Tests/SecurityTests.cs`](tests/Flux.Tests/SecurityTests.cs). Cada afirmación tiene un test que pasa con lo
correcto y otro que falla con lo incorrecto.

```csharp
var bus = await FluxBus.ConnectAsync(new ConnectOptions
{
    Servers     = "tls://nats.interno:4222",
    Service     = "pedidos-api",
    Environment = "produccion",
    Version     = "1.0.0",
    Tls         = new TlsOptions { CaFile = "/etc/flux/ca.pem" },                    // CA propia; mTLS: CertFile + KeyFile
    Credentials = new NatsCredentials { CredsFile = "/run/secrets/pedidos-api.creds" },
    Logger      = logger,        // ⚠️ configúralo: un `ack` denegado solo deja rastro ahí
});
```

### El inbox es privado y no es una opción

El SDK conecta **siempre** con `_INBOX.<servicio>` como prefijo de inbox (`NatsOpts.InboxPrefix`). Las respuestas a las peticiones de
JetStream —y las entregas de los consumidores pull— viajan por él. Con el `_INBOX.>` común, cualquier servicio con permiso de
suscripción sobre él **lee las entregas de los demás** (A-2, A-22). No es una opción: un servicio que eligiera otro prefijo se quedaría
sin permiso de suscripción y sin una pista de por qué. Un nombre de servicio con punto o mayúsculas se rechaza (`InvalidServiceNameException`):
el servicio pasa a ser un token de subject.

### Permisos exactos

Los de [`gen-acl.mjs`](../scripts/gen-acl.mjs) y [06-security.md §3.4](../specification/06-security.md): sin **ningún** permiso de suscripción
sobre subjects de dominio (se consume por pull y lo que confina es `$JS.API`), y por cada consumidor `CONSUMER.INFO`, `CONSUMER.MSG.NEXT` y
`$JS.ACK.<S>.<d>.>`. Dos matices del SDK:

- **`CONSUMER.INFO` es imprescindible y `CONSUMER.CREATE` no**: `SubscribeAsync` **pregunta primero** si el consumidor existe y solo lo crea si
  no (con un durable aprovisionado por `flux provision` no intenta crear nada y el broker no anota ni una violación). Sin `INFO` falla con
  `PERMISSION_DENIED`, no con `NOT_PROVISIONED`: no se sabe si falta.
- **`CONSUMER.MSG.NEXT` (el pull) hace fallar `SubscribeAsync` si falta**, con `PERMISSION_DENIED` y el subject completo. El broker no contesta a un
  pull denegado y el consumidor quedaría inerte y «sano». Se comprueba **antes de devolver**, con una petición propia al mismo subject y un
  JSON truncado (`{`) que el servidor contesta `400` sin entregar nada (A-212) — no con un temporizador.

### Cuando falta un permiso: un error, no un timeout

NATS.Net **no entrega** las denegaciones (A-210): una petición de la API de JetStream denegada espera 5 s y lanza
`NatsJSApiNoResponseException`, un `PublishAsync` denegado espera 10,5 s, y el `-ERR 'Permissions Violation …'` del servidor solo se escribe en
el `ILogger` de la librería. Es la situación de `async-nats` (Rust), no la de `@nats-io/*` (Node). El SDK le da a la librería un
`ILoggerFactory` propio que **escucha esos `-ERR`** y, mientras espera una respuesta, **también** espera una denegación del subject al que acaba de
publicar: gana la primera, y una denegación llega en milisegundos.

| Situación | Excepción | Código | Clase |
|---|---|---|---|
| El stream o el consumidor **no existe** y la ACL no concede crearlo | `NotProvisionedException` | `NOT_PROVISIONED` | PERMANENT |
| Ni siquiera hay permiso para **consultar** el recurso, para publicar en un subject o para pedir mensajes del pull | `PermissionDeniedException` | `PERMISSION_DENIED` | PERMANENT |

Las dos llevan el recurso o el subject **completo** y dicen dónde se arregla (`flux provision`; la ACL). Un handler que las provoque —publicar en un
dominio ajeno— va a la DLQ en la primera entrega.

⚠️ **Lo que no se puede convertir en excepción**: el `ack` (y `nak`, `term` y el WIP, que publican en el mismo `$JS.ACK.…`) es una publicación sin
respuesta, y un pull que se deniega *después* de que `SubscribeAsync` devolviera tampoco tiene a quién devolverlo. Llegan por `ConnectOptions.Logger`
(`[flux] el broker denegó publicar en "$JS.ACK.EVT_X.d.>" … se REENTREGA cada ack_wait, sin fin y sin error`), **una vez por subject**. Configura siempre el logger.

### Los errores de `ConnectAsync`

[04-errors.md §5.3](../specification/04-errors.md). Tres códigos estables, **todos PERMANENT** (`ClassifiedException.FluxCode` y `FluxClass`):

| Excepción | `FluxCode` | Cuándo |
|---|---|---|
| `ConnectionRejectedException` (`Reason`: `Auth` o `Tls`) | `CONNECTION_REJECTED` | El broker **contestó** y rechazó la primera conexión por algo que esperar no arregla: credencial rechazada; certificado que no verifica (CA ausente o equivocada, host fuera de los SAN, caducado); TLS exigido y el broker no lo ofrece; mTLS sin certificado de cliente |
| `InvalidCredentialsException` | `INVALID_CREDENTIALS` | Credencial mal formada, detectada **antes de abrir ningún socket**: valor vacío (casi siempre una variable de entorno sin definir), `User` sin `Password`, más de un método, `.creds` ilegible o sin JWT y semilla, semilla que no es `SU…` |
| `InvalidTlsOptionsException` | `INVALID_TLS_OPTIONS` | Opción TLS mal formada, también **sin red**: un fichero ilegible o que no es PEM, un certificado de cliente sin su clave (o al revés), una clave que no es la del certificado |

Una credencial bien formada pero equivocada es `CONNECTION_REJECTED` (`Auth`), nunca `INVALID_CREDENTIALS`; y un broker que aún no ha arrancado **no es
ninguno de los tres**: `ConnectAsync` espera (con backoff y jitter) y se cancela con el `CancellationToken`. Un nombre de servicio inválido o una lista de
servidores que no se entiende (`ArgumentException`) tampoco llevan código.

### La primera conexión: medida, no supuesta

El plan pedía medir si la primera conexión de cada librería se cuelga (Fase 6, (a)). **NATS.Net 2.5.16 no se cuelga ni se queda muda**: `ConnectAsync`
no reintenta nada por su cuenta y falla en 1–86 ms, con la causa dentro (A-211). No tiene el defecto de `waitOnFirstConnect` de Node (A-24) ni el de
`retry_on_initial_connect` de `async-nats` (A-30). Pero **tampoco distingue** «el broker aún no está» de «esto no cambia por esperar», así que el bucle
de espera es del SDK (`FluxBus.ConnectWhenAvailableAsync`): reconoce por la cadena de causas la credencial rechazada, el handshake TLS fallido, el TLS
exigido sin TLS y el mTLS sin certificado, y **espera solo lo demás** (03-delivery.md §6.1). Trampas medidas en la librería: con `TlsMode.Auto` y sin
`CaFile` **baja a texto plano** (por eso el SDK usa siempre `Require` cuando se le pasa `Tls`), y una CA o un `.creds` inexistentes llegan envueltos como
un fallo transitorio o como un `FileNotFoundException` suelto (por eso se validan antes de abrir un socket).

### TLS y credenciales

- **`Tls` exige TLS** y no baja a texto plano (`TlsMode.Require`). Una **CA propia sustituye** a las del sistema. `new TlsOptions()` exige TLS con las CA del sistema.
- **`NatsCredentials`**: `CredsFile` o `CredsContent` (JWT + semilla), `NkeySeed`, `Token` o `User`+`Password`; **un solo método**. El mensaje nunca lleva el valor de una
  credencial, y las URL con credenciales embebidas se redactan al nombrar el broker.
- ⚠️ `CredsFile` se lee **al conectar**: rotar el fichero exige crear un bus nuevo (Node lo relee en cada reconexión). Con un `.creds` el SDK envía además la clave
  pública derivada de la semilla (NATS.Net no lo hace): un servidor con nkeys estáticas la exige y uno en modo JWT la ignora.

### Qué está verificado y cómo

```bash
NATS_SERVER=/ruta/a/nats-server FLUX_REQUIRE_BROKER=1 dotnet test sdk-dotnet/Flux.sln --filter SecurityIntegration
```

Cada test arranca su propio broker en un puerto del rango `FLUX_TEST_PORTS` (por defecto 4800–4899) con una config que escribe el test; necesita `node` (para `gen-acl.mjs` y
`flux provision`, con `npm install` en `cli/`) y `openssl` (para los certificados). Sin `NATS_SERVER` se **saltan con aviso**… salvo `FLUX_REQUIRE_BROKER=1`, que es lo que usa el CI y
los convierte en un fallo: un job verde no puede significar «no se ejecutó nada».

| Se comprueba | Test |
|---|---|
| Extremo a extremo con permisos exactos, sin una violación y con el ack confirmado; un dominio ajeno se deniega rápido | `A_*` |
| La ACL antigua falla **clara y rápido** (nombrando `$JS.API.STREAM.INFO.EVT_PEDIDOS`), y con los permisos exactos la misma operación funciona | `B_*` |
| `NOT_PROVISIONED` (stream, consumidor), info antes de crear **sin una violación en el log del servidor**, creación con permiso (`--dev`), y `PERMISSION_DENIED` sin permiso de consultar | `C_*` |
| Sin permiso de pull `SubscribeAsync` falla; con él funciona y la sonda no se lleva ningún mensaje (`Attempt == 1`) | `D_*` |
| Sin permiso de ack: el logger lo dice una vez, con la consecuencia, y el evento queda sin confirmar | `E_*` |
| Usuario y contraseña, token, nkey y `.creds` —correctos e incorrectos— y los valores mal formados **sin ningún broker escuchando** | `F_*` |
| TLS con CA propia, CA equivocada, host fuera de los SAN, TLS exigido sin TLS, mTLS con y sin certificado de cliente, y las opciones TLS mal formadas sin red | `G_*` |
| El broker que aún no ha arrancado se espera, y se cancela; **cada código de `ConnectAsync` en su situación y en ninguna otra** | `H_*` |

⚠️ **Lo que NO está ejecutado**: `.creds` contra un broker en **modo operador/JWT** (solo contra uno con nkeys estáticas, donde el JWT no se comprueba: A-8e); la reconexión
con credenciales que caducan o rotan (la spec tampoco lo fija); un cluster.

---

## Estado replicado (capacidad `state`)

El contrato es [`specification/10-state.md`](../specification/10-state.md): el valor **actual** de una clave, replicado a quien lo observa, con **un** dueño que escribe.
`bus.State` es el cliente (`StateClient`); el contrato se nombra como `<dominio>.<agregado>.v<major>` (`clientes.cliente.v1`) y el stream es `STATE_<DOM>`.

```csharp
await using var bus = await FluxBus.ConnectAsync(new ConnectOptions { Service = "crm-api", /* … */ TenantId = "acme" });

// El dueño escribe. `aggregateVersion` va en `data` y es obligatoria: sin ella no hay actualización condicional.
var r = await bus.State.PutAsync("clientes.cliente.v1", "cli-1", new { clienteId = "cli-1", nombre = "Ana", aggregateVersion = 7 });
// r.Applied, r.Outcome (Ok | Stale), r.Revision

await bus.State.DeleteAsync("clientes.cliente.v1", "cli-1", new StateDeleteOptions { AggregateVersion = 8 });   // la lápida

// Una lectura puntual (DIRECT.GET): null si no existe O si es una lápida.
StateEntry? e = await bus.State.GetAsync("clientes.cliente.v1", "cli-1");

// Quien observa: la foto actual y luego los cambios. El handler es idempotente y no asume orden.
await using var watch = await bus.State.WatchAsync(
    "clientes.cliente.v1",
    async (entry, delivery, ct) =>
    {
        if (entry.Deleted) { await copia.BorrarAsync(entry.TenantId, entry.Key, ct); return; }
        await copia.AplicarAsync(entry.TenantId, entry.Key, entry.AggregateVersion, entry.Data!.Value, ct);   // UPDATE … WHERE aggregate_version < $n
    },
    new StateWatchOptions { OnSynced = () => Console.WriteLine("copia al día") });
await watch.Synced;
```

También se puede consumir como `IAsyncEnumerable<StateEntry>`: `await foreach (var e in bus.State.WatchEntriesAsync("clientes.cliente.v1", ct: ct)) { … }`. La entrada se
**confirma al volver el cuerpo del bucle a pedir la siguiente**; si el cuerpo lanza o se hace `break`, no se confirma y se reentrega.

**Lo que hace `PutAsync` y no hay que escribir:** lee el último mensaje de la clave (`DIRECT.GET`), lo reconoce si es **suyo** (el `id` que ya publicó: un acuse perdido no es un `stale`),
descarta una versión que no avanza (`Stale`, **no es un error**: la igual tampoco avanza) y publica **siempre por JetStream** con `Nats-Expected-Last-Subject-Sequence` y `Nats-Msg-Id`. Un conflicto
(**10071** y también **10164**, el de un R3 bajo carrera) vuelve a leer; a los **3 intentos** es `StateConflictException` (`STATE_CONFLICT`, RETRYABLE). El `tenantid` del sobre es el del
subject de NATS; la clasificación por omisión es `confidential` y `restricted` se rechaza (`INVALID_DATACLASSIFICATION`).

**`watch`** crea un durable por servicio, contrato y tenant (`tienda-web__state_clientes_cliente_v1__acme`) con `deliver_policy: last_per_subject`, y **comprueba** que el broker lo tiene así
(un durable con otro filtro entregaría un tenant ajeno sin error: `ConsumerConfigMismatchException`). Si el durable se borra (`flux state resync`) el `watch` se reabre solo y entrega la foto
otra vez (0,1 s medido, A-216). `OnSynced` se dispara **una vez**, también con el contrato vacío (y entonces antes de entregar nada).

**Una entrada que no se puede aplicar** va a `dlq.state.<dom>.<agr>.v<M>` con el sobre original y **sin su dato** (`data` pasa a `{ key, revision }`: un dato personal ya borrado no sobrevive 90 días
en la DLQ) y **sin la firma**. Un error del handler que no es de flux no deja su mensaje en `dlqerror` (puede citar la fila entera): solo el código y una frase fija. `STATE_SUBJECT_MISMATCH`
—el sobre y el subject de NATS discrepan en tenant, clave o tipo—, `restricted` y un cuerpo ilegible son **POISON**: nunca llegan al handler, y `OnPoison` recibe `Raw` vacío.

| Código | Cuándo | Clase |
|---|---|---|
| `INVALID_STATE_CONTRACT` | el contrato no es `<dominio>.<agregado>.v<major>` (major de 1 a 4 dígitos) | PERMANENT |
| `INVALID_TENANT_FOR_STATE` | tenant ausente, mayúsculas, `_`, `.`, más de 64 caracteres | PERMANENT |
| `INVALID_STATE_KEY` | la clave no es un token (`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`, coincidencia **completa**: un `\n` final no vale) | PERMANENT |
| `MISSING_AGGREGATE_VERSION` | `aggregateVersion` ausente, `null`, cadena, `0`, negativa, `7.5`, **`7.0`** o mayor que 2^53 − 1 | PERMANENT |
| `STATE_SUBJECT_MISMATCH` | al consumir: el sobre miente sobre el subject | POISON |
| `STATE_CONFLICT` | tres conflictos de secuencia seguidos | RETRYABLE |
| `RESERVED_DOMAIN` | un contrato o un subject de evento en `state`, `dlq`, `rpc` o `system` | PERMANENT |

El orden de validación es el de §3.6 y **el primero que falla gana**: dominio reservado → forma del contrato → clave → tenant → versión → clasificación → resto del sobre.

**Dónde .NET se aparta de Node y de Rust**, y por qué los bytes siguen siendo los mismos:

- `7.0` y `1e0` se rechazan como en Rust (un `JsonElement` conserva el texto del número). Node no puede distinguirlos de `7` (§3.4).
- La forma canónica de `data` (§4.1 de la spec del sobre: UTF-8 literal, sin espacios, la última clave repetida gana) **no** la da `System.Text.Json` (escapa los planos astrales y no deduplica
  claves): la escribe `CanonicalJson`. `dlqerror` se recorta a **1024 bytes UTF-8** sin partir un carácter; `message` de un error de rpc cuenta **puntos de código**; `time` se normaliza a 3 decimales y `Z`.
- `NATS.Net` devuelve el 10071 dentro del `PubAck` y lanza `NatsJSDuplicateMessageException` ante un duplicado donde Node y Rust devuelven `duplicate: true`: A-214.

Los tests: `tests/Flux.Tests/StateTests.cs` (sin broker: **todos los vectores de estado de `conformance/harness/vectors.json`** en proceso, con los SHA-256 de la spec, y las reglas de clave, tenant y versión),
`Integration/StateSemanticsTests.cs` (los escenarios de `conformance/cases/state-semantics.json` contra un broker: tres instancias del dueño convergen, el acuse perdido, los tenants) y
`Integration/StateIntegrationTests.cs` (con los permisos de `gen-acl` y `flux provision`: **el ciclo de 100 claves**, la lápida, un observador confinado a su tenant, cada permiso que falta, la DLQ de
estado, el POISON, la reapertura tras un resync, el 10164 fabricado). `Flux.ConformanceHarness` implementa `state-build`, `state-tombstone`, `state-subject`, `state-dlq` y `external-id`: el cruzado
(`node conformance/cross-sdk.mjs --only node,dotnet --exigir state`) compara sus **87** vectores con los de Node, byte a byte.

⚠️ **Lo que NO está ejecutado**: un stream de estado con `replicas: 3` (el 10164 se fabrica; el caso `cluster-three-owner-instances-converge` no corre aquí), y la lectura de réplica de §3.7 bajo carga.

---

## Petición/respuesta (capacidad `rpc`)

El contrato es [`specification/11-request-reply.md`](../specification/11-request-reply.md): una llamada con respuesta inmediata entre dos servicios flux, con el mismo sobre, el mismo tenant, la
misma clasificación de errores y los mismos permisos que el resto del protocolo. Va por **core NATS**: sin stream, sin reentrega, sin DLQ. `bus.Rpc` es el cliente (`RpcClient`); la operación se
nombra **sin** el prefijo `rpc.` (`clientes.cliente.v1.calcular-descuento`: el prefijo lo pone el SDK).

```csharp
// Quien llama.
var r = await bus.Rpc.RequestAsync("clientes.cliente.v1.calcular-descuento",
    new { clienteId = "cli-1", totalCents = 9990, moneda = "EUR" },
    new RpcRequestOptions { TimeoutMs = 2000, AggregateId = "cli-1" });
var descuento = r.GetProperty("descuentoCents").GetInt32();      // o RequestAsync<MiRespuesta>(…)

// Quien responde (el dueño del dominio). Una orden puede llegar DOS veces: deduplica por `ctx.Id`.
await using var responder = await bus.Rpc.RespondAsync("clientes.cliente.v1.calcular-descuento",
    async (peticion, ctx, ct) =>
    {
        if (await yaProcesada.ExisteAsync(ctx.Id, ct)) return await respuestaGuardada.DeAsync(ctx.Id, ct);
        return new { descuentoCents = 500, moneda = peticion.GetProperty("moneda").GetString() };   // PermanentException / RetryableException para fallar
    });
// await responder.StopAsync();   // parada ordenada de ESTA operación; la conexión sigue abierta
```

**Lo que hace `RequestAsync` y no hay que escribir:** valida SIN red y en este orden (el primero que falla gana) `RESERVED_DOMAIN` → `INVALID_RPC_CALL` (operación, timeout 1–25 000 ms, `data` objeto) →
`INVALID_DATACLASSIFICATION` → L3 → construye el sobre **una** vez (`id`, `time`, bytes) → tamaño (`RPC_MESSAGE_TOO_LARGE`, el mínimo entre 1 MiB y el `max_payload` del broker). Publica por core NATS con el
inbox privado `_INBOX.<servicio>` y espera lo primero que ocurra: `no responders` → `RPC_UNAVAILABLE` (en ms, no tras el timeout); una **denegación del broker** → `PERMISSION_DENIED` (NATS.Net no la entrega: solo
la escribe en su logger, A-210, y el SDK la compite con la respuesta); una respuesta → las **cinco comprobaciones** de §4.3 (`RPC_INVALID_REPLY` si falla cualquiera, con la pista de `flux doctor` si el cuerpo parece
el acuse de un stream); el timeout → `RPC_TIMEOUT`, que es **ambiguo** (la operación pudo ejecutarse). Un error `com.flux.rpc.error.v1` se convierte en `RpcRetryableException`/`RpcPermanentException`
**con su `code`**: un handler de eventos que llama a una operación hereda la clasificación sin hacer nada. `Retries` (por defecto 0) reintenta solo `RPC_UNAVAILABLE` y `RPC_TIMEOUT`, **con el mismo `id` y los
mismos bytes**.

**`RespondAsync`** se suscribe al subject **exacto** de la operación (nunca `rpc.<dominio>.>`: con el comodín, una operación que el servicio no atiende recibiría interés y quien llama esperaría su timeout en
vez de `no responders`) con el **nombre del servicio como grupo de cola**: dos instancias se reparten las peticiones. Un dueño **sin permiso de suscripción** parece un servicio caído, así que falla con
`PERMISSION_DENIED` al arrancar y no arranca mudo. Contesta **siempre**, nunca en silencio: un sobre ilegible, un `type` ajeno, una firma inválida, un `STALE_REQUEST` (firma en `require` y `time` a más de 300 s,
simétrico), un esquema que no cumple (L3) o una respuesta que no cabe dan un error `permanent` con su código y **sin invocar al handler**. Un error del handler viaja con su clase y su código si es de la
aplicación; uno que el clasificador reconoce (un 503), con un mensaje **genérico**; uno desconocido, `permanent` `UNKNOWN` «error interno del servicio» —su texto va al log, no a quien llama—. `poison` no viaja.
Hasta 256 handlers concurrentes por operación (`MaxConcurrent`); el exceso espera en la cola de la suscripción.

**Parada ordenada** (§5.5): `StopAsync` da de baja la suscripción de ESA operación (UNSUB + un PING/PONG que espera a lo que ya viaja), **espera a los handlers en vuelo** (hasta 25 s) y retorna; la conexión sigue
abierta. `FluxBus.DisposeAsync` lo hace con todos los responders ANTES de cerrar la conexión: el drenaje de la conexión entera no espera a los handlers. Medido sin latencia de red (A-218): ninguna petición perdida;
con latencia, la parada no basta bajo carga (A-91) y hay que sacar la instancia del reparto antes de pararla.

| Código | Cuándo | Clase |
|---|---|---|
| `RPC_UNAVAILABLE` | nadie escucha la operación: `no responders` | RETRYABLE, inmediato |
| `RPC_TIMEOUT` | no llegó respuesta a tiempo. **Ambiguo** | RETRYABLE |
| `STALE_REQUEST` | firma en `require` y `time` a más de 300 s (lo produce quien responde, dentro de un error) | PERMANENT |
| `RPC_INVALID_REPLY` | lo que llegó no es la respuesta a esta petición | PERMANENT |
| `RPC_MESSAGE_TOO_LARGE` | la petición no cabe (antes de abrir nada), o la respuesta no cabe (la contesta quien responde con un error) | PERMANENT |
| `INVALID_RPC_CALL` | operación mal formada, `TimeoutMs` fuera de rango, `data` que no es un objeto; o un `type` ajeno en quien responde | PERMANENT |

**Dónde .NET se aparta de Node y de Rust**, y por qué los bytes siguen siendo los mismos: `RespondAsync` recibe el `data` como `JsonElement` (hay una sobrecarga tipada `RespondAsync<TRequest, TResponse>`); los errores
de quien llama son excepciones tipadas (`RpcUnavailableException`…) y no un objeto con `code`; la ventana de `STALE_REQUEST` necesita saber que la firma está en `require`, y el verificador lo dice con
`IVerificationModeProvider` (lo implementa el de `Flux.Signing`); con la validación L3 en `Warn`, un fallo de esquema se registra pero **no** se cuenta en la métrica `invalid_schema` de rpc (la validación no dice si
falló). Los sobres los construye `RpcProtocol` —puro, sin reloj ni red—: los mismos 100 vectores de `rpc` que ejecutan Node y Rust, byte a byte.

Los tests: `tests/Flux.Tests/RpcTests.cs` (sin broker: **los 100 vectores de rpc y los 93 de «Ajustes»** de `conformance/harness/vectors.json` en proceso, con los SHA-256 de la spec, la sintaxis de la operación, el
timeout y las cinco comprobaciones de §4.3) e `Integration/RpcIntegrationTests.cs` (con los permisos de `gen-acl`: **dos instancias reparten y, al pararlas, `RPC_UNAVAILABLE` en menos de 100 ms**; quitar el permiso de
llamada, el de suscripción o `allow_responses` se nota; la respuesta que no cabe; la parada ordenada; lo que llega por un responder en bruto; la ventana de 300 s; L3; las métricas). `Flux.ConformanceHarness`
implementa `rpc-request`, `rpc-reply`, `rpc-error`, `rpc-operation` y `rpc-timeout`.

⚠️ **Lo que NO está ejecutado**: la parada ordenada con latencia de red real (A-91) ni un cluster (A-70, A-75); el descarte de una cola llena bajo carga (A-92); `.creds` contra un broker en modo operador/JWT.

---

## Diferencias con el SDK de referencia (Node)

El envelope, el naming, la taxonomía de errores y la config de consumidor son **idénticos
byte a byte**. Estas divergencias son de lenguaje, no de contrato.

### 1. El contexto se propaga solo — y aquí sí

`AsyncLocal<T>` reproduce el `AsyncLocalStorage` de Node **exactamente**. Éste es el punto
donde .NET se parece a Node y no a Go: en Go no hay almacenamiento ligado a la goroutine,
así que el SDK se vio obligado a pasar el contexto explícito en el `context.Context`, con
la consecuencia —documentada en su README— de que pasar `context.Background()` a `Publish`
rompe la cadena de correlación en silencio. Aquí eso no puede pasar.

El precio es el mismo que en Node: la propagación no se ve en ninguna firma, así que no se
audita leyendo el código. A cambio no se puede romper por olvido.

### 2. `traceparent` autodetectado sin dependencias

Node hace un `import()` dinámico de `@opentelemetry/api` y falla en silencio si no está.
Go invierte la responsabilidad y pide que la aplicación inyecte una función. .NET no
necesita ninguna de las dos cosas: el trace context W3C vive en el BCL
(`System.Diagnostics.Activity`), que es lo que instrumentan OpenTelemetry, ASP.NET Core y
`HttpClient`. `FluxContext.ActiveTraceparent()` lo lee de ahí, y comprueba que el formato
sea W3C antes de emitirlo — un `Activity.Id` jerárquico no es un `traceparent` válido y
emitirlo produciría un atributo sintácticamente roto.

`ConnectOptions.TraceparentProvider` sigue existiendo para quien propague el trace por otro
canal.

### 3. Status HTTP del BCL, no por reflexión ni por interfaz

Node hurga en `err.status`, `err.statusCode` y `err.response.status` porque en JS cualquier
objeto puede tener cualquier propiedad. Go define la interfaz `HTTPStatusError` y obliga a
implementarla. .NET tiene `HttpRequestException.StatusCode` en el BCL desde .NET 5, así que
la mayoría de aplicaciones no implementan nada. `IHttpStatusError` existe para quien
envuelve los fallos en un tipo propio.

Además, el clasificador recorre `InnerException` **y** las ramas de `AggregateException`
—que es como llegan los fallos de un `Task.WhenAll`—, cosa que el `instanceof` de Node no
hace.

### 4. Volver del handler en vez de `ctx.ack()`

El `ctx.ack()` de Node es un no-op (volver del handler ya hace ack). Aquí, como en Go,
volver **es** el ack explícito. El requisito del protocolo —nunca auto-ack— se cumple
igual.

### 5. Presupuesto de lo desconocido: `int` con cero, `TimeSpan?` sin cero

`Classification.MaxAttempts` es `int` con el convenio "0 = sin tope propio", igual que Go:
un presupuesto de 0 entregas no existe —todo mensaje se entrega al menos una vez— así que
el cero queda libre sin colapsar ningún valor legítimo.

`Classification.RetryAfter` **sí** es `TimeSpan?`, a diferencia de Go. Ahí el convenio del
cero sería un colapso real: "no me han dicho cuánto esperar" y "reintenta ya mismo" son dos
cosas distintas y ambas tienen sentido. Go paga ese colapso porque no tiene opcionales
baratos; en C# no hay motivo para pagarlo.

### 6. La verificación de config del consumidor no conoce NATS

En Node y Go, `assertConfigHonored` habla directamente con los tipos del cliente, así que
solo se ejerce con un broker delante. Aquí la comprobación trabaja sobre
`ConsumerConfigSnapshot`, un POCO del BCL, y `FluxBus` traduce la config del servidor a él.
El requisito L2 más importante —detectar que JetStream ha sobrescrito `ack_wait`— tiene
tests unitarios que corren sin Docker.

---

## Fricciones: dónde el protocolo no encaja limpio en C#/.NET

Esto es señal **sobre la spec**, no sobre .NET. Las letras A–G se corresponden con las del
README de Go, para poder leerlas en paralelo; H–K son nuevas y específicas de este port, y
L–P salieron al portar la fase 5 (firma, métricas y multi-tenant).

### A. "Ausente ≠ vacío" obliga a anulables — y la spec cita a System.Text.Json por su nombre

[01-envelope.md §3.3](../specification/01-envelope.md) prohíbe que un opcional use un valor
vacío con significado propio, y avisa de que `omitempty` de Go y el default de
`System.Text.Json` colapsan cero y ausente. En este SDK eso se traduce en:

- `JsonIgnoreCondition.WhenWritingNull` y **nunca** `WhenWritingDefault`. Con la segunda,
  un `dlqattempts` de `0` desaparecería del JSON.
- `int?` y nunca `int` en `dlqattempts`. Hay un test dedicado
  (`UnDlqAttemptsDeCeroNoDesaparece`) porque es un bug que hoy sería **invisible**: el
  mínimo legal de `dlqattempts` resulta ser 1, así que el envelope depende de una
  coincidencia y no de una regla.

**Sugerencia para la spec:** declarar explícitamente que ningún atributo opcional admite el
valor vacío como significativo (`dlqattempts >= 1`, strings no vacíos), de modo que la
omisión por defecto sea correcta *por contrato* y no por suerte.

### B. `record` no arregla la igualdad del payload — al contrario que en Java

Java se libra de la fricción de Go porque `JsonNode.equals` es estructural y profundo. C#
**no**: `JsonElement` es un struct cuya igualdad por defecto compara la referencia al
`JsonDocument` subyacente y el índice del token, así que el `Equals` que genera el `record`
diría que dos eventos con exactamente el mismo JSON son distintos —y sin ruido, sin
warning, sin nada—. `FluxEvent.Equals` está escrito a mano por eso.

Es el mismo problema que en Go (`json.RawMessage` es un slice y hace el struct no
comparable), pero **peor**: en Go el compilador te lo impide; en C# compila y miente.

### C. `time` es `string`, no `DateTimeOffset`

`DateTimeOffset.ToString("O")` emite **siete** decimales y offset
(`2025-08-20T10:25:39.4100000+00:00`). Es RFC 3339 válido y no sirve. El formato es fijo:
`"yyyy-MM-dd'T'HH:mm:ss.fff'Z'"` con `CultureInfo.InvariantCulture` en UTC, `.fff` que
**trunca** (no redondea), y `T`/`Z` entrecomilladas para no depender de cómo lea el
compilador de formatos un carácter que no es un especificador.

Que la spec diga "exactamente 3 decimales" y no "precisión de milisegundos" es lo que hace
esto verificable. Sin ese "exactamente", .NET habría elegido `"O"` —que es el formato
*recomendado* por la documentación de .NET para round-trip— y el envelope habría dejado de
cruzarse con el de Node.

### D. `subject` significa dos cosas y solo una encaja en el modelo

La propiedad se llama `AggregateId` y lleva `[JsonPropertyName("subject")]`, así que el
nombre del modelo y el del cable **no coinciden** justo en el atributo más confundible del
protocolo. Igual que en Go y Java. Es la mejor solución disponible y sigue siendo un sitio
donde un lector desprevenido se equivocará.

### E. La comparación case-insensitive es un default que hay que apagar dos veces

Go tiene el problema en `encoding/json` por defecto. .NET lo tiene **a medias**, y eso es
más peligroso:

- `JsonSerializerDefaults.General` → `PropertyNameCaseInsensitive = false`. Correcto.
- `JsonSerializerDefaults.Web` → `PropertyNameCaseInsensitive = **true**`. Y `Web` es lo
  que inyecta ASP.NET Core en todas partes y lo que un desarrollador copia por costumbre.

Es decir: el fantasma de `{"ID": …}` no está encendido por defecto, pero está a una línea de
distancia y esa línea es la que la gente escribe sin pensar. Aquí se fija explícito, hay un
test que lo afirma (`LasOpcionesDeJsonSonCaseSensitivePorContrato`), y la regla de atributos
raíz cerrados se comprueba con `StringComparer.Ordinal` **antes** de deserializar.

### F. La lista de transitorios está escrita en códigos de libuv — y .NET ya la resolvió

`protocol.json` lista `["ECONNRESET", …, "EAI_AGAIN"]`. En .NET no existe ninguno de esos
identificadores: existe `SocketError`, un enum que el BCL **ya normaliza** entre Windows y
Unix. El bug real que la spec documenta —el port literal de la lista de Node clasificaba el
mismo corte de red como PERMANENT en Windows (`WSAECONNRESET`) y RETRYABLE en Linux— es
imposible aquí, porque `SocketError.ConnectionReset` es el mismo valor en las dos
plataformas.

Este SDK emite igualmente el nombre POSIX (`ECONNRESET`) como `Classification.Code` para
que las métricas de un consumidor .NET se agreguen con las de uno de Node o Go: es el mismo
hecho operativo y merece la misma etiqueta.

**Sugerencia para la spec:** la §1.1 de 04-errors.md ya describe las categorías por
semántica; convendría que `protocol.json` marcase `syscallCodes` como *ejemplo no
normativo* en el propio nombre del campo (`syscallCodesExample`), porque tal cual está
invita a que alguien lo trate como la lista.

### G. `ack_wait == backoff[0]` sigue sin poder expresarse en el sistema de tipos

Cuarto lenguaje, mismo resultado: es la invariante más cara del protocolo y acaba siendo
dos constantes que alguien debe mantener sincronizadas. Aquí se defiende en tres sitios —un
constructor estático que impide cargar la clase si se rompe (igual que el bloque `static`
de Java), un test, y la comprobación sobre la config **efectiva** del servidor.

### H. Cuatro extensiones obligatorias que el modelo no puede marcar `required`

[01-envelope.md §3.1](../specification/01-envelope.md) declara `correlationid`, `tenantid`,
`producerversion` y `dataclassification` **obligatorias**, y `ParseEvent` las exige: su
ausencia —o un `""`, o un `null`— es `MISSING_REQUIRED_EXTENSION`. Eso está resuelto (ver
el recuadro al final de esta sección).

Lo que queda es una fricción del *modelo*: aunque el parser garantice que están, el tipo
`FluxEvent` no puede declararlas no anulables.

En un lenguaje con anulables eso obliga a elegir:

1. Marcarlas `required` y que System.Text.Json lance al deserializar → el fallo llegaría
   como un error genérico de deserialización (`INVALID_ATTRIBUTE_TYPE`) en vez del código
   estable que los otros seis SDKs devuelven ante el mismo cuerpo, y el mismo mensaje
   quedaría agrupado bajo dos causas distintas según el lenguaje del consumidor.
2. Declararlas anulables y **exigirlas en el parser** → `evento.TenantId` es `string?` y
   algún consumidor escribe `!`, pero el código de POISON es el del contrato.
3. Darles `= ""` por defecto → colapsa "ausente" y "vacío", que es justo lo que prohíbe
   §3.3.

Se ha elegido (2): el código correcto por encima de la ergonomía del tipo, con el `?` como
cicatriz visible. Java tomó la misma decisión (`Integer` en vez de `int`) por el mismo
motivo. El precio es que la garantía vive en `ParseEvent` y no en el sistema de tipos:
quien construya un `FluxEvent` a mano —no por el SDK— puede dejarlas a `null`.

> ✅ **Corregido.** Durante un tiempo esta sección decía que las extensiones no se exigían
> "porque el parser de referencia tampoco las exige". Eso dejó de ser cierto: Node, Python,
> Go, Java, Rust y PHP las exigen hoy, y `Envelope.ParseEvent` de este SDK también, en el
> mismo orden que fija `sdk-node/src/envelope.ts`:
>
> 1. núcleo de CloudEvents ausente o `null` → `MISSING_REQUIRED_ATTRIBUTE`
>    (`TryGetProperty` da `true` para un valor `null`, así que se comprueba el `ValueKind`);
> 2. extensión ausente, `null` o `""` → `MISSING_REQUIRED_EXTENSION`;
> 3. `dataclassification` fuera del enum → `INVALID_DATACLASSIFICATION` — **después** del
>    punto 2, así que `dataclassification: ""` es una extensión ausente y no un valor
>    inválido;
> 4. `id`, `source`, `type`, `time`, `correlationid`, `tenantid` o `producerversion` que no
>    sean cadena JSON → `WRONG_ATTRIBUTE_TYPE`.
>
> No es una diferencia cosmética de códigos: un `tenantid` ausente aceptado en silencio
> entra al handler y se cuela por cualquier filtro de tenant
> ([06-security.md §4](../specification/06-security.md),
> [09-multitenancy.md §3](../specification/09-multitenancy.md)).
>
> Lo fijan `EnvelopeTests` y los doce vectores POISON de
> [`conformance/harness/vectors.json`](../conformance/harness/vectors.json).

### I. `dataclassification` es un enum cerrado con un valor ausente representable

Consecuencia de (H) y del hecho de que la spec cierre el conjunto a cuatro valores: la
propiedad es `DataClassification?`. Un valor **fuera** del enum (por ejemplo
`"Confidential"` con mayúscula) sí es POISON, porque el conversor lanza — que es lo
correcto y coincide con Java. Pero un valor **ausente** no lo es. Las dos reglas conviven
en el mismo atributo y no hay forma de que el sistema de tipos las exprese juntas.

### J. El encoder por defecto de System.Text.Json rompe el envelope en español

`JsonSerializerOptions` escapa por defecto `<`, `>`, `&`, `'`, `+` **y todo lo que no sea
ASCII**: una `é` sale como `é`. Node emite el carácter tal cual y Go llama a
`SetEscapeHTML(false)` por la misma razón. Sin
`JavaScriptEncoder.UnsafeRelaxedJsonEscaping`, **cualquier payload con una tilde** produce
un envelope distinto byte a byte del de los otros SDKs, y el replay verbatim y la firma de
fase 4 dejan de funcionar.

Es una trampa gratuita y no aparece en ninguna parte de la spec, porque los tres SDKs
existentes no la tienen. Merece una línea en 01-envelope.md §1: *"el JSON se emite en UTF-8
sin escapes `\uXXXX` para caracteres imprimibles"*.

> 🔴 **Y `UnsafeRelaxedJsonEscaping` tampoco basta: escapa todo lo que está FUERA del BMP.**
> Emite `é` y `✅` literales, pero un emoji U+1F680 sale como los doce caracteres ASCII de
> la pareja de suplentes —barra invertida, `u` y cuatro dígitos, dos veces— en vez de como
> sus cuatro octetos `F0 9F 9A 80`. No es configurable: los `UnicodeRange` de .NET
> llegan hasta U+FFFF, así que ni `JavaScriptEncoder.Create(UnicodeRanges.All)` lo evita, y
> un `JavaScriptEncoder` propio exigiría `unsafe` en el paquete base (sus miembros
> abstractos usan punteros). Por eso `Envelope.Serialize` deshace esas parejas sobre los
> bytes ya serializados (`UnescapeAstralPlane`), saltándose las barras invertidas escapadas
> para no "descodificar" un `\uD83D` que el productor escribiera como texto.
>
> Es **exactamente** el mismo fallo que tuvo Java con el generador de bytes de Jackson
> (ver `sdk-java/README.md` §R), y lo caza el mismo vector: `utf8-literal` del arnés
> cross-SDK. Ningún test de un solo SDK podía verlo, porque todos cubrían solo el BMP —
> tener un emoji en el vector fue lo que lo destapó en dos lenguajes distintos.

### K. UUIDv7 no existe en .NET 8

`Guid.CreateVersion7()` llega en .NET 9. En .NET 8 —la LTS vigente— hay que implementarlo:
48 bits de milisegundos Unix, versión 7, `rand_a` usado como **contador** dentro del mismo
milisegundo (método 2 de la RFC 9562, sin el cual una ráfaga rompe la monotonía justo
cuando más se usa) y `rand_b` aleatorio.

Detalle que muerde: el constructor `Guid(byte[])` interpreta los tres primeros campos en
**little-endian**, así que un array en orden RFC produce un texto con el timestamp
invertido y el `id` deja de ser ordenable como cadena — que es la única propiedad por la
que la spec pide v7 y no v4 ([01-envelope.md §2.4](../specification/01-envelope.md)). Aquí
el `Guid` se construye por componentes para evitarlo.

Cuando el consumidor mueva el TFM a `net9.0` puede sustituirse por la API del framework sin
cambiar un byte del formato.

### L. 🔴 Ed25519 no existe en la BCL — y la spec da por hecho que sí

[07-signing.md §3](../specification/07-signing.md) justifica la elección del algoritmo
diciendo que está "disponible en la biblioteca estándar o equivalente de todos los lenguajes
del ecosistema", y lista `System.Security.Cryptography` entre ellos. **No es cierto para
.NET 8**, que es la LTS vigente: el namespace trae `RSA`, `ECDsa` y `ECDiffieHellman`, y
EdDSA no aparece por ninguna parte. Ni siquiera cabe como "una curva más" en `ECCurve`, que
modela curvas de Weierstrass mientras que Ed25519 es de Edwards retorcida.

Es el único lenguaje del ecosistema donde la extensión de firma **no es gratis**: obliga a
un paquete de terceros y, por tanto, a una decisión de empaquetado que los otros cinco SDKs
no tienen que tomar. Aquí se resuelve partiendo el SDK en dos (`Flux` + `Flux.Signing`), de
modo que quien no firma no paga la dependencia; ver §"Firma de eventos".

**Sugerencia para la spec:** corregir esa lista. La frase importa más de lo que parece
porque es la que sostiene "sin negociación de algoritmo": si Ed25519 costara una dependencia
pesada en algún lenguaje, la presión por admitir un segundo algoritmo volvería — y esa
presión es exactamente lo que §3 existe para eliminar. Con un paquete gestionado de 3 MB el
argumento se sostiene, pero conviene decirlo en vez de dar por hecho lo contrario.

### M. `warn` no define dónde se registra, y aquí no hay un `console.warn`

[§7](../specification/07-signing.md) exige tres modos y dice que `warn` "se registra y se
acepta". No dice **dónde**. El SDK de Node usa `console.warn`; en .NET no existe un canal
equivalente que no imponga `Microsoft.Extensions.Logging` a toda aplicación que use el SDK.

`SigningOptions.OnWarn` acepta un `Action<string>` y cae a `Console.Error` si no se pasa.
Es lo razonable, pero significa que el mismo evento no firmado produce salidas distintas en
cada SDK, y una alerta sobre "cuántos productores faltan por migrar" no se puede escribir
contra los logs.

**Sugerencia:** que `warn` incremente además una métrica. El valor de etiqueta ya existe
—`flux_events_consumed_total{outcome="invalid_signature"}`,
[08-observability.md §2.1](../specification/08-observability.md)— pero hoy **solo se emite
cuando el evento muere en modo `Require`**, que es justo el escenario en el que ya no hay
migración que pilotar (ver §N). Un log es para leer; una migración se pilota con una
métrica.

### N. 🔴 Node es el único SDK que NO emite `outcome="invalid_signature"`

§2.1 lista `invalid_signature` entre los valores de `outcome`, y hay dos lecturas de cómo
contabilizar un fallo de firma en modo `Require`:

| SDK | `outcome` de un fallo de firma |
|---|---|
| Go, Rust, PHP, Java, **.NET** | `invalid_signature` (con `dlqreason` = `poison`) |
| **Node** (la referencia) | `poison` |

Este SDK sigue a la mayoría (`MetricLabels.ConsumeOutcomeFor`): la firma inválida se separa
del POISON común porque son dos incidentes distintos —basura frente a suplantación— con dos
respuestas distintas. Un pico de firmas rotas apunta a un productor con la clave equivocada
o a alguien reinyectando eventos; un pico de JSON corrupto, a un productor roto.
Confundirlos hace que la alerta no diga qué hacer. El `dlqreason` del evento **no** cambia,
porque ése sí es el enum cerrado de [04-errors.md §1](../specification/04-errors.md).

Pero mientras Node emita `poison`, `rate(flux_events_consumed_total{outcome="poison"})` mide
cosas distintas según el lenguaje del servicio — que es exactamente lo que
08-observability.md existe para evitar.

**Sugerencia:** que §2.1 diga explícitamente **cuándo** se emite `invalid_signature`, en vez
de limitarse a listarlo entre los valores posibles. Con eso, corregir `sdk-node` es una
línea; sin eso, cada SDK seguirá eligiendo, que es como se llegó aquí.

### O. La firma es la única parte del protocolo con **una sola** implementación correcta

Todo lo demás tolera divergencias menores: dos SDKs pueden ordenar las claves de `data` de
forma distinta y el ecosistema sigue funcionando, porque nadie compara bytes. La firma no.
Un byte de diferencia en `Serialize()` y la firma de .NET no verifica en Node — y el fallo
no aparece como "los SDKs divergen", aparece como **`INVALID_SIGNATURE` en producción**,
indistinguible de un ataque.

Eso convierte en requisitos de seguridad tres reglas que parecían de estilo, y en .NET las
tres estaban a una línea de romperse: el encoder por defecto escapa los no-ASCII (§J),
`ToString("O")` emite siete decimales (§C), y el orden de serialización no está garantizado
por contrato (de ahí los `[JsonPropertyOrder]` explícitos). Cualquiera de las tres, sola,
invalida todas las firmas del servicio.

**Sugerencia:** que la suite de conformidad incluya un caso de **firma cruzada** —una clave
fija, un evento fijo y la firma esperada en base64url— y no solo el envelope. Hoy cada SDK
comprueba que su propia firma verifica con su propia verificación, que es exactamente la
prueba que no demuestra nada.

### P. `Classification.RetryAfter` prometía más de lo que JetStream cumple

No es una fricción de .NET —afecta a los seis SDKs— pero se corrigió aquí al portar la
fase 5. La documentación decía "sobrescribe el backoff canónico para este intento", lo que
invita a construir lógica de reintentos sobre él. Y
[03-delivery.md §2.2](../specification/03-delivery.md) mide lo contrario: con `backoff`
configurado —y flux lo configura siempre— el delay del `nak` se honra **solo en la primera
reentrega**, y a partir de la segunda el servidor impone el array `backoff` sin devolver
error.

Ahora se documenta como **sugerencia para el primer reintento**. Es la tercera trampa de
JetStream de la misma familia (`ack_wait` sobrescrito por `backoff[0]`, el delay del `nak`
ignorado, y el publish de core que se evapora): **el servidor acepta la petición, no
devuelve error, y aplica otra cosa.** Ninguna se detecta leyendo código; solo midiendo.

---

## Ficheros

| Fichero | Contenido |
|---|---|
| `Protocol.cs` | Constantes verificadas y naming (`ParseSubject`, `SubjectToType`, `StreamName`, `DurableName`, `DlqSubject`, `SourceUri`, `NewEventId`) |
| `FluxEvent.cs` | El envelope tipado, `DataClassification`, `DlqReason` y sus conversores |
| `Envelope.cs` | `BuildEvent`, `Serialize`, `ParseEvent`, `DataAs`, `ToDlqEvent`, `StripDlqExtensions`, `FormatTime` |
| `ErrorClass.cs` | Las tres clases del protocolo |
| `FluxExceptions.cs` | `RetryableException`, `PermanentException`, `PoisonException`, `EnvelopeException`, `Classification` |
| `Classifier.cs` | Políticas configurables, transitorios por semántica, `EffectiveBudget` |
| `EventContext.cs` | Propagación implícita vía `AsyncLocal<T>` y `Activity.Current` |
| `ConsumerConfigMismatchException.cs` | Verificación L2 de la config efectiva, sin tipos de NATS |
| `Signing.cs` | Contrato y política de firma: `IEventSigner`, `IEventVerifier`, `VerificationMode`, `EventSigning.SignablePayload`, códigos POISON. **Sin criptografía** |
| `Validation.cs` | Contrato y política de validación L3: `ValidationMode`, `ValidationOptions`, `IEventValidator`, `SchemaValidationException`, `SchemaNotFoundException`. **Sin evaluador de esquemas** |
| `SchemaBundle.cs` | El `bundle.json` leído: subject → URI y URI → esquema. Solo `System.Text.Json` |
| `Metrics.cs` | `IMetricsSink`, `NoMetrics`, `InMemoryMetrics` y los enums de etiquetas |
| `TenantIsolation.cs` | `TenantIsolation`, `TenantFilterPolicy`, `TenantIsolationException` |
| `FluxBus.cs` | `ConnectAsync`, `PublishAsync`, `SubscribeAsync`, `DisposeAsync`. La conexión, publicar y el despacho |
| `PullLoop.cs`, `DlqStore.cs`, `Publisher.cs` | El consumo (lotes, `WIP`, parada), la insistencia en la DLQ y la publicación hasta saber qué pasó |

Y en el paquete aparte `Flux.Signing`:

| Fichero | Contenido |
|---|---|
| `Ed25519Signing.cs` | `SigningOptions`, `CreateSigner`, `CreateVerifier`, `GenerateKeyPair`. **Único fichero que conoce criptografía** |

Y en el paquete aparte `Flux.Validation`:

| Fichero | Contenido |
|---|---|
| `SchemaValidator.cs` | `Create`, `WithSchemaValidator` y el evaluador. **Único fichero que conoce JSON Schema** |

Y el utillaje del repositorio, que no se publica:

| Fichero | Contenido |
|---|---|
| `tools/Flux.ConformanceHarness/Program.cs` | Arnés de [conformidad cruzada](../conformance/harness/README.md): una operación por stdin, un resultado por stdout, exit 0 siempre |

## Desarrollo

```bash
dotnet build sdk-dotnet/Flux.sln
dotnet test sdk-dotnet/Flux.sln

# El arnés cross-SDK: compara los bytes de este SDK con los de los otros seis
dotnet build sdk-dotnet/Flux.sln -v quiet
node conformance/cross-sdk.mjs --only node,dotnet --verbose
```

La mayoría de los tests no requieren un broker: cubren naming, envelope, clasificación, contexto, la
verificación de config de consumidor, la firma, las métricas, el aislamiento de tenant y la parte pura de la
seguridad —que es donde vive la semántica del protocolo—. **Los de `tests/Flux.Tests/Integration/` arrancan su
propio `nats-server`** (permisos generados por `scripts/gen-acl.mjs`, streams y durables de `flux provision`,
TLS, credenciales): necesitan `NATS_SERVER`, `node` con `npm install` en `cli/` y `openssl`, y sin ellos se
**saltan con aviso**… salvo `FLUX_REQUIRE_BROKER=1`, que los convierte en un fallo (es lo que usa el CI):

```bash
(cd cli && npm install)
NATS_SERVER=/ruta/a/nats-server FLUX_REQUIRE_BROKER=1 FLUX_TEST_PORTS=4800-4899 dotnet test sdk-dotnet/Flux.sln
```

La conformidad contra un NATS real se verifica además con [`conformance/`](../conformance/).

> **Nota de procedencia.** *(Histórica: la Fase 6 —`security`— se escribió y ejecutó con `dotnet` 8.0.428 y `nats-server` 2.14.5.)*
> Este SDK se escribió en una máquina **sin `dotnet` instalado**,
> así que la suite la ejecuta el CI (`.github/workflows/spec.yml`, job *SDK .NET*). Las
> partes que sí se pudieron verificar localmente fueron las que se comparten con el SDK de
> Java, que sí se compiló y ejecutó: el orden de los atributos del envelope firmado, el
> DER de las claves PKCS#8/SPKI —comprobado byte a byte contra el que emite
> `KeyPairGenerator` de Java, que a su vez verifica contra Node— y el formato de exposición
> de Prometheus.
>
> **Actualización.** La tanda que trajo la validación L3, el sondeo de `num_pending`, el
> endurecimiento de `ParseEvent` y el arreglo del escapado fuera del BMP **sí se compiló y
> se ejecutó**, aunque en esa máquina siga sin haber `dotnet`: se descargaron el compilador
> (`Microsoft.Net.Compilers.Toolset`, que corre sobre .NET Framework) y el runtime de .NET 8
> por separado, se compilaron los cuatro proyectos contra las DLL de referencia de `net8.0`
> y se ejecutó la suite con un runner de xunit por reflexión. Sirve para lo que sirve —el
> `dotnet test` de verdad y el `restore` de NuGet los hace el CI—, pero significa que estos
> cambios no se escribieron a ciegas: el bug del emoji, por ejemplo, se encontró **corriendo
> los vectores**, no leyendo el código.

## Robustez del bucle de consumo

Dos bugs reales encontrados en el SDK de Node y corregidos aquí desde el primer día:

1. **Si la publicación en la DLQ falla, NO se hace `Term()`.** Terminar el mensaje borraría
   el evento sin haberlo guardado en ningún sitio. Se insiste (con `WIP`) y, si no es la última
   entrega, a los 15 s se deja sin resolver para que JetStream lo reentregue.
2. **Un fallo inesperado del despacho no mata el bucle.** Sin el `catch` que envuelve cada
   mensaje, una excepción rompería el bucle y el consumidor dejaría de consumir
   **en silencio**: sin log, y con `Connected == true`, así que el healthcheck seguiría
   diciendo que todo va bien. Un consumidor muerto que parece vivo es peor que uno que se
   cae.
