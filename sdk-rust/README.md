# flux SDK para Rust

Cliente del **flux Event Protocol v1** — CloudEvents 1.0 sobre NATS JetStream.
Nivel de conformidad: **L2**, y **L3** con la feature `validation` activada
([00-protocol.md §5](../specification/00-protocol.md)).

El contrato normativo vive en [`specification/`](../specification/); si algo de este
README diverge de la spec, manda la spec.

```toml
[dependencies]
flux = { path = "../sdk-rust" }   # o git = "https://github.com/charlessonamericantrading/flux"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
serde = { version = "1", features = ["derive"] }
```

Requiere **Rust 1.88+** (el mínimo lo impone `async-nats` 0.50, que declara
`rust-version = "1.88.0"`; la cadena de dependencias, en `Cargo.toml`), `async-nats` 0.50.x
y un runtime Tokio.

Esa cifra se **mide**, no se hereda: con 1.87 `cargo` se niega a compilar
(`async-nats@0.50.0 requires rustc 1.88.0`) y con 1.88 compila, con y sin features. El job
`sdk-rust` de CI lo ejecuta en cada PR: lee `rust-version` de `Cargo.toml`, instala ese
toolchain y hace `cargo check --all-targets` con y sin `--all-features`, así que la
declaración y la realidad no pueden separarse sin que CI lo diga. En local es lo mismo:

```bash
msrv=$(sed -n 's/^rust-version *= *"\([^"]*\)".*/\1/p' Cargo.toml)
rustup toolchain install "$msrv" --profile minimal   # no cambia tu toolchain por defecto
cargo "+$msrv" check --all-targets --all-features
```

Antes valía 1.83 —el mínimo de nuestro propio código, no el del árbol de dependencias— y
nada lo comprobaba: CI usa `stable`.

| Feature | Por defecto | Qué añade | Coste |
|---|---|---|---|
| `signing` | **no** | Firma Ed25519 de eventos ([07-signing.md](../specification/07-signing.md)) | `ed25519-dalek` 2.x + `curve25519-dalek` |
| `validation` | **no** | Validación L3 del payload contra su JSON Schema ([00-protocol.md §5](../specification/00-protocol.md)) | `jsonschema` 0.46 **sin features por defecto** (sin `reqwest`, sin `rustls`) |

Las dos van detrás de una feature por el mismo motivo: son **opt-in en el protocolo** —un
evento sin firma sigue siendo válido, y L3 es un nivel al que un SDK sube cuando quiere—
así que su coste también debe ser opt-in. Arrastrar `curve25519-dalek` o un validador de
JSON Schema al árbol de dependencias de **todo** servicio del ecosistema, con su tiempo de
compilación y su superficie de auditoría, sería cobrar a todos por lo que usan unos pocos.
`cargo build` sin features sigue funcionando y sigue siendo un SDK L2 completo.

Las métricas y el aislamiento de tenant **no** son opcionales: son parte del contrato L2 y
van siempre.

`flux::CONFORMANCE_LEVEL` refleja la compilación (`"L3"` con `validation`, `"L2"` sin
ella). Es lo honesto: un binario sin la feature no valida nada, y declarar L3 sería mentir
en la única constante que alguien va a mirar para saber qué esperar del SDK.

---

## Publicar

```rust
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PedidoCreado {
    pedido_id: String,
    cliente_id: String,
    aggregate_version: u64,
    total_cents: i64,
    moneda: String,
}

let bus = flux::connect(
    flux::ConnectOptions::new("nats://localhost:4222", "pedidos-api", "produccion", "3.4.1")
        .with_tenant_id("acme")
        .with_schema_base_url("https://schemas.internal"),
)
.await?;

bus.publish_with(
    "pedidos.pedido.v1.creado",
    &PedidoCreado {
        pedido_id: "ped-123".into(),
        cliente_id: "cli-987".into(),
        aggregate_version: 1,
        total_cents: 9990,
        moneda: "EUR".into(),
    },
    flux::PublishOptions::default().with_aggregate_id("ped-123"),
)
.await?;
```

**Solo escribes subject, `data` y opcionalmente el `aggregate_id`.** El SDK rellena `id`
(UUIDv7), `source`, `time`, `specversion`, `type`, `dataschema`, `correlationid`,
`causationid`, `producerversion` y `traceparent`. Si tu código asigna alguno de esos a
mano, está mal — [01-envelope.md §5](../specification/01-envelope.md).


## ⚠️ Clippy: el CI es más estricto que tu máquina

El job de CI usa `dtolnay/rust-toolchain@stable`, es decir, **el stable del día**. Si tu
toolchain local va por detrás, `cargo clippy -- -D warnings` puede pasar en local y
fallar en CI con lints que tu versión aún no conoce.

Pasó de verdad: `unnecessary_wraps` sobre un método `&self` no lo marcaba clippy 1.96 y
sí 1.98.

Antes de dar por bueno un cambio:

```bash
rustup update stable
cargo clippy --all-targets -- -D warnings              # sin features
cargo clippy --all-targets --all-features -- -D warnings
```

**Las dos invocaciones**, porque las features cambian qué código se compila: un stub
`#[cfg]`-eado sin la feature `validation` deja de usar `self` y de poder fallar, y eso
son dos lints que la compilación completa no ve.

## Consumir

```rust
let sub = bus
    .subscribe("pedidos.pedido.v1.creado", |ev: flux::Event, _d| async move {
        let pedido = ev.data_as::<PedidoCreado>()?;   // PERMANENT → DLQ inmediato

        if ya_procesado(&ev.id).await { return Ok(()); }   // idempotencia: OBLIGATORIA
        hacer_el_trabajo(&pedido)
            .await
            .map_err(|e| flux::FluxError::retryable("proveedor caído").with_source(e))?;
        Ok(())                                        // Ok(()) == ack explícito
    })
    .await?;

sub.unsubscribe();
```

- **`Ok(())` ACK-ea.** Devolver `Err` clasifica el error y produce `nak`, `term` o
  `term`+alerta. El SDK jamás confirma un mensaje antes de que el handler termine.
- **Todo handler DEBE ser idempotente.** La garantía es *at-least-once*: los duplicados
  llegan, no son un fallo. Elige una de las tres estrategias de
  [03-delivery.md §4](../specification/03-delivery.md).
- **Nunca asumas orden.** Incluye `aggregateVersion` en `data` y filtra con
  `WHERE aggregate_version < $n`.

> El tipo del primer parámetro del closure **hay que anotarlo** (`|ev: flux::Event, _d|`).
> Ver la fricción **H** más abajo: no es un capricho de estilo, es una limitación de la
> inferencia de Rust sobre closures que implementan un trait genérico.

## Errores

```rust
return Err(flux::FluxError::retryable("proveedor 503")
    .with_retry_after(Duration::from_secs(5))
    .into());
return Err(flux::FluxError::permanent("pedido ya cancelado")
    .with_code("PEDIDO_YA_CANCELADO")
    .into());
```

| Clase | Qué es | Acción |
|---|---|---|
| `ErrorClass::Retryable` | Timeout, `ECONNRESET`, HTTP 429/502/503/504 | `nak` + backoff |
| `ErrorClass::Permanent` | Falla el schema, regla de negocio, HTTP 400/403/404/422 | `term` + DLQ inmediato |
| `ErrorClass::Poison` | JSON malformado, falta un atributo CloudEvents o una extensión obligatoria del perfil flux | `term` + DLQ + alerta |

`parse_event` etiqueta cada fallo con un `code` estable —el mismo que dan Node, Python, Go,
Java y .NET ante el mismo cuerpo— porque es lo que acaba en la columna de la DLQ y en las
métricas. Además de `MALFORMED_JSON`, `NOT_AN_OBJECT`, `UNSUPPORTED_SPECVERSION`,
`MISSING_REQUIRED_ATTRIBUTE`, `UNSUPPORTED_CONTENT_TYPE` e `INVALID_ATTRIBUTE_TYPE`:

| `code` | Cuándo |
|---|---|
| `MISSING_REQUIRED_EXTENSION` | Falta —o vale `null` o `""`— `correlationid`, `tenantid`, `producerversion` o `dataclassification`. No se les asume un default: un `dataclassification` tomado como `internal` haría circular PII con 30 días de retención en vez de 7, y un `tenantid` tomado como `system` cruzaría fronteras de tenant ([§3.1](../specification/01-envelope.md)) |
| `INVALID_DATACLASSIFICATION` | `dataclassification` fuera de `{public, internal, confidential, restricted}`. El vacío se evalúa **antes**: `""` es `MISSING_REQUIRED_EXTENSION` |
| `UNKNOWN_ROOT_ATTRIBUTE` | Atributo raíz fuera de la lista cerrada. Incluye `{"ID": …}`: la comparación de nombres es case-sensitive ([§2.3](../specification/01-envelope.md)) |
| `WRONG_ATTRIBUTE_TYPE` | Un atributo de texto llegó como número, booleano u objeto. `serde` ya lo rechazaría al deserializar el struct, pero con el código genérico de desajuste de tipo; se comprueba antes para que el operador distinga un `{"tenantid": 42}` de un `{"dlqattempts": "seis"}` ([§2.4](../specification/01-envelope.md)) |

**Default de lo desconocido: `RETRYABLE` con presupuesto acotado de 2 entregas**
([04-errors.md §2.1](../specification/04-errors.md)).

```
Error reconocido como transitorio (ECONNRESET, 503) → 6 entregas, hasta 51 min
Error desconocido                                   → 2 entregas, ~30 s
Error reconocido como permanente (400, 422)         → 1 entrega, sin espera
```

El presupuesto **no** se configura en `max_deliver`: eso es por consumidor, no por mensaje,
y bajarlo a 2 recortaría también los reintentos de los `RETRYABLE` reconocidos. El
clasificador rellena `Classification::max_attempts` solo para los errores desconocidos y el
runtime aplica `min(max_deliver, max_attempts)` a ese error concreto.

```rust
flux::ConnectOptions::new(/* … */).with_classifier(flux::ClassifierOptions {
    unknown_policy: flux::UnknownPolicy::RetryableBounded, // o Permanent / Retryable
    unknown_retry_budget: 2,
    timeout_policy: flux::ErrorClass::Retryable,
    rules: vec![],
})
```

Para que el clasificador reconozca un status HTTP, envuelve el fallo con
`flux::HttpError::new(status, msg)` o registra una regla en `rules` que reconozca el error
de tu cliente HTTP.

> ⚠️ **`with_retry_after` es una sugerencia para el PRIMER reintento, no un control del
> calendario.** Con `backoff` configurado —y flux lo configura siempre— JetStream ignora el
> delay de un `nak` a partir de la segunda reentrega, sin avisar
> ([03-delivery.md §2.2](../specification/03-delivery.md)). Un `Retry-After: 5` de un
> proveedor acorta el primer reintento y nada más. Ver la fricción **G**.

---

## Firma de eventos (opcional)

[07-signing.md](../specification/07-signing.md). Traslada la autenticidad **del canal al
evento**: hoy la garantiza la ACL del broker, y eso deja tres huecos —un evento sacado del
stream y reinyectado, un evento exportado a un data lake donde ya no hay ACL, y un broker
comprometido que fabrica eventos—. Un evento firmado sigue siendo verificable dentro de un
fichero, un backup o un correo.

```toml
flux = { path = "../sdk-rust", features = ["signing"] }
```

```rust
// Productor
flux::ConnectOptions::new(/* … */).with_signing(
    flux::SigningOptions::default().with_private_key(&pem_privada, "pedidos-api-3"),
);

// Consumidor
flux::ConnectOptions::new(/* … */).with_signing(
    flux::SigningOptions::default()
        .with_public_key("pedidos-api-3", &pem_publica)   // activa
        .with_public_key("pedidos-api-2", &pem_retirada)  // RETIRADA, conservada
        .with_verify(flux::VerificationMode::Require),
);
```

| Modo | Evento sin firma | Firma inválida |
|---|---|---|
| `Off` (**default**) | Se acepta | Se acepta (no se mira) |
| `Warn` | Se registra por el `LogFn` y se acepta | Se registra y se acepta |
| `Require` | POISON `MISSING_SIGNATURE` | POISON `INVALID_SIGNATURE` / `UNKNOWN_SIGNING_KEY` / `SIGNING_KEY_MISMATCH` |

Cinco cosas que un port suele dar por hechas y no lo están:

- **La clave es del servicio**: `<servicio>-<n>`, y ese servicio tiene que ser el del `source`. Si no,
  quien verifica lo rechaza (`SIGNING_KEY_MISMATCH`) y el SDK no conecta: nadie firma en nombre de otro.
- **`Warn` no es un adorno.** Adoptar la firma en un ecosistema en marcha exige un periodo
  en el que unos productores firman y otros no; pasar directo a `Require` convierte en
  POISON todo evento de un servicio aún no migrado.
- **`Warn` DEBE ser observable** ([§7.1](../specification/07-signing.md)). Un evento
  aceptado en `warn` se cuenta igual como
  `flux_events_consumed_total{outcome="invalid_signature"}` — **no basta con escribir en el
  log**. Sin esa métrica, `warn` es inútil para lo único que existe, *pilotar la migración*:
  la pregunta "¿cuántos eventos siguen sin firma y de qué productores?" no la contesta un
  log, hay que buscarla a mano en siete servicios. Por eso `Verifier::check` devuelve
  `Ok(Some(code))` en vez de tragarse el fallo, y por eso el aviso **sustituye** al `ok` en
  vez de sumarse: contarlo dos veces rompería `sum by (outcome) == total consumido`.
- **Un fallo de firma se cuenta como `invalid_signature`, no como `poison`**
  ([§7.2](../specification/07-signing.md)), aunque su `dlqreason` en la DLQ sí sea `poison`.
  Son dos preguntas distintas: `poison` es "un productor publica basura" —un bug de
  serialización—; `invalid_signature` es "alguien publica eventos que no son suyos" —un
  incidente de seguridad, o una migración a medias—.
- **Una clave RETIRADA sigue verificando** mientras se conserve su pública (mínimo 90 días,
  la retención de la DLQ). Retirar una clave impide **emitir** con ella, no **verificar** lo
  ya emitido. Es la regla que más se equivoca, y equivocarla convierte una rotación
  rutinaria en la invalidación retroactiva de todo el historial.
- **Un evento que pasó por la DLQ sigue verificando.** Las extensiones `dlq*` se añaden
  después de firmar y la verificación las ignora; si no lo hiciera, todo evento en la DLQ
  parecería manipulado.

**Formato de clave: PEM** —PKCS#8 la privada, SPKI la pública—, el mismo que Node, Python,
Go, Java, .NET y PHP. Una clave generada por cualquier SDK vale en todos los demás. También
se acepta la clave cruda en base64 (32 bytes de semilla, o los 64 de "secret key" de
libsodium), porque es la forma en que la entregan algunos gestores de secretos.
`flux::generate_key_pair()` devuelve el par en PEM.

La interoperabilidad no se afirma, se fija con un test: `signing::tests` lleva un **vector
FIJO** —la semilla del TEST 1 de RFC 8032, un evento literal y su firma en base64url— que
producen y aceptan por igual este SDK, `node:crypto` y `sodium_crypto_sign_detached` de PHP.
Si alguien toca el serializador, el orden de claves o el formato de `time`, ese test cae
antes que cualquier despliegue.

## Validación de esquema — L3 (opcional)

[00-protocol.md §5](../specification/00-protocol.md). Sin esto, un productor puede publicar
un payload que viola su propio `dataschema` y **nadie se entera** hasta que un consumidor
—posiblemente de otro equipo, en otro lenguaje y otra semana— se atraganta. El error
aparece lejísimos de su causa: el que lo ve no puede arreglarlo y el que puede arreglarlo no
lo ve. Validar en `publish()` lo convierte en un fallo del servicio que lo generó.

```toml
flux = { path = "../sdk-rust", features = ["validation"] }
```

```rust
use flux::validation::{SchemaBundle, ValidationOptions};

// El bundle se despliega CON el servicio. Con include_str! viaja dentro del binario.
let bundle = SchemaBundle::from_json(include_str!("../schemas/bundle.json"))?;

let bus = flux::connect(
    flux::ConnectOptions::new("nats://localhost:4222", "pedidos-api", "produccion", "3.4.1")
        .with_validation(ValidationOptions::strict(bundle)),
).await?;

// Ahora esto devuelve Err(FluxError::SchemaValidation) y NO llega al bus:
bus.publish("pedidos.pedido.v1.creado", &json!({ "totalCents": "9990" })).await?;
```

| Modo | Qué hace |
|---|---|
| `Off` (**default**) | No valida. Nivel L2, coste cero: no se compila ni un esquema |
| `Warn` | Registra por el `logger` y publica igual |
| `Strict` | **`publish()` falla.** El contrato roto es un fallo del productor |

`Warn` no es un adorno: introducir validación en un ecosistema en marcha exige un periodo en
el que se sabe qué se rompería **antes** de romperlo. Pasar directo a `Strict` convierte en
fallo de publicación todo payload que llevaba meses circulando mal sin que nadie lo supiera.

`ValidationOptions::strict(bundle).with_on_consume(true)` valida **también al consumir**. Un
fallo ahí se clasifica **PERMANENT** —el evento es sintácticamente correcto pero incumple su
contrato, así que reintentarlo dará exactamente lo mismo— y va directo a la DLQ con
`dlqreason = permanent` y `outcome = invalid_schema`. Es defensa en profundidad: el sitio
donde un contrato roto se arregla es el productor.

**Se reportan TODOS los errores, no solo el primero.** De uno en uno, arreglar un payload con
tres campos mal cuesta tres despliegues:

```text
el payload de `pedidos.pedido.v1.creado` no cumple su esquema (…/creado/1.0.0.json):
  · /totalCents "9990" is not of type "integer"
  · /moneda "euros" does not match "^[A-Z]{3}$"
```

Dos errores propios, con códigos estables para las métricas: `FluxError::SchemaValidation`
(`INVALID_SCHEMA`) y `FluxError::SchemaNotFound` (`SCHEMA_NOT_FOUND`). Son códigos distintos
a propósito — "el payload está mal" y "el servicio se desplegó con un bundle viejo" son dos
incidentes con dos respuestas.

### El bundle es dato, no una petición HTTP

El `dataschema` es una URI, pero un SDK L3 **NO DEBE** resolverla por red al publicar
(§5). Validar está en la ruta caliente —una petición por evento es inaceptable— y una caché
con TTL es peor que el problema: abre una ventana en la que dos servicios validan el mismo
subject contra versiones distintas del mismo esquema, y ninguno de los dos falla.

El bundle lo genera [`scripts/bundle-schemas.mjs`](../scripts/bundle-schemas.mjs) y se
despliega con el servicio, así que la versión del esquema queda clavada a la versión del
servicio — que es justo lo que `producerversion` promete poder acotar. Por eso `jsonschema`
se compila **sin sus features por defecto**: las de serie traen `resolve-http`, y con él
`reqwest` y `rustls`, para ir a buscar `$ref`s por red. Un `$ref` remoto en el bundle falla
al **arrancar**, no en producción.

El bundle resuelve además el `dataschema` exacto de cada subject: gana sobre
`schema_base_url`, que solo puede asumir el `.0.0` del mayor. Dentro de un mayor todo es
BACKWARD-compatible, así que el MINOR más alto acepta lo que aceptan los anteriores.

> ⚠️ **La trampa del draft.** Los esquemas de flux declaran
> `$schema: .../draft/2020-12/schema`. Un validador configurado para draft-07 **no falla con
> un error de versión**: falla con `no schema with key or ref ".../2020-12/schema"`, que no
> dice nada útil y manda a buscar un fichero que no falta. Aquí el draft se detecta del
> propio `$schema` y no se fuerza ninguno.

## Métricas

[08-observability.md](../specification/08-observability.md), normativo para L2. Las siete
métricas, con sus nombres y etiquetas exactos, **son contrato entre SDKs**: si el de Rust y
el de Go nombraran distinto la tasa de DLQ, un panel del ecosistema sería imposible.

```rust
let metrics = std::sync::Arc::new(flux::InMemoryMetrics::new());
let bus = flux::connect(
    flux::ConnectOptions::new(/* … */).with_metrics(metrics.clone()),
).await?;

// Sírvelo tal cual en /metrics
println!("{}", metrics.render());
```

El default es `NoMetrics`: un SDK no debe imponer un backend. `InMemoryMetrics` es un
recolector **sin dependencias** que renderiza el formato de texto de Prometheus; si ya usas
un cliente de Prometheus o OpenTelemetry, implementa `MetricsSink` contra él — lo que
importa es conservar los nombres.

⚠️ **`MetricsSink` tiene un método por métrica con parámetros propios, no un
`labels: HashMap`.** No es estilo: un mapa de etiquetas es exactamente el agujero por el que
se cuela un `tenantid` que multiplica las series temporales. Con esta forma, etiquetar por
tenant exige cambiar la firma del trait, y eso se ve en una revisión. **Nunca** se etiqueta
por `tenantid`, `id` ni `correlationid` (§2.2); para eso están las trazas.

El último bucket del histograma es `30` porque **es el `ack_wait`**: un handler que cae ahí
está a punto de que su mensaje se reentregue mientras aún se ejecuta. Un test
(`metrics::tests::el_ultimo_bucket_es_el_ack_wait`) lo ata a `DEFAULT_ACK_WAIT` para que no
se desincronicen.

### `flux_consumer_pending`: metadatos **y** sondeo

Es la única de las siete que no sale limpiamente del flujo de eventos, y
[§2.3](../specification/08-observability.md) exige **las dos** fuentes, porque cada una falla
justo donde la otra sirve:

| Fuente | Coste | Falla cuando… |
|---|---|---|
| Metadatos de cada entrega | Gratis, fresco en cada evento | **No llegan mensajes** — y ése es el caso que importa |
| Sondeo de `num_pending` | Una petición cada ~15 s | Nunca, mientras haya conexión |

El razonamiento es el que decide la regla: **si el bucle del consumidor muere, dejan de
entregarse mensajes**, así que una métrica alimentada solo desde los metadatos se queda
plana en su último valor en vez de crecer. Un panel dibuja una línea horizontal, que es
indistinguible de "no pasa nada" — mientras `is_connected()` sigue diciendo que todo va
bien. El sondeo sigue corriendo y reporta el `num_pending` creciente: **ésa** es la señal, y
es la que dispara la alerta de "consumidor atascado" de §4.

```rust
flux::ConnectOptions::new(/* … */)
    .with_metrics(metrics.clone())
    .with_pending_poll(std::time::Duration::from_secs(15));  // el default
    // Duration::ZERO es lo mismo: el sondeo no se desactiva (08 §2.3)
```

Un fallo del sondeo **no afecta al consumo**: es telemetría, corre en su propio task y una
petición perdida se recupera sola en el siguiente tick. Solo se sondea si hay `metrics`
configurado —sin destino, la petición no le sirve a nadie— y el task muere con
`unsubscribe()` o `close()`.

## Entrega: lo que hace el SDK para no perder nada en silencio

- **Lotes de ~1 s de trabajo** (1 al empezar, hasta 100) y `WIP` cada 15 s para todo lo pedido. Un
  durable borrado se reabre solo, avisando por el `logger`.
- **`Bus::close()`** espera al handler en curso y a su ack (hasta 25 s) y devuelve con `nak` lo
  pedido sin empezar.
- **`publish()`**: sin conexión falla sin encolar nada. Si la conexión cae con el envío en vuelo,
  **bloquea** y repite el mismo `id` y los mismos bytes hasta saber el resultado (o hasta
  `close()`); acota con `tokio::time::timeout` solo si puedes vivir sin saberlo. El payload máximo es
  `MAX_PUBLISH_BYTES` (1 040 384): el resto del MiB es para las extensiones de la DLQ.
- **Retención**: `confidential` y `restricted` llevan `Nats-TTL` (7 días y 1 día), también en la
  DLQ. El stream necesita `allow_msg_ttl`; sin él, `NOT_PROVISIONED` (`flux provision`).
- **Replay**: con la secuencia de la DLQ usa `replay_from_dlq_at(evento, seq)`; repetirlo dentro
  de la ventana de dedupe devuelve error en vez de un `Ok` falso.
- **Última entrega**: si la DLQ no contesta, se insiste con `WIP` hasta guardarlo.

## Aislamiento de tenant

[09-multitenancy.md §3](../specification/09-multitenancy.md). El Modelo A de v1 mezcla todos
los tenants en un stream por dominio y **el aislamiento es una convención del SDK, no una
frontera del broker**.

```rust
flux::ConnectOptions::new(/* … */)
    .with_tenant_id("acme")
    .with_tenant_isolation(flux::TenantIsolation::Strict);
```

- En `Strict`, **suscribirse sin filtro de tenant es un `FluxError::TenantIsolation`**, no
  un descuido silencioso. Ese es el punto entero de la sección: un filtro que hay que
  acordarse de poner es un filtro que alguien olvidará, y el fallo —ver los datos de otro
  tenant— no produce ningún error; produce un incidente de privacidad que se descubre
  semanas después.
- El filtrado ocurre **antes del handler**. El evento ajeno se **ACKea** y se descarta: no
  es un fallo, no es para nosotros.
- **`"system"` NO cuenta como filtro.** Es la *ausencia* de tenant, reservada a los eventos
  de plataforma, y está prohibido usarla como comodín (§5). Como además es el valor por
  defecto cuando no se configura ninguno, si contase el modo estricto no protegería
  precisamente en el caso más probable: el de quien olvidó configurar el tenant.

Lo que `Strict` **no** hace: cerrar las dos amenazas que §1 declara descubiertas —un
productor legítimo comprometido que publica con el `tenantid` de otro, y un consumidor
comprometido que lee el subject entero—. Para eso hace falta el Modelo B (una account de
NATS por tenant). Lo que sí añade la firma es que alterar el `tenantid` en tránsito o en
reposo **invalida la firma** (§4).

## Estado replicado

[10-state.md](../specification/10-state.md). Extensión **opcional** de v1.1 (capacidad `state`):
el **valor actual** de un agregado, que su dueño publica y los demás observan. Un evento dice
*qué pasó*; el estado lleva *el dato*. Sustituye a `GET /clientes/123` (`get`), a la carga
inicial (`watch` entrega una foto completa) y al polling de cambios (`watch` sigue entregándolos),
sin recrear la API que flux quiere eliminar. No va detrás de una feature: no añade ninguna
dependencia y un servicio que no lo use no paga nada por él.

```rust
use serde_json::json;

// El dueño escribe. `aggregateVersion` lo pone él: es el contador monotónico de SU agregado.
let r = bus.state()
    .put_with(
        "clientes.cliente.v1", "cli-1",
        &json!({ "clienteId": "cli-1", "nombre": "Ana", "email": "ana@example.com", "aggregateVersion": 7 }),
        flux::PutOptions::default().with_tenant_id("acme"),
    )
    .await?;                                   // StateWrite { applied, outcome, revision, … }

bus.state().delete("clientes.cliente.v1", "cli-1", 8).await?;      // una lápida, con su versión

// Quien observa: una foto completa y después los cambios, por el mismo canal.
let vigilante = bus.state()
    .watch_with(
        "clientes.cliente.v1",
        |entrada: flux::StateEntry, _entrega| async move {
            if entrada.deleted {
                // El derecho de supresión se cumple AQUÍ: borra o anonimiza tu copia local.
                return Ok(());
            }
            // UPDATE … WHERE aggregate_version < entrada.aggregate_version
            Ok(())
        },
        flux::WatchOptions::default().with_tenant_id("acme").on_synced(|| println!("réplica lista")),
    )
    .await?;
vigilante.wait_synced().await;                 // `on_synced` como Future

let actual = bus.state().get_with("clientes.cliente.v1", "cli-1",
    flux::GetOptions::default().with_tenant_id("acme")).await?;    // Option<StateEntry>
```

| Operación | Devuelve | Qué hace |
|---|---|---|
| `put` / `put_with` | `StateWrite { applied, outcome: ok \| stale, revision, attempts, own_write }` | Escritura **condicional**: lee la secuencia (`DIRECT.GET`), no escribe si la versión no avanza y publica con `Nats-Expected-Last-Subject-Sequence` |
| `delete` / `delete_with` | `StateWrite` | `put` de una **lápida** con su `aggregate_version`; el valor anterior **sale del stream** |
| `get` / `get_with` | `Option<StateEntry>` | Lectura puntual por `DIRECT.GET`. `None` si no existe **y** si hay lápida |
| `watch` / `watch_with` | `StateWatch` | Durable `last_per_subject`: foto + cambios. `wait_synced()`, `is_synced()`, `unsubscribe()` |

Lo que el SDK hace y no te dice:

- **`stale` no es un error**, y una versión **igual** tampoco avanza. Sí lo es ignorarlo: un dueño
  que necesita su valor en el estado y recibe `stale` tiene un contador que retrocede. **La
  trampa:** borrar la fila y recrearla con `aggregateVersion: 1` da `stale` y la clave **sigue
  borrada**, sin ningún error: una clave borrada solo se recrea con una versión **estrictamente
  mayor** que la de su lápida.
- **Reconoce su propia escritura** (paso 1b): si el acuse se pierde y el reintento relee su
  propio `id`, el resultado es `ok` con `own_write: true`, no un `stale` con su propio dato. Por
  eso el `id` y los bytes son **los mismos en todos los intentos**.
- **Reconoce los dos códigos de conflicto de secuencia**: `10071` (un nodo) y `10164` (un cluster
  bajo carrera, **sin número**). Un SDK que solo vea el 10071 pasa todo contra un NATS de un nodo y
  no reintenta en producción. Tres intentos; agotados, [`FluxError::StateConflict`] (RETRYABLE).
- **Todo se valida antes de la red**, en este orden: dominio reservado, forma del contrato, clave,
  tenant, `aggregateVersion`, clasificación, y con L3 el esquema. El broker **no** valida la clave
  (acepta `*`, `a.b` —dos tokens: la entrada queda fuera de todo filtro— y 2000 caracteres).
- **El tenant se resuelve** de la opción de la llamada, del evento en curso (un estado derivado en
  un handler pertenece al tenant del evento que lo causó) y de `ConnectOptions::with_tenant_id`.
  **No hay tenant por defecto**: sin ninguno, `INVALID_TENANT_FOR_STATE`, no `system`. **Un `watch`
  solo usa la opción y `connect()`, nunca el evento en curso**: no corre dentro de un handler, y
  heredar el tenant del evento que se esté procesando haría depender su filtro de qué evento llegó
  primero (10-state.md §2.4).
- **`7.0` no vale como `aggregateVersion`** (`serde_json` lo lee como `f64`): `MISSING_AGGREGATE_VERSION`.
  En Node es indistinguible de `7` (un límite del lenguaje, 10-state.md §3.4).
- **Sin `classification`, un `put` usa `confidential`**, no el valor por defecto de la conexión; `restricted` se rechaza.
- **Siempre por JetStream**: un `publish` de core a un subject de estado sobrescribe sin chequeo ni acuse.
- **Sin `STREAM.INFO` del stream de estado**: lista todas las claves y todos los tenants. El stream
  y el durable los aprovisiona `flux provision`; sin ellos, `NOT_PROVISIONED`, y para el stream el
  mensaje nombra **las dos causas** (no existe, o existe sin `allow_direct`: se ven igual).
- **`on_synced` se invoca una vez por `watch`** (ni por reconexión ni tras un `resync`), con la foto ya
  procesada; con el contrato vacío, de inmediato. Si lo pendiente lo termina **otra copia** con el
  mismo durable, se sondea el consumidor (`num_pending` y `num_ack_pending` a cero). Cada réplica
  que necesite la foto entera usa `WatchOptions::with_replica(n)` (durable `…__R<n>`). **`watch` toma un
  tenant** (`WatchOptions::with_tenant_id`): un servicio que observa N tenants hace N llamadas y
  recibe N `on_synced`; combinarlas es de la aplicación.
- **Un `watch` vivo sobrevive a `flux state resync`** (borrar y recrear su durable). `async-nats` 0.50
  da por terminado el flujo de mensajes al recibir `409 Consumer Deleted` (`Err` y después `None`), y
  el bucle del SDK **salía en silencio**: un `watch` muerto con la conexión sana. Medido: **tras el
  `resync` no llegaba nada nunca** (120 s, ni un `put` en vivo). Ahora **reabre el consumo**
  (`CONSUMER.INFO` por nombre con backoff, **sin `CONSUMER.CREATE`**, comprobando la configuración:
  un durable recreado con otro filtro no se consume), avisa por el `logger` y `close()` lo detiene.
  Tarda **0,2–0,3 s** en entregar la foto otra vez.
- Una entrada que el handler rechaza para siempre va a `dlq.state.<contrato>` **sin el dato**
  (`data` es `{ key, revision }`) y **sin la firma**; un mensaje ilegible no se copia en ninguna
  forma. El estado **no se reproduce** desde la DLQ: la recuperación es `flux state resync`. Un error
  que **no es de flux** (un `sqlx::Error`, un `HttpError`, un `io::Error`) deja en `dlqerror` solo su
  código y una frase fija (`UNKNOWN: error sin clasificar de la aplicación; el mensaje se omite…`):
  el mensaje de un driver puede citar la fila entera. **Un error de flux** (`FluxError::permanent(…)`)
  conserva su mensaje, **sin su cadena de causas**: no debe contener valores de la entrada.

### Los siete códigos

| Código | Clase | Variante |
|---|---|---|
| `INVALID_STATE_CONTRACT` | PERMANENT | `FluxError::InvalidStateContract` |
| `INVALID_TENANT_FOR_STATE` | PERMANENT | `FluxError::InvalidTenantForState` |
| `INVALID_STATE_KEY` | PERMANENT | `FluxError::InvalidStateKey` |
| `MISSING_AGGREGATE_VERSION` | PERMANENT (también al consumir) | `FluxError::MissingAggregateVersion` |
| `STATE_SUBJECT_MISMATCH` | **POISON** | `FluxError::StateSubjectMismatch` |
| `STATE_CONFLICT` | RETRYABLE | `FluxError::StateConflict` |
| `RESERVED_DOMAIN` | PERMANENT | `FluxError::ReservedDomain` — también en `publish()` y `subscribe()` |

Cada uno con `code()` y `class()` como `NotProvisioned`; la aplicación no puede sustituir el
código. Un contrato mal formado (`clientes.cliente`) es `INVALID_STATE_CONTRACT`, el séptimo (antes
era un `FluxError::InvalidSubject` sin código de estado); un dominio reservado, `RESERVED_DOMAIN`, que
se evalúa antes.

### Permisos exactos por rol

Escritos a mano en [`tests/state.rs`](tests/state.rs) a partir de `protocol.json` → `state.acl` y
**ejecutados**: el ciclo de aceptación (100 claves → observador nuevo → lápida → `get` = `None`)
pasa con ellos **sin una sola violación del broker**, y quitar cada permiso falla con un error que
nombra el subject. Un test cruza cada permiso con los patrones de `protocol.json`.

| Rol | `publish` | `subscribe` |
|---|---|---|
| **Dueño** de `<dom>` | `state.<dom>.>` · `$JS.API.DIRECT.GET.STATE_<DOM>.state.<dom>.>` | `_INBOX.<servicio>.>` |
| **Observador** de `<contrato>` y `<tenant>` (durable `<d>` = `flux::state_durable_name(servicio, contrato, Some(tenant))`) | `$JS.API.CONSUMER.INFO.STATE_<DOM>.<d>` · `$JS.API.CONSUMER.MSG.NEXT.STATE_<DOM>.<d>` · `$JS.ACK.STATE_<DOM>.<d>.>` · `$JS.API.DIRECT.GET.STATE_<DOM>.state.<dom>.<agr>.v<M>.<tenant>.*` · `dlq.state.<dom>.<agr>.v<M>` · `$JS.API.STREAM.INFO.DLQ_<DOM>` | `_INBOX.<servicio>.>` |

- **Nunca `STREAM.INFO.STATE_<DOM>`** a un observador: con un `subjects_filter` lista todas las
  claves y todos los tenants (A-39). Este SDK no lo usa.
- `CONSUMER.CREATE.STATE_<DOM>.<d>.<filtro>` es **solo de desarrollo**: en producción el durable lo
  crea `flux provision`, y el SDK lo encuentra con `CONSUMER.INFO` y compara su config con la pedida
  (canónica + `last_per_subject` + el filtro): uno distinto es `ConsumerConfigMismatch`.
- Los tres permisos del durable `<servicio>__dlq_state_<dom>` que `protocol.json` da al **dueño**
  son para **leer** su DLQ de estado: este SDK no implementa ese lector y no los pide.
- Un `ack` denegado no lanza (06-security.md §3.7): la entrada se reentrega para siempre. No puede
  ser un `Result`, pero **no** pasa en silencio: el `logger` recibe la denegación.

### Funciones puras, para el arnés cruzado

`state_subject`, `build_state_event`, `build_state_tombstone` y `to_state_dlq_event` construyen los
**bytes** exactos de `10-state.md` §2.6 **sin reloj ni UUID propios** (`id`, `time` y `dlqtime`
vienen dados): los tests las comparan con el texto de la spec, con el fixture
`cross-sdk-state-envelope.json` y con sus SHA-256, y comprueban que cambiar el `tenantid` cambia el
hash. `state_dataschema(base, contrato)` deriva el `dataschema` de la URL base de esquemas.

### Diferencias con Node

- **`StateWrite` lleva dos campos más**, `attempts` y `own_write`: diagnóstico, no están en la spec.
- **`StateEntry::data` es `Option<Box<RawValue>>`**, no un valor ya interpretado: conserva el orden
  de claves y la fidelidad numérica, y se tipa con `StateEntry::data_as::<T>()`.
- **El handler recibe `(StateEntry, Delivery)`**, no un `ctx` con control de ack: devolver `Ok(())`
  es el ack explícito, como en los eventos.
- **`delete` toma la versión como `u64`**: `-1` o `7.5` no se pueden expresar. `0` y `> 2^53 − 1`
  siguen siendo `MISSING_AGGREGATE_VERSION`. En `put`, que recibe `data` serializable, se comprueban
  todos los casos de la spec.
- **`ConnectOptions::servers` admite varias direcciones separadas por coma** (o `with_servers([…])`, el
  `string[]` de Node). Con `async-nats` 0.50 un `&str` es **una** dirección y una lista daba «la lista
  de servidores no se entiende» (medido, también con todas las direcciones válidas): `connect()` la
  separa antes de dárselo. Se prueba con un `nats-server` real: el primero caído conecta al siguiente,
  y al morir el servidor al que está conectado el cliente se reconecta al otro **por la lista**. Los
  tests de cluster ya se conectan a los tres nodos.

## Petición/respuesta

[11-request-reply.md](../specification/11-request-reply.md). Extensión **opcional** de v1.1 (capacidad `rpc`,
declarada en `protocol.json` → `capabilities` por Node y Rust: el arnés cruzado reproduce sus vectores byte a byte): una
**orden** o un **cálculo** con respuesta inmediata entre dos servicios, por **core NATS** —sin stream, sin DLQ,
sin persistir nada— y con el mismo sobre, tenant, clasificación de errores y permisos que el resto del protocolo.
Sustituye a un `POST /accion` entre servicios propios. **Si lo que pides es un dato que otro sistema guarda, es
[estado](#estado-replicado), no petición/respuesta.** No va detrás de una feature: no añade ninguna dependencia.

```rust
use serde_json::json;

// El dueño atiende la operación: una suscripción por operación, con el servicio como grupo de cola.
let responder = bus
    .respond("clientes.cliente.v1.calcular-descuento", |peticion: flux::RpcRequest, ctx: flux::RpcContext| async move {
        // OBLIGATORIO: deduplicar por `ctx.id`. Una orden puede llegar dos veces.
        let p: Pedido = peticion.data_as()?;
        Ok(json!({ "descuentoCents": 500, "moneda": p.moneda }))   // o `Err(FluxError::permanent(..).into())`
    })
    .await?;

// Quien llama recibe el sobre de la respuesta; `data_as` decodifica su `data`.
let respuesta = bus
    .request_with(
        "clientes.cliente.v1.calcular-descuento",
        &json!({ "clienteId": "cli-1", "totalCents": 9990, "moneda": "EUR" }),
        flux::RequestOptions::default().with_timeout_ms(2_000).with_aggregate_id("cli-1"),
    )
    .await?;
let descuento: Descuento = respuesta.data_as()?;

responder.stop().await;   // dejar de escuchar, esperar a lo que está en vuelo, y solo entonces cerrar
```

- **El nombre de la operación son cuatro tokens, sin `rpc.`**: `clientes.cliente.v1.calcular-descuento`. El prefijo lo
  pone el SDK y pasarlo es `RESERVED_DOMAIN`; la operación va en **infinitivo**, no en pasado (`creado` es un evento).
- **Solo escribes la operación, `data` y, opcionalmente, el `aggregate_id`.** `id`, `time`, `type`, `source`,
  `correlationid`, `tenantid`, `traceparent`… los rellena el SDK, y **una llamada hecha dentro de un handler continúa
  la cadena** (`correlationid` y `tenantid` heredados, `causationid` = el `id` de lo que está en curso).
- **El timeout** es de 5 s por defecto y de **1 ms a 25 s** (por debajo del `ack_wait`): fuera de rango, o un número no
  entero de milisegundos, es `INVALID_RPC_CALL` —no se recorta en silencio—.
- **`request` hace un solo intento.** `RequestOptions::with_retries(n)` reintenta solo ante `RPC_UNAVAILABLE` y
  `RPC_TIMEOUT`, con el **mismo `id` y los mismos bytes** (`time` incluido), y solo es seguro si quien responde
  deduplica por el `id`: **un `RPC_TIMEOUT` no dice que la operación no se ejecutó**.
- **`respond` falla al arrancar**, con `PERMISSION_DENIED` y el subject, si la ACL no concede la suscripción: un dueño
  sin permiso parecería, para quien llama, un servicio caído (`RPC_UNAVAILABLE`).

### Los seis códigos y lo que ve quien llama

| Situación | Código | Clase |
|---|---|---|
| Nadie escucha (el broker contesta `no responders` en ~1 ms) | `RPC_UNAVAILABLE` | RETRYABLE, inmediato |
| No llega respuesta a tiempo (la operación **puede** haberse ejecutado) | `RPC_TIMEOUT` | RETRYABLE |
| La ACL deniega la petición | `PERMISSION_DENIED` | PERMANENT |
| Lo que llega no es la respuesta a **esta** petición (cinco comprobaciones; también el acuse de un stream que captura `rpc.>`) | `RPC_INVALID_REPLY` | PERMANENT |
| El mensaje no cabe en `min(1 MiB, max_payload)` (la respuesta, la comprueba quien responde y contesta con un error) | `RPC_MESSAGE_TOO_LARGE` | PERMANENT |
| Operación mal formada, `timeout` fuera de rango, `data` que no es un objeto | `INVALID_RPC_CALL` | PERMANENT |
| Con la firma en `require`, `time` a más de 300 s del reloj de quien responde (lo emite **quien responde**, en un error) | `STALE_REQUEST` | PERMANENT |
| El que responde falló | `FluxError::Retryable` / `Permanent` con **su** `code` y `message` | su `class` |

Un handler de eventos que llama a una operación **hereda la clasificación sin hacer nada**: si el otro servicio dice
`retryable`, el evento se reentrega con su backoff; si dice `permanent`, va a la DLQ en la primera entrega. En quien
responde, un error **desconocido** es `permanent` con código `UNKNOWN` y mensaje genérico —**el texto de la excepción no
viaja**: va al `logger`, con el `id` de la petición—.

### Lo que este SDK hace por `async-nats` y no te dice

- **Una petición denegada no falla rápido con `async-nats`**: el servidor descarta el mensaje y el `-ERR` solo aparece en
  el evento de la conexión, mientras la petición espera su timeout (A-72). `connect()` escucha ese evento y `request` lo
  compite con la respuesta: `PERMISSION_DENIED` en ~0,3 ms, no `RPC_TIMEOUT` a los 5 s. Configura el `logger`: una
  respuesta denegada por falta de `allow_responses` no tiene otra salida (el log del dueño, con la pista).
- **`no responders` exige `headers` y `no_responders` en CONNECT**: `async-nats` 0.50 los pone siempre
  (`connector.rs`), y un test lo comprueba con un servidor de mentira que lee el CONNECT.
- **La suscripción es al subject exacto** y su grupo de cola es el nombre del servicio. Dos instancias se reparten las
  peticiones; **dos servicios** sobre la misma operación ejecutan los dos (por eso solo el dueño responde: lo hace
  cumplir la ACL). Una segunda `respond` sobre la misma operación en un mismo `Bus` es `INVALID_RPC_CALL`.
- **No hay una señal positiva de «el servidor aceptó mi suscripción»** (el `flush()` de `async-nats` solo vacía el
  búfer, y el dueño no puede publicar nada con lo que provocar un viaje de ida y vuelta): `respond` espera el aviso de
  denegación hasta 100 ms. Medido, llega en ~0,3 ms (p99 ~1 ms, A-90). Es el único temporizador fijo del módulo, y es
  de arranque.
- **Parar es `Responder::stop()` o `Bus::close()`** —que para los responders en orden antes de drenar—: cerrar la
  conexión de golpe pierde lo que se atiende (A-62). **Hay un límite que la librería no deja cerrar**: el `drain` de
  `async-nats` 0.50 retira la suscripción de su tabla sin esperar al `PONG`, así que, con latencia de red, **la
  petición que ya viajaba hacia la instancia que se va se pierde** (quien llama ve `RPC_TIMEOUT`): medido con 5 ms
  por sentido, ~10 peticiones por parada con carga continua de 16 llamantes (A-91). Los reintentos con el mismo `id`
  son la compensación, y una parada con la instancia ya fuera del balanceo la evita.
- **La cola de la suscripción es acotada** (65 536 mensajes en `async-nats`) y, llena, **descarta** (A-92): el SDK limita
  los handlers a 256 por operación (`RespondOptions::with_max_concurrent`), el exceso espera en esa cola, y el `logger`
  recibe un aviso (`DESCARTANDO mensajes`) si se llena —un responder desbordado no puede parecer sano—.

### Métricas

`flux_rpc_client_requests_total{operation,outcome}`, `flux_rpc_server_requests_total{operation,outcome}` y
`flux_rpc_duration_seconds{operation,role}` ([08-observability.md §2.5](../specification/08-observability.md)):
`operation` es el nombre de la operación (sin `rpc.`) y **nunca** el tenant, el `id` ni quién llama. Los errores de
programación (`INVALID_RPC_CALL`, `RESERVED_DOMAIN`) no se cuentan. `MetricsSink` tiene tres métodos nuevos con
implementación vacía por defecto: añadirlos no rompe a quien ya implementa el trait.

### Funciones puras, para el arnés cruzado

`rpc_subject`, `resolve_timeout_ms`, `build_rpc_request`, `build_rpc_reply` y `build_rpc_error` construyen los **bytes**
exactos de `11-request-reply.md` §3.5 **sin reloj ni UUID propios** (`id` y `time` vienen dados): los tests unitarios
los comparan con los cuatro ejemplos del fixture `cross-sdk-rpc-envelope.json`, con su longitud y su SHA-256, y el
arnés (`rpc-request`, `rpc-reply`, `rpc-error`, `rpc-operation`, `rpc-timeout`) los reproduce igual que el de Node.

### Permisos exactos

[`tests/rpc.rs`](tests/rpc.rs) carga como **datos** la ACL de `conformance/cases/rpc-semantics.json` → `acls.rpc` en un
`nats-server` real y ejecuta con ella el ciclo de aceptación de la fase: **dos instancias del dueño reparten las
peticiones, al parar ambas quien llama recibe `RPC_UNAVAILABLE` en menos de 100 ms, sin una sola violación**, y quitar
cada permiso se nota (`publish` y `subscribe` de quien llama, `subscribe` y `allow_responses` del dueño). El dueño
necesita `rpc.<dominio>.>` y `allow_responses` —mejor `{ max: 1, expires: 30s }`: el SDK contesta una vez—; quien llama,
el subject **exacto** de cada operación y `_INBOX.<servicio>.>`.

### Diferencias con Node

- **El handler recibe `(RpcRequest, RpcContext)`** y devuelve `Result<R: Serialize, HandlerError>`; el sobre de la
  petición está en `ctx.event`. `request` devuelve el **sobre** de la respuesta (`Event`) y `data_as::<T>()` lo tipa.
- **La versión mayor de la operación no tiene tope** (`v99999999999999999999`): el patrón de `protocol.json` no lo tiene y
  aquí no pasa por un `u32` ni por un número de coma flotante.
- **`time` se normaliza** en el arnés (recibe un instante, no una cadena), y `data` viaja **sin reordenar ni
  renormalizar**: `4995.00`, `1E+2` o un entero mayor que 2^53 salen tal cual. Con un valor `Serialize` no se nota.
- **El mensaje de un error se mide en caracteres**, como el `maxLength` de JSON Schema (mil emojis son 1000), no en
  unidades UTF-16.

## Seguridad: permisos, inbox, TLS y credenciales

[06-security.md §2 y §3](../specification/06-security.md). Lo que sigue **está ejecutado
contra un `nats-server` real** en [`tests/security.rs`](tests/security.rs), no solo escrito:
cada afirmación tiene un test que pasa con lo correcto y otro que falla con lo incorrecto.

> **Mientras el generador de ACL v2 (`scripts/gen-acl.mjs`) no esté en `main`, la lista de
> permisos requeridos es la de esta sección, que es la del informe del PR.** La ACL que
> genera hoy el v1 **no sirve** para este SDK: no concede nada de `$JS.API.*` y JetStream se
> consume por ahí. Con ella `publish()` y `subscribe()` fallan con `PERMISSION_DENIED` —al
> instante y nombrando el subject denegado— en vez de colgarse.

### El inbox es privado y no es una opción

El SDK conecta **siempre** con `_INBOX.<servicio>` como prefijo de inbox
(`flux::inbox_prefix`). `async-nats` lo aplica a todo lo que viaja por un inbox: las
peticiones a la API de JetStream, las entregas de los consumidores pull y el acuse de cada
publicación —comprobado sniffeando un flujo completo—; los acks, en cambio, son un `publish` a
`$JS.ACK.…` y no pasan por él. Con el inbox común `_INBOX.>` cualquier servicio con permiso de
suscripción sobre él **lee las entregas de los demás**: `facturacion-api` leyó un evento de
`inventario` sin tener concedido ese dominio (el test
`d_con_el_inbox_comun_antiguo_el_espia_lee_el_evento` lo reproduce, y su contrario,
`d_el_espia_confinado_no_lee_nada`, lo confina). No es una opción porque un servicio que
eligiera otro prefijo se quedaría sin permiso de suscripción y sin una pista de por qué.

### Permisos exactos por rol

Sin **ningún** permiso de suscripción sobre subjects de dominio: se consume por pull y lo que
confina es `$JS.API`. Nunca a un servicio: `$JS.API.CONSUMER.DURABLE.CREATE.*`,
`$JS.API.STREAM.MSG.GET.*` ni crear, modificar, borrar o purgar streams en producción.

| Rol | `publish` | `subscribe` |
|---|---|---|
| **Dueño de `<dom>`** | `<dom>.>` · `$JS.API.STREAM.INFO.EVT_<DOM>` | `_INBOX.<servicio>.>` |
| **Consumidor** de `<subject>` (dominio `<dom>`, durable `<d>`) | `$JS.API.STREAM.INFO.EVT_<DOM>` · `$JS.API.STREAM.INFO.DLQ_<DOM>` · `$JS.API.CONSUMER.CREATE.EVT_<DOM>.<d>.<subject>` · `$JS.API.CONSUMER.INFO.EVT_<DOM>.<d>` · `$JS.API.CONSUMER.MSG.NEXT.EVT_<DOM>.<d>` · `$JS.ACK.EVT_<DOM>.<d>.>` · `dlq.<subject>` | `_INBOX.<servicio>.>` |

`<d>` es `flux::durable_name(servicio, subject)`, por ejemplo
`facturacion-api__pedidos_pedido_v1_creado`, y **con filtro de tenant lleva además `__<tenant>`**
(`…_creado__acme`): un durable compartido entre tenants reparte y descarta lo ajeno. Un servicio suele ser las dos cosas: la unión de
sus filas. El test `a_extremo_a_extremo_con_inbox_privado_y_permisos_exactos` comprueba la
lista **en los dos sentidos** sobre el tráfico real del SDK: todo subject al que publica está
concedido, **y cada permiso concedido se usa** —ni falta ni sobra—.

Matices que la tabla no dice:

- **`$JS.API.STREAM.INFO.DLQ_<DOM>`** lo exige `subscribe()`: comprueba que la DLQ existe
  antes de empezar, para no descubrir en el primer fallo que no hay dónde enrutarlo.
- **`$JS.API.CONSUMER.INFO…` es imprescindible**: `subscribe()` **pregunta primero** si el
  consumidor existe y solo lo crea si no. Sin el permiso, `subscribe()` falla con
  `PERMISSION_DENIED` nombrando ese subject (no se sabe si falta, así que tampoco es
  `NOT_PROVISIONED`). Lo usa además el sondeo de `flux_consumer_pending` (solo si hay `metrics`).
- **`$JS.API.CONSUMER.CREATE…` es prescindible en producción.** Si el consumidor lo crea
  `flux provision`, el SDK lo encuentra con `INFO` y lo usa sin intentar crear nada
  (`assert_config_honored` sigue comparando su config con la canónica). **Antes** intentaba
  crear primero y absorbía la denegación: funcionaba, pero cada arranque dejaba en el log del
  servidor un `Publish Violation - Subject "$JS.API.CONSUMER.CREATE…"`. Ahora un servicio
  aprovisionado, sin `CREATE`, arranca con **cero** violaciones
  (`c_info_antes_de_crear_en_los_dos_sentidos`). Con el permiso y sin consumidor, lo crea.
- **`$JS.API.CONSUMER.MSG.NEXT…` (el pull) también hace fallar `subscribe()` si falta**, con
  `PERMISSION_DENIED`. El broker no contesta a un pull denegado, así que sin esto el
  consumidor se quedaría inerte y parecería sano: el peor modo de fallo. Se comprueba
  **antes** de arrancar el bucle de consumo, con una petición propia —un JSON truncado, `{`,
  que el servidor contesta `400` sin entregar ni apuntar nada—, porque el `flush()` de
  `async-nats` no hace ida y vuelta y su primer pull sale de una tarea de fondo sin orden
  respecto a quien llama (medido: sin la comprobación, `subscribe()` devolvía `Ok` a los
  ~4 ms y la denegación se registraba ~2 ms después). Un permiso que se pierda *después*
  de suscribirse ya no puede devolverse como `Result`: solo lo registra el `logger`.
- **`$JS.API.INFO`, `STREAM.CREATE` y `STREAM.MSG.GET` no los usa el SDK.** Un `$JS.API.INFO`
  en una ACL candidata sobra.
- **El ack va por `$JS.ACK.<stream>.<d>.>`**, y el mismo permiso cubre `+ACK`, `+WPI`
  (work-in-progress), `-NAK` y `+TERM`. Formato observado en nats-server 2.14.5:
  `$JS.ACK.EVT_PEDIDOS.<d>.<entrega>.<sec. stream>.<sec. consumidor>.<ts>.<pendientes>`. Si
  una versión futura lo cambiara (dominios de JetStream), la ACL fallaría en alto, no en
  silencio: el test de extremo a extremo lo detecta.

### Cuando falta un permiso: un error, no un timeout

Un `publish` denegado **no devuelve un error**: el servidor descarta el mensaje y manda un
`-ERR 'Permissions Violation for Publish to "…"'` aparte. La petición no recibe respuesta, y
`async-nats` lo cuenta como *timed out* a los 5–30 s sin una palabra sobre permisos. El SDK
escucha esas denegaciones y las compite con la respuesta: gana la que llega antes, y la
denegación llega en milisegundos.

| Situación | Error | Código | Clase |
|---|---|---|---|
| El stream o el consumidor **no existe** y la ACL no concede crearlo | `FluxError::NotProvisioned` | `NOT_PROVISIONED` | PERMANENT |
| Ni siquiera hay permiso para **consultar** el recurso, o para publicar en un subject | `FluxError::PermissionDenied` | `PERMISSION_DENIED` | PERMANENT |
| **No se puede pedir mensajes** del consumidor (`CONSUMER.MSG.NEXT`): `subscribe()` falla en vez de dejar un consumidor inerte | `FluxError::PermissionDenied` | `PERMISSION_DENIED` | PERMANENT |

`NOT_PROVISIONED` nombra el recurso y dice que en producción se aprovisiona con
`flux provision`; no es un timeout. Las dos son PERMANENT por la misma razón que un 403:
esperar no crea el recurso ni concede el permiso. `PERMISSION_DENIED` es la que verás con una
ACL de la v1, y al publicar en un dominio ajeno (`solo el servicio dueño del dominio publica
en él`). Ninguna expone un tipo de NATS: el texto de la denegación es el del servidor, para
poder buscarlo tal cual en su log.

⚠️ **Lo que no se puede convertir en `Result`:** el `ack` (y `nak`, `term` y WIP, que publican
en el mismo `$JS.ACK.…`) es un `publish` sin respuesta, y un `subscribe()` que ya devolvió
`Ok` y después pierde el permiso de `MSG.NEXT` tampoco tiene a quién devolver el error. Esas
denegaciones llegan por el `logger` (`[flux] el broker denegó Publish to "$JS.ACK.…"`), y el
síntoma en el broker es un mensaje que sigue pendiente y se reentrega. Configura siempre
`with_logger`.

### Los errores de `connect()`

[04-errors.md §5.3](../specification/04-errors.md). Tres códigos estables, **todos PERMANENT**
(`FluxError::class()` es `Permanent` y `code()` devuelve el literal):

| Variante | `code()` | Cuándo |
|---|---|---|
| `FluxError::ConnectionRejected { reason, .. }` | `CONNECTION_REJECTED` | El broker **contestó** y rechazó la primera conexión por algo que esperar no arregla. `reason` es `RejectionReason::Auth` (rechazó la credencial) o `RejectionReason::Tls` (el certificado no verifica, se exigió TLS y no lo ofrece, o exige certificado de cliente) |
| `FluxError::InvalidCredentials(texto)` | `INVALID_CREDENTIALS` | Una credencial mal formada, detectada **antes de abrir ningún socket**: vacía, un `.creds` ilegible o sin JWT y semilla, una semilla que no es `SU…` |
| `FluxError::InvalidTlsOptions(texto)` | `INVALID_TLS_OPTIONS` | Una opción TLS mal formada, también **sin red**: un fichero ilegible o que no es PEM, o un certificado de cliente sin su clave (o al revés) |

Se distinguen porque lo que hay que revisar es distinto: las dos últimas son *lo que pasaste a
`connect()`*; la primera es *lo que hay en el broker* (o un certificado que no encaja), con la
opción bien formada. Una credencial bien formada pero equivocada es `CONNECTION_REJECTED`,
nunca `INVALID_CREDENTIALS`; y un broker que aún no ha arrancado **no es ninguno de los
tres**: `connect()` espera. `FluxError::Config` y `FluxError::Transport` siguen existiendo
para lo demás (un servicio sin nombre, una lista de servidores que no se entiende) y **no**
llevan código. `code()` es lo que se lee —`match err.code()`— y no hace falta ramificar por
variante; las constantes están exportadas: `flux::CONNECTION_REJECTED_CODE`,
`flux::INVALID_CREDENTIALS_CODE` y `flux::INVALID_TLS_OPTIONS_CODE`.

> **Cambio respecto a versiones anteriores.** Un `.creds` ilegible, una semilla mal formada o
> una CA que no es PEM eran `FluxError::Config`, y una credencial o un TLS rechazados eran
> `FluxError::Transport`. Ahora son las variantes de arriba. `FluxError` es `#[non_exhaustive]`
> (un `match` ya necesitaba un brazo `_`), pero quien comparara con `Config`/`Transport` para
> esos casos debe pasar a `code()`.

### TLS

```rust
let tls = flux::TlsOptions::new()
    .with_ca_file("/etc/flux/ca.pem")                              // CA propia
    .with_client_cert("/etc/flux/cert.pem", "/etc/flux/key.pem");  // mTLS, opcional
let opts = flux::ConnectOptions::new("tls://nats.interno:4222", "pedidos-api", "produccion", "1.0.0")
    .with_tls(tls);
```

- **`with_tls` exige TLS** (`required = true` por defecto): contra un broker que solo habla
  texto plano falla en `connect()`, no degrada en silencio —que enviaría la credencial en
  claro—. `with_required(false)` solo para el docker-compose de desarrollo.
- Una **CA propia sustituye** a las raíces del sistema, no las amplía: con una CA propia,
  solo esa CA es de fiar.
- Las opciones se comprueban **antes de tocar la red** (los ficheros existen y son PEM; un
  certificado de cliente va con su clave): una equivocación es `FluxError::InvalidTlsOptions`
  (`INVALID_TLS_OPTIONS`), no un handshake que falla con un error que no lo dice. Un
  certificado que el broker no acepta —CA ausente o equivocada, host fuera de los SAN,
  caducado— es otra cosa: `FluxError::ConnectionRejected` con `RejectionReason::Tls`, y el
  mensaje lleva la causa de `rustls` (`certificate not valid for name …`).
- Se traducen a `require_tls`, `add_root_certificates` y `add_client_certificate` de
  `async-nats`; ningún tipo de `rustls` ni de NATS aparece en la API.

### Credenciales

```rust
.with_credentials(flux::Credentials::CredsFile("/run/secrets/pedidos-api.creds".into()))
```

| Variante | Qué es |
|---|---|
| `CredsFile(ruta)` | `.creds` de `nsc`: JWT de usuario + semilla. La forma recomendada con un operador |
| `NkeySeed(semilla)` / `NkeyFile(ruta)` | Semilla nkey de usuario (`SU…`), con las cuentas en la config del broker |
| `Token(token)` | Token estático |
| `UserPassword { user, password }` | Usuario y contraseña |

- **Un valor mal formado falla en `connect()`, antes de tocar la red**, con
  `FluxError::InvalidCredentials` (`INVALID_CREDENTIALS`) y sin volcar el secreto en el
  mensaje: un token, usuario o contraseña vacíos (casi siempre una variable de entorno sin
  definir; si no quieres autenticarte, `Credentials::None`), un `.creds` ilegible o sin las
  dos secciones, una semilla que no es de usuario (`SA…`, `SO…`), un fichero que no existe.
  `Debug` de las credenciales nunca imprime secretos.
- **Una credencial bien formada pero rechazada también falla en `connect()`**, con
  `FluxError::ConnectionRejected` (`CONNECTION_REJECTED`, `RejectionReason::Auth`):
  `rechazó la credencial de este servicio`. Antes el SDK usaba `retry_on_initial_connect` de
  `async-nats`, que reintenta **para siempre y sin distinguir causas**: una contraseña
  equivocada o una CA que no encaja se volvían un servicio que arranca, pasa el healthcheck y
  se queda mudo hasta el primer timeout. Ahora `connect()` espera —con backoff y jitter— al
  broker que aún no ha arrancado (un servicio que arranca antes que el broker no debe morir),
  pero **no reintenta lo que reintentar no arregla**: credencial rechazada, TLS que no encaja.
  Los fallos de TLS llegan de `async-nats` como `ConnectErrorKind::Io` con un `io::Error
  InvalidData` dentro, no como `Tls`: por eso se mira la cadena de causas.

### Qué está verificado y cómo

```bash
NATS_SERVER=/ruta/a/nats-server cargo test --test security   # 30 tests, ~16 s
```

Cada test arranca su propio broker en un puerto libre (rango `FLUX_TEST_PORT_BASE`, por defecto
4450–4499) con una config escrita por el propio test. Sin `NATS_SERVER` (ni `nats-server` en el
`PATH`) se **saltan con un aviso**… salvo que `FLUX_REQUIRE_BROKER=1`, en cuyo caso fallan: es
lo que usa CI, para que un job verde no pueda significar «no se ejecutó nada».

| Se comprueba | Test |
|---|---|
| Publicar, suscribir, ack, WIP, DLQ por permanente y reintento, de extremo a extremo bajo permisos exactos, sin una denegación | `a_*` |
| Con los permisos de la ACL antigua falla **claro y rápido**, y con los exactos la misma operación funciona | `b_*` |
| `NOT_PROVISIONED` (stream, consumidor), consumidor aprovisionado sin permiso de crear **y sin una violación en el log del servidor**, creación con permiso (preguntando antes), y `PERMISSION_DENIED` sin permiso de consultar | `c_*` |
| Sin concesión sobre un dominio: ni lo recibe, ni espía el inbox ajeno; con el `_INBOX.>` antiguo **sí** lo lee | `d_*` |
| Aislamiento estricto de tenant bajo la ACL: los eventos ajenos se descartan **con ack** | `e_*` |
| Autenticación nkey, usuario/contraseña, token —correctas e incorrectas— y `.creds` | `f_*` |
| TLS con CA propia, mTLS, TLS exigido contra un broker sin TLS | `tls_*` |
| Sin permiso de pull, `subscribe()` falla con `PERMISSION_DENIED` y no deja bucle; con él funciona y la sonda no se lleva ningún mensaje; y la premisa del broker (`400` a un pull truncado, nada sacado; un pull válido sí saca) | `g_*` |
| Cada código de `connect()` en **todas** sus situaciones —22 filas, 10 de ellas contra brokers reales— y en ninguna otra, con su motivo y su causa | `h_*` |

⚠️ **`.creds`**: verificado contra un broker en **modo operador/JWT** real
(`f_creds_contra_un_broker_en_modo_operador_jwt`): operador, cuenta con JetStream y usuario con
sus permisos dentro del JWT, firmados por el propio test con `nkeys` —no hace falta `nsc`—.
Incluye los dos casos incorrectos (semilla que no es la del JWT; JWT de una cuenta que el
operador no conoce).

---

## Diferencias con los SDKs de referencia

El envelope, el naming, la taxonomía de errores y la config de consumidor son **idénticos
byte a byte**. Estas divergencias son de lenguaje, no de contrato.

### 1. Contexto por task-local — como Node, no como Go

Ésta es la única decisión donde Rust se separa de Go y se acerca a Node, y es porque
**Rust tiene el mecanismo que a Go le falta**. Go propaga el contexto de forma explícita
por `context.Context` porque no hay almacenamiento ligado al goroutine y emularlo por
goroutine ID es un antipatrón. Rust tiene [`tokio::task_local!`], que es de primera clase.

```rust
bus.subscribe("pedidos.pedido.v1.creado", move |ev: flux::Event, _d| {
    let bus = publicador.clone();
    async move {
        // correlationid, causationid, tenantid y traceparent se propagan solos
        bus.publish("facturacion.factura.v1.emitida", &payload).await?;
        Ok(())
    }
})
```

**El límite, dicho en voz alta:** un task-local **no cruza `tokio::spawn`**. Si el handler
lanza un task hijo y publica desde ahí, la cadena de correlación se rompe. La reparación es
una línea, y el camino explícito existe siempre:

```rust
let ctx = flux::context::current();               // capturado ANTES del spawn
tokio::spawn(flux::context::scope(ctx, async move { /* … */ }));

// o, explícito de principio a fin:
bus.publish_with(subject, &data, flux::PublishOptions::default().with_context(ctx)).await?;
```

El contexto explícito **gana** sobre el task-local, para que un job diferido pueda reanudar
una cadena de correlación leída de una tabla.

### 2. Status HTTP por tipo concreto, no por interfaz

Node hurga en `err.status`, `err.statusCode` y `err.response.status`. Go declara una
interfaz `HTTPStatusError` y la localiza con `errors.As`. **Rust no puede hacer ninguna de
las dos**: `dyn Error` solo permite `downcast_ref` a un tipo **concreto**, no a otro trait,
así que un trait `HttpStatusError` sería indetectable desde el clasificador.

El contrato es por tanto el tipo concreto `flux::HttpError`, localizado recorriendo la
cadena de `source()` — lo que sí funciona a través de errores envueltos, igual que en Go y
mejor que el `instanceof` de Node. Para un cliente HTTP de terceros que no quieras
envolver, el punto de extensión es `ClassifierOptions::rules`.

### 3. Log y `traceparent` inyectados

Node toma `pino` y Go `log/slog`, que son la elección obvia de cada ecosistema. **En Rust no
la hay** —`tracing` y `log` conviven— y una dependencia dura obligaría a todo servicio a
arrastrar la que no usa. Se invierte: la aplicación pasa un closure
(`ConnectOptions::with_logger`). Lo mismo con `traceparent`, por la misma razón que en Go:
Node hace un `import()` dinámico de `@opentelemetry/api` y Rust no tiene imports dinámicos.

### 4. Un solo enum de error en vez de tres clases

Node y Go definen `RetryableError`, `PermanentError` y `PoisonError` como tipos separados.
Aquí son tres variantes de `FluxError`, porque en Rust un enum permite `match` exhaustivo
sobre la taxonomía —el compilador avisa si añades una clase y olvidas tratarla— y hace
**imposible por construcción** un "retryable con clase permanent". El detalle común
(`message`, `code`, `retry_after`, `source`) vive en un único struct `Failure`.

El handler devuelve `Box<dyn Error + Send + Sync>` y no `FluxError`: así puede devolver el
error de *su* dominio (`sqlx::Error`, `reqwest::Error`) sin envolverlo, y el clasificador lo
recorre con `source()`.

### 5. `Classification::max_attempts` es `Option<u32>`, no un entero con cero mágico

En Go es un `int` donde `0` significa "sin tope propio", porque un `*int` añadiría una
asignación y un alias mutable a un struct que se copia en cada despacho. `Option<u32>` no
tiene ese coste y expresa exactamente lo que dice el protocolo: **ausente ≠ cero**
([§3.3](../specification/01-envelope.md)).

### 6. El backoff canónico es una constante, no una función

Go devuelve una copia nueva en cada llamada porque un slice a nivel de paquete sería mutable
desde fuera. En Rust `CANONICAL_BACKOFF` es un `[Duration; 5]` `const`: inmutable por
construcción, sin copia defensiva y comprobable en tiempo de compilación.

### 7. `#![deny(warnings)]` **no** se usa

El crate declara `#![forbid(unsafe_code)]` y `#![deny(missing_docs)]`, pero **no**
`deny(warnings)`: eso convierte cualquier lint nuevo del compilador en un build roto para
quien compile con un toolchain más moderno, y este SDK lo consumen servicios que no
controlan su versión de Rust. Los warnings se deniegan donde el toolchain sí está fijado:

```bash
cargo clippy --all-targets -- -D warnings
```

---

## Fricciones: dónde el protocolo no encaja limpio en Rust

Esta sección es el valor real del port. Lo que sigue son señales **sobre la spec**, no sobre
Rust.

### A. Rust es el primer SDK donde "ausente ≠ vacío" es expresable

La fricción **A** del SDK de Go decía que `omitempty` colapsa cero y ausente, y que
`dlqattempts` solo se salva porque su mínimo legal resulta ser `1` — "el envelope depende de
una coincidencia en vez de una regla". En Rust eso **no pasa**: `Option<u32>` +
`skip_serializing_if = "Option::is_none"` distinguen `dlqattempts: 0` de `dlqattempts`
ausente, y ambos se serializan distinto.

Es una confirmación, no una queja: la sugerencia de Go a la spec —declarar explícitamente
que ningún opcional admite el valor vacío como significativo— sigue siendo la correcta, pero
un lenguaje con `Option` de verdad hace que el SDK sea correcto **por tipo** en vez de por
suerte. Los seis SDKs coinciden hoy; solo dos de ellos lo garantizan.

### B. `Event` no deriva `PartialEq`, por la misma razón que en Go

`data` es JSON arbitrario, así que se guarda como `Box<RawValue>` —el equivalente exacto de
`json.RawMessage`— para preservar orden de claves y fidelidad numérica. `RawValue` no
implementa `PartialEq`, así que `Event` implementa la comparación a mano, campo por campo.
Es deliberado además por otro motivo: añadir un atributo al envelope sin tocar esa función
es un fallo visible en revisión, no una comparación que empieza a mentir en silencio.

**Efecto secundario bueno:** `Box<RawValue>` resuelve gratis §2.5 (fidelidad numérica).
`4995.00` vuelve a salir como `4995.00` y un entero de 21 dígitos no se convierte en
`f64`. Java necesita `USE_BIG_DECIMAL_FOR_FLOATS` para lo mismo, y aun así recorta ceros.

### C. `time` es `String`, igual que en Go y por lo mismo

El tipo natural sería `DateTime<Utc>`, pero cualquier round-trip por un tipo temporal
reformatea, y el replay verbatim exige preservar el evento tal cual llegó. Se guarda como
`String` y se ofrece `Event::event_time()`.

Chrono **sí** permite cumplir §2.2 sin trucos: `to_rfc3339_opts(SecondsFormat::Millis, true)`
da exactamente 3 decimales y sufijo `Z`. Es de los pocos sitios donde el formateador de la
librería estándar del ecosistema hace lo correcto sin pelearse.

### D. `subject` sigue significando dos cosas

El campo se llama `aggregate_id` y lleva `#[serde(rename = "subject")]`, así que el nombre
del struct y el del JSON **no coinciden** justo en el atributo más confundible del
protocolo. Es la mejor solución disponible —igual que en Go— y merece el test de conformidad
dedicado que Go ya pedía.

### E. La coerción de tipos: aquí serde ayuda, pero no basta

`serde` no coacciona (`{"tenantid": 42}` falla) y distingue mayúsculas (`{"ID": …}` no
puebla `id`), así que Rust está en el lado bueno de §2.3 y §2.4 por defecto — a diferencia
de `encoding/json` de Go, que empareja campos **sin** distinguir mayúsculas, y de Jackson,
que coacciona.

Pero **no basta**: si se dejase a serde, `{"tenantid": 42}` daría el código genérico de
desajuste de tipo, el mismo que `{"dlqattempts": "seis"}`, y el operador perdería la
distinción. Los atributos de texto se comprueban explícitamente **antes** de deserializar,
para emitir `WRONG_ATTRIBUTE_TYPE` igual que los otros cinco SDKs. La lección para la spec:
**el código de error es parte del contrato, no un detalle de implementación**, y ningún
lenguaje lo produce correcto por accidente.

### F. `AckWait == BackOff[0]` sigue sin poder expresarse en el sistema de tipos

Sexto lenguaje, misma conclusión. Aquí se defiende con tres cosas: un test unitario
(`ack_wait_es_backoff_cero`), una comprobación en `assert_config_honored` sobre la config
**efectiva del servidor**, y el hecho de que `CANONICAL_BACKOFF` sea `const` (nadie puede
mutarlo en caliente). Sigue siendo una invariante mantenida por convención entre dos
constantes.

### G. ✅ El `retry_after` solo se cumple en el primer reintento — hallazgo **ya en la spec**

**Hallazgo de este port, medido contra nats-server 2.14.5.** Se propuso a la spec y se
incorporó: hoy es [03-delivery.md §2.2](../specification/03-delivery.md), con el
experimento reproducible en
[`conformance/cases/nak-delay-ignored-with-backoff.json`](../conformance/cases/nak-delay-ignored-with-backoff.json).
Se deja documentado aquí porque el ciclo —lo encontró midiendo un port, no leyendo— es lo
que esta sección existe para registrar.

Cuando el consumidor tiene `backoff` configurado —y en flux lo tiene **siempre**—, el
servidor honra el delay de un `-NAK {"delay":…}` **solo en la primera reentrega**. A partir
de la segunda manda el array `backoff` y el delay pedido se ignora, sin error:

```
consumidor SIN backoff, nak(300 ms):  entregas a 0, 300 ms, 600 ms, 900 ms      ← honrado siempre
consumidor CON backoff, nak(300 ms):  entregas a 0, 300 ms, 5300 ms, 15300 ms   ← solo la primera
                                      (backoff configurado: 300 ms, 5 s, 10 s)
```

Consecuencia: un `Retry-After: 5` de un proveedor acorta el primer reintento y **nada más**;
del segundo en adelante manda el backoff canónico (1 m, 5 m, 15 m, 30 m). Es exactamente la
misma trampa familiar que `ack_wait ← backoff[0]` de §2.1 y que el publish de core NATS a un
subject sin stream de 02-naming.md §1.1: **el servidor acepta lo que le pides, no devuelve
error, y aplica otra cosa.** Ninguna de las tres se detecta leyendo código; solo midiendo.

**No hubo divergencia entre SDKs que arreglar** —los seis emiten el mismo `nak(delay)` y
obtienen el mismo comportamiento—; lo que había que arreglar era la documentación, que
afirmaba más de lo que el servidor cumple. La regla quedó así, y este SDK la refleja en el
doc comment de `Classification::retry_after` y en `retry_delay`:

> `Classification::retry_after` es una **sugerencia para el primer reintento**, no un
> control del calendario. Un SDK **NO DEBE** documentarla como si sobrescribiera el backoff
> ni construir lógica que dependa de que se respete más allá de la primera vez.

### H. La inferencia de tipos obliga a anotar el handler

`Handler` está implementado en blanco para todo `Fn(Event, Delivery) -> Future`, y Rust no
infiere los tipos de los parámetros de un closure que se pasa a un genérico con `impl Trait`
de por medio: hay que escribir `|ev: flux::Event, _d| …`. Es ruido en la firma más visible
del SDK.

Las alternativas son peores: una macro esconde el tipo del error, y un trait a implementar a
mano convierte un handler de tres líneas en un `struct` con `impl`. Se documenta y ya.

### I. `Bus` se clona antes del closure, no dentro

```rust
let publicador = bus.clone();          // ← fuera
bus.subscribe(subject, move |ev, d| {
    let bus = publicador.clone();      // ← dentro, una por invocación
    async move { /* … */ }
})
```

`subscribe` toma `&self` y el closure necesita su propia copia, así que el clon tiene que
salir del closure. No es un problema de rendimiento (`Bus` es un `Arc`), pero es el primer
sitio donde tropieza quien viene del SDK de Node o del de Go, y por eso está en todos los
ejemplos.

### J. La firma va **antes** de las `dlq*`, y el orden no lo dice la spec

`07-signing.md` §4 dice que `signkeyid` y `signature` van "entre las extensiones, antes de
`data`". Eso deja sin resolver **dónde exactamente respecto a las `dlq*`**, y hay dos
respuestas defendibles: la lista de atributos permitidos del SDK de Node los declara detrás
de `dlqtime`, pero su `toDlqEvent` los emite delante, porque construye el evento de DLQ como
`{...evento_firmado, dlq*, data}`.

Elegir mal **no rompe la firma** —la verificación quita las `dlq*` en cualquier caso, así que
el payload firmado sale idéntico— pero sí rompe la igualdad byte a byte del mensaje que
acaba en la DLQ, y de esos bytes dependen el replay verbatim, la deduplicación por hash y
los fixtures compartidos. Es exactamente la misma clase de divergencia que el
`{...event, dlq*}` que dio origen a [01-envelope.md §6](../specification/01-envelope.md), y
con la misma forma: silenciosa, invisible para cualquier test que compare datos en vez de
bytes.

Este SDK las declara **antes** de las `dlq*`, que es lo que emiten Node, Python, Go, Java y
.NET. Está fijado con un vector literal (`el_evento_de_dlq_firmado_es_byte_a_byte_el_de_php_y_node`)
que el SDK de PHP lleva idéntico.

**Sugerencia para la spec:** §4 debería nombrar la posición completa —`… tracestate,
signkeyid, signature, dlqreason, …, dlqtime, data`— en vez de "antes de `data`". Un SDK
nuevo no puede deducirla, y el primero que la deduzca al revés no se enterará.

### K. Que la firma y la validación sean opcionales obliga a probar **dos** configuraciones

`signing` y `validation` son features, así que hay varios crates posibles y todos tienen que
compilar y pasar. Un `#[cfg(feature = "…")]` mal puesto no lo detecta
`cargo test --all-features` —que es lo que apetece ejecutar— sino `cargo test` a secas, y al
revés. Por eso la tabla de abajo tiene dos columnas y CI ejecuta las dos.

Es el coste real de que las extensiones sean opcionales, y aun así compensa: la alternativa
es que todo servicio del ecosistema arrastre `curve25519-dalek` y un validador de JSON
Schema para no usarlos.

La validación añade un matiz que la firma no tiene: **el nivel de conformidad declarado
depende de la compilación**. `CONFORMANCE_LEVEL` es `"L3"` con la feature y `"L2"` sin ella,
porque un binario que no valida no es L3 por mucho que el repositorio lo sea.

### L. Un permiso denegado no es un error: es un timeout

**Hallazgo de este port, medido contra nats-server 2.14.5**, y es la razón de ser de
`FluxError::PermissionDenied` y `NotProvisioned`. Cuando una ACL deniega una publicación el
servidor **no responde a la petición**: descarta el mensaje y manda un `-ERR` por la conexión.
En `async-nats` eso solo existe como `Event::ServerError(ServerError::Other(texto))` —el enum
solo distingue `AuthorizationViolation` y `SlowConsumer`, el resto es una cadena—, que nadie
escucha por defecto; quien hizo la petición ve *timed out* a los 5 s (API de JetStream) o 30 s
(acuse de publicación). Y el log del **servidor** dice otra cosa que el cliente
(`Publish Violation - Subject "…"` frente a `Permissions Violation for Publish to "…"`): un
test que busque en el log el texto del cliente pasa en vacío.

Sugerencia para la spec: `06-security.md` debería exigir que un SDK convierta una denegación
de permisos en un error propio y rápido, y reservar el código `NOT_PROVISIONED` para cuando el
recurso falta. Sin ello cada SDK reportará un timeout, y un timeout es RETRYABLE: el handler
reintentaría 51 minutos lo que nunca se va a arreglar.

---

## Ficheros

| Fichero | Contenido |
|---|---|
| `protocol.rs` | Constantes verificadas y naming (`parse_subject`, `subject_to_type`, `stream_name`, `durable_name`, `dlq_subject`, `source_uri`, `validate_service_name`, `inbox_prefix`) |
| `envelope.rs` | `Event`, `build_event`, `serialize`, `parse_event`, `Event::data_as`, `to_dlq_event`, `strip_dlq_extensions` |
| `errors.rs` | `ErrorClass`, `FluxError`, `Failure`, `Classification`, `as_classified`, `describe`, `SchemaValidationError`, `SchemaNotFoundError`, `ResourceKind` (y las variantes `NotProvisioned`, `PermissionDenied` y los siete códigos de estado) |
| `classify.rs` | `Classifier`, `ClassifierOptions`, `UnknownPolicy`, `HttpError` |
| `context.rs` | Propagación por task-local con override explícito |
| `metrics.rs` | `MetricsSink`, `NoMetrics`, `InMemoryMetrics`, `DURATION_BUCKETS` y los enums de etiqueta |
| `signing.rs` | `Signer`, `Verifier`, `SigningOptions`, `VerificationMode`, `generate_key_pair` — feature `signing` |
| `validation.rs` | `Validator`, `SchemaBundle`, `ValidationOptions`, `ValidationMode` — feature `validation` |
| `client.rs` | `connect`, `Bus::publish`, `Bus::subscribe`, `Bus::close`, `Bus::replay_from_dlq`, `TenantIsolation`, `Credentials` |
| `security.rs` | `TlsOptions`; el registro de denegaciones del broker y la validación de credenciales y de errores de conexión |
| `state.rs` | Estado replicado: `Bus::state()`, `State::{put, delete, get, watch}`, `StateEntry`, `StateWrite`, los constructores puros (`state_subject`, `build_state_event`, `build_state_tombstone`, `to_state_dlq_event`) y sus tests unitarios |
| `rpc.rs` | Petición/respuesta: `Bus::request`/`Bus::respond`, `Responder`, `RequestOptions`, los constructores puros (`rpc_subject`, `build_rpc_request`, `build_rpc_reply`, `build_rpc_error`) y sus tests unitarios (los bytes de la spec, el algoritmo de quien responde con un entorno de mentira y el de quien llama con un transporte en memoria) |
| `tests/cross_sdk.rs` | Los fixtures compartidos de `conformance/cases/`, sin broker |
| `tests/integration.rs` | Conformidad contra un NATS real |
| `tests/security.rs` | Seguridad contra un `nats-server` real con ACLs, TLS, nkey y modo operador/JWT |
| `tests/rpc.rs` | Petición/respuesta contra un `nats-server` real con la ACL de `acls.rpc`: el ciclo de §12.9, la petición denegada, el dueño sin permiso, el acuse de un stream, la respuesta que no cabe, la parada ordenada, la firma y la ventana de 300 s, L3, y las medidas A-90 a A-92 (`-- --ignored`) |
| `tests/state.rs` | Estado replicado contra un `nats-server` real: los escenarios de `state-semantics.json` como datos (un nodo y un cluster de tres), permisos exactos por rol, DLQ de estado, validación L3 y firma |

## Desarrollo

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features        # todo; lo que necesita broker se salta sin él
```

| Suite | Qué cubre | Requiere broker |
|---|---|---|
| Unitarios (en cada módulo) | Nombres, sobre, clasificación, métricas, firma | no |
| `tests/cross_sdk.rs` | Los vectores compartidos con los demás SDKs | no |
| `tests/integration.rs` | Publicar, consumir, DLQ, validación | **sí** (NATS en `FLUX_NATS_URL`) |
| `tests/correcciones.rs` | Entrega sin pérdidas: tenants, WIP, caducidad, caídas, parada | **sí** (binario `nats-server`, `NATS_SERVER`) |
| `tests/security.rs` | Credenciales, TLS, permisos | **sí** (ídem) |
| `tests/state.rs` | Estado replicado | **sí** (ídem) |
| `tests/rpc.rs` | Petición/respuesta | **sí** (ídem) |
| Doctests | Los ejemplos de la documentación | no |

Los tests de `signing` y `validation` solo existen con su feature activa. **Conviene ejecutar las dos formas en CI**: sin ellas se
comprueba que el crate compila y pasa cuando nadie usa la firma ni la validación —que es el
caso por defecto y el único que le cuesta algo a quien no las usa—, y con ellas que las dos
funcionan. CI ejecuta las dos —`clippy` y `cargo test`, con y sin `--all-features`—.

Los unitarios cubren naming, envelope, clasificación, métricas y firma, que es donde vive la
semántica del protocolo. `cross_sdk.rs` ejecuta **los fixtures compartidos de
[`conformance/cases/`](../conformance/cases/)** —los mismos ficheros que verifican los otros
cinco SDKs— e incluye la comprobación del `expectedKeyOrder` exacto del evento de DLQ.

Los de integración y los de seguridad requieren un broker y **se saltan solos, con un
aviso**, si no lo encuentran, para que `cargo test` siga siendo verde en una máquina sin Docker.
Con `FLUX_REQUIRE_BROKER=1` **fallan** en vez de saltarse: es lo que usa CI, porque un fixture
que nadie ejecuta aparenta cobertura.

```bash
docker compose up -d                             # en la raíz del repo
cargo test --all-features --test integration     # 17 tests contra NATS real
```

Los de seguridad y los de estado no necesitan Docker: arrancan su propio `nats-server` (ver
[Seguridad](#seguridad-permisos-inbox-tls-y-credenciales) y
[Estado replicado](#estado-replicado)). Los de estado usan los puertos de `FLUX_TEST_PORT_BASE`
(por defecto 4500) más 50, hasta 6 a la vez —el cluster de tres nodos—; los de petición/respuesta, los de
`FLUX_TEST_PORTS=desde-hasta` o, si no está, `FLUX_TEST_PORT_BASE` (por defecto 4750) más 50. `tests/state.rs` ejecuta,
además de sus propios casos, **`conformance/cases/state-semantics.json` como datos** con la API del SDK.

```bash
GOBIN=$PWD/bin go install github.com/nats-io/nats-server/v2@v2.14.5      # Go 1.25
NATS_SERVER=$PWD/bin/nats-server FLUX_REQUIRE_BROKER=1 cargo test --all-features
```

Los de integración cubren lo que los unitarios no pueden: que la config canónica de consumidor sobreviva al
servidor (`ack_wait = 30 s`, `max_deliver = 6`, `backoff = [30s, 1m, 5m, 15m, 30m]`
verificados en la respuesta), que el ack explícito funcione, que un PERMANENT no gaste
reintentos, que el presupuesto acotado mande a la DLQ en la 2ª entrega, que un mensaje
ilegible **nunca** llegue al handler, que las extensiones `dlq*` queden **antes** de `data`
en los bytes que acaban en la DLQ, que un evento firmado viaje y verifique de punta a punta,
que en modo `require` uno sin firma acabe en la DLQ con `MISSING_SIGNATURE`, que en modo
`warn` ese mismo evento llegue al handler **y aun así se cuente** como
`invalid_signature` (§7.1), que el modo estricto de tenant falle al suscribirse y que el
evento de otro tenant se ACKee sin llegar al handler.

Y los tres que cierran L3 y §2.3: que un payload inválido **no llegue al bus** —con los dos
errores en el mismo `SchemaValidationError` y `outcome = invalid_schema`, mientras el válido
publicado justo después sí llega al consumidor—, y que `flux_consumer_pending` se emita
**sin que llegue ni un mensaje** gracias al sondeo, cosa que los metadatos por sí solos no
pueden hacer. Ese último es el test que distingue "consumidor sano" de "panel sin datos".
