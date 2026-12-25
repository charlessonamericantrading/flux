# flux SDK — Python

Cliente de **flux Event Protocol v1** (CloudEvents 1.0 sobre NATS JetStream).
Nivel de conformidad: **L3** ([00-protocol.md §5](../specification/00-protocol.md)) — la
validación de esquema es **opt-in**; sin activarla el comportamiento es exactamente el de
L2 y no se importa ningún validador.

Es un port fiel del SDK de referencia de Node (`sdk-node/src/`): misma semántica, mismos
defaults, mismos mensajes de error. Lo único que cambia son los nombres (`snake_case`) y
las piezas de plataforma que no existen igual en Python — todas anotadas más abajo.

```bash
pip install -e sdk-python                # requiere Python >= 3.11
pip install -e "sdk-python[signing]"     # + firma Ed25519, y las nkeys y `.creds` de producción
pip install -e "sdk-python[validation]"  # + validación L3 de esquema (opt-in)
```

---

## Publicar

```python
import flux

bus = await flux.connect(
    servers="nats://localhost:4222",
    service="pedidos-api",
    environment="produccion",
    version="3.4.1",
    tenant_id="acme",
    schema_base_url="https://schemas.internal",
)

await bus.publish(
    "pedidos.pedido.v1.creado",
    {
        "pedidoId": "ped-123",
        "clienteId": "cli-987",
        "aggregateVersion": 1,
        "totalCents": 9990,          # entero en la unidad mínima, nunca float
        "moneda": "EUR",
    },
    aggregate_id="ped-123",
)
```

Tú escribes **subject, `data` y opcionalmente `aggregate_id`**. El SDK rellena `id`
(UUIDv7), `source`, `time`, `specversion`, `type`, `dataschema`, `correlationid`,
`causationid`, `producerversion` y `traceparent`. Si tu código asigna alguno de esos a
mano, está mal ([01-envelope.md §5](../specification/01-envelope.md)).

> ⚠️ `aggregate_id` es el atributo `subject` de CloudEvents (`"ped-123"`), **no** el
> subject de NATS. Son dos cosas distintas con el mismo nombre y confundirlas es el error
> más frecuente al adoptar CloudEvents sobre NATS.

## Seguridad: conectarse en producción

```python
bus = await flux.connect(
    servers="tls://nats.interno:4222",
    service="pedidos-api",                      # fija el inbox privado `_INBOX.pedidos-api`
    environment="produccion",
    version="3.4.1",
    schema_base_url="https://schemas.internal",
    credentials=flux.Credentials(creds="/run/secrets/pedidos-api.creds"),
    tls=flux.TlsOptions(ca_file="/etc/flux/ca.pem"),
    logger=logging.getLogger("flux"),           # sin él, un `ack` denegado no deja rastro
)
```

Las nkeys y los `.creds` necesitan `cryptography`: instala el extra `signing`. No hace falta el paquete `nkeys`.

- **Credenciales**, un solo método: `creds` (ruta; se relee en cada reconexión, así que rotar no exige
  reiniciar), `creds_content`, `nkey_seed`, `token`, o `user` y `password`. Un campo en `None` es «no dado»:
  `Credentials(creds=os.environ.get("NATS_CREDS"))` sin la variable conecta sin credenciales, y un broker
  seguro lo rechaza.
- **TLS**: `TlsOptions()` lo exige con las CA del sistema; `ca_file` fija la propia y `cert_file` + `key_file`
  son mTLS. Se verifican certificado y host, y nunca se baja a texto plano.
- **Primera conexión**: un broker que aún no está se espera sin límite. Lo que no cambia por esperar falla en
  el acto: `CONNECTION_REJECTED` (`reason` `"auth"` o `"tls"`), `INVALID_CREDENTIALS` o `INVALID_TLS_OPTIONS`.
- **Permisos**: los streams y los durables los crea `flux provision`, con credenciales de operación; la ACL,
  `node scripts/gen-acl.mjs`. Falta un recurso y no se puede crear: `NOT_PROVISIONED`. El broker deniega una
  operación: `PERMISSION_DENIED`, también `subscribe()` sin permiso de pull. Un `ack` denegado solo sale en el
  `logger`.

## Consumir

```python
async def handler(evento, ctx):
    if await ya_procesado(evento.id):    # OBLIGATORIO: la garantía es at-least-once
        return ctx.ack()
    await hacer_el_trabajo(evento.data)
    await marcar_procesado(evento.id)
    return ctx.ack()

await bus.subscribe("pedidos.pedido.v1.creado", handler)
```

- El handler puede ser `async` o síncrono. ⚠️ El síncrono corre **en el bucle de asyncio**: ver abajo.
- Devolver normalmente = `ack`. Lanzar = clasificar y decidir (ver abajo).
- **Todo consumidor DEBE ser idempotente.** Los duplicados llegan; no son un fallo.
  Elige una de las tres estrategias de [03-delivery.md §4](../specification/03-delivery.md).
- Mientras el handler **ceda el control** (`await`), el SDK envía work-in-progress cada 15 s por todo
  lo que tiene en la mano. Uno que no lo cede bloquea los `WIP`, los PING y la publicación: medido con
  `ack_wait` de 4 s y 10 s de `time.sleep`, **otra copia recibió el mismo evento mientras seguía en
  marcha**. Con trabajo bloqueante, `await asyncio.to_thread(...)` dentro de un handler `async` (mismo
  caso: una sola entrega). El SDK no lo manda solo a un hilo: rompería lo que está atado al hilo
  (una conexión de `sqlite3`, por ejemplo).

## Estado replicado

El valor **actual** de un agregado, que su dueño publica y los demás observan
([10-state.md](../specification/10-state.md)).

```python
# El dueño (crm-api). `aggregateVersion` es obligatorio y lo pone el dueño.
await bus.state.put(
    "clientes.cliente.v1", "cli-1",
    {"clienteId": "cli-1", "nombre": nombre, "email": email, "aggregateVersion": 7},
    tenant_id="acme",
)
await bus.state.delete("clientes.cliente.v1", "cli-1", aggregate_version=8, tenant_id="acme")

# El observador (tienda-web): foto completa y después cambios.
async def copiar(entrada, ctx):
    if entrada.deleted:
        await repo.borrar(entrada.tenant_id, entrada.key, entrada.aggregate_version)
    else:
        await repo.upsert(entrada.tenant_id, entrada.data)  # … WHERE aggregate_version < $n

await bus.state.watch("clientes.cliente.v1", copiar, on_synced=lambda: listo.set())
entrada = await bus.state.get("clientes.cliente.v1", "cli-1", tenant_id="acme")  # o None
```

- `put` y `delete` devuelven `applied` y `outcome` (`ok` o `stale`). `stale` **no es un error**:
  había una versión igual o posterior. Tres conflictos seguidos son `StateConflictError`.
- **No hay tenant por defecto**: el de la llamada, el del evento en curso o el de `connect()`.
  `watch` no mira el evento en curso, y sin tenant observa todos.
- `data` puede llevar datos personales (el valor es borrable), pero **nunca `restricted`**.
- Los logs y la DLQ no copian `data` ni el mensaje de una excepción ajena a flux.
- Sin acuse, el SDK relee la clave hasta saber qué pasó; a los 60 s, `PUBLISH_UNKNOWN`, y repetir
  el `put` es seguro.

---

## La entrega, en concreto

- **Lotes a la medida**: 1 al empezar, lo que quepa en ~1 s de handler, 100 como máximo.
- **Si el durable se borra** (o el broker no contesta), lo dice en el log y reabre con espera creciente.
  Una petición perdida se nota en 10 s. Un durable recreado con otro filtro no entrega nada.
- **Al cerrar** (`close()` o `unsubscribe()`): deja de pedir, devuelve con `nak` lo que no empezó
  (también lo que aún viajaba), espera al handler en curso 25 s y lo cancela. Termina con el broker caído.
- **`bus.connected`** y `flux_connection_state` dicen si está conectado **ahora**.

## Si algo falla al publicar

| Qué pasa | Qué lanza `publish()` |
|---|---|
| Sin conexión 5 s | `RetryableError` `NOT_CONNECTED`: no se ha publicado nada ni se publicará |
| El broker dice que no (límites del stream, ningún stream) | El error de `nats-py`, en el acto |
| La ACL lo deniega | `PermissionDeniedError` |
| El stream no admite `Nats-TTL` | `NotProvisionedError`: ejecuta `flux provision` |
| El acuse se pierde | Nada: se repite con los mismos bytes e id; a los 60 s, `PUBLISH_UNKNOWN` |
| Más de 1 040 384 bytes | `EnvelopeError` |

## Datos sensibles y DLQ

- `confidential` caduca a los 7 días y `restricted` a las 24 h (`Nats-TTL`), en el evento y en su copia en
  la DLQ. Un POISON caduca según lo que declare su cuerpo; si no se puede leer, como `confidential`.
- Si la DLQ falla, se insiste con `WIP`: ~15 s si quedan entregas; en la última, hasta conseguirlo o hasta
  que se cierre el servicio (ese consumo no avanza mientras tanto).
- Un evento ajeno que no quepa se guarda con `data` = `{"omitido": "data", "stream", "seq", "bytes"}`.

## Tu código no decide qué pasa con el evento

Las métricas, `on_poison`, `on_dlq` y las reglas del clasificador que lancen se dicen en el log (la primera vez y
una de cada mil) y nada más: el evento sigue su curso y una regla cede a la siguiente
([04-errors.md §3.2](../specification/04-errors.md)). Un aviso o una métrica `async` se ejecutan sin
esperarlos. Una regla `async` se rechaza al conectar.

## Errores

```python
from flux import RetryableError, PermanentError

raise RetryableError("proveedor 503", retry_after_ms=5000)   # nak + backoff
raise PermanentError("pedido ya cancelado", code="PEDIDO_YA_CANCELADO")  # term + DLQ
```

> ⚠️ `retry_after_ms` es una **sugerencia para el primer reintento**, no un control del
> calendario. Con `backoff` configurado —y flux lo configura siempre— JetStream honra el
> delay del `nak` solo en la primera reentrega; a partir de la segunda manda el array
> `backoff` y el delay **se ignora sin ningún aviso** (medido contra NATS 2.14.5,
> [03-delivery.md §2.2](../specification/03-delivery.md)). Un `Retry-After: 5` de un
> proveedor acorta el primer reintento y nada más.

| Clase | Qué es | Acción |
|---|---|---|
| `RETRYABLE` | Timeout, ECONNRESET, HTTP 429/502/503/504 | `nak` + backoff canónico |
| `PERMANENT` | Falla el schema, regla de negocio, HTTP 400/403/404/422 | `term()` + DLQ inmediato |
| `POISON` | JSON malformado, falta un atributo CloudEvents o una extensión obligatoria del perfil flux | `term()` + DLQ + alerta |

Un dato que el SDK no puede poner en el sobre —un `aggregate_id` vacío, una `dataclassification` que no
existe, un `time` que no es una fecha— falla **al publicar** con `InvalidEnvelopeInputError` y su `.code`:
nadie recibe un evento que todos los consumidores darían por `POISON`.

**Lo desconocido es RETRYABLE con presupuesto acotado: 2 entregas, no 6**
([04-errors.md §2.1](../specification/04-errors.md)).

```
Error reconocido como transitorio (ECONNRESET, 503) → 6 entregas, hasta 51 min
Error desconocido                                   → 2 entregas, ~30 s
Error reconocido como permanente (400, 422)         → 1 entrega, sin espera
```

Las dos opciones obvias fallan cada una en un extremo: `permanent` manda a la DLQ un
evento válido por un hipo de red y alguien lo reproduce a mano; `retryable` completo
atasca la cola 51 minutos y el modo de fallo se amplifica con cada mensaje siguiente. El
acotado cuesta 30 segundos de latencia sobre los permanentes genuinos y elimina ambos
problemas — no es un punto medio, es estrictamente mejor.

El presupuesto **no** se configura en `max_deliver` del consumidor: `max_deliver` es por
consumidor, no por mensaje, y bajarlo a 2 recortaría también los reintentos de los
RETRYABLE reconocidos. El clasificador rellena `Classification.max_attempts` solo para
los errores desconocidos y el runtime aplica
`min(max_deliver, max_attempts)` a ese error concreto.

Todo ello es configurable, porque el equilibrio correcto depende de cómo fallen vuestras
dependencias:

```python
from flux import ClassifierOptions

bus = await flux.connect(
    ...,
    classifier=ClassifierOptions(
        unknown_error_policy="retryable-bounded",  # o "permanent" / "retryable"
        unknown_retry_budget=2,
        timeout_policy="permanent",
    ),
)
```

## Petición/respuesta

Para una orden o un cálculo que necesita respuesta ya ([11-request-reply.md](../specification/11-request-reply.md)).
Va por core NATS: no hay stream, reintento automático ni DLQ.

```python
# Quien responde: el dueño del dominio.
async def calcular(data: dict, ctx: flux.RpcContext) -> dict:
    if await ya_cancelado(data["clienteId"]):
        raise flux.PermanentError("el cliente está de baja", code="CLIENTE_DE_BAJA")
    # `ctx.id` es la clave de deduplicación: una orden puede llegar dos veces.
    return {"descuentoCents": 500, "moneda": data["moneda"]}

await bus.respond("clientes.cliente.v1.calcular-descuento", calcular)

# Quien llama.
try:
    r = await bus.request(
        "clientes.cliente.v1.calcular-descuento",
        {"clienteId": "cli-1", "totalCents": 9990, "moneda": "EUR"},
        timeout_ms=2000,   # 5000 por defecto; 25000 como máximo
        retries=1,         # solo ante RPC_UNAVAILABLE y RPC_TIMEOUT, con el mismo id
    )
except flux.RpcUnavailableError:  # nadie escucha: se sabe en milisegundos
    ...
except flux.RpcTimeoutError:      # PUEDE haberse ejecutado
    ...
```

- **Un handler síncrono corre en el bucle de eventos**: mientras no vuelva, este proceso no lee,
  no contesta ni mantiene vivo nada más. Lo que bloquee (un driver síncrono, CPU) va así:

  ```python
  async def lento(data, ctx):
      return await asyncio.to_thread(consulta_bloqueante, data)  # conserva el contexto
  ```

- Un handler atiende como mucho `max_concurrent` (256) peticiones a la vez; las instancias del
  mismo servicio se las reparten. `bus.close()` deja de escuchar, espera a lo aceptado y contesta.
- Los errores del handler viajan con su clase y su `code` (`RpcRetryableError`,
  `RpcPermanentError`). Los que no son de flux llegan con un mensaje genérico, sin su texto.
- Permisos (`gen-acl.mjs`): `calls` en quien llama, `owns` y `serves` en quien responde.
- Con `validation`, los esquemas salen del índice `rpc` del bundle.

## Propagación de contexto

`correlationid`, `causationid` y `traceparent` se propagan solos por `contextvars`: un
`publish()` en cualquier punto de la pila del handler hereda el contexto del evento
entrante. No hay que pasar nada por parámetro.

La única diferencia con `AsyncLocalStorage` de Node: una `ContextVar` se copia al
**crear** la tarea. Una tarea lanzada desde dentro del handler hereda el contexto; un
worker de fondo creado antes, no — y publicará sin correlación.

## Aislamiento entre tenants

```python
bus = await flux.connect(
    ...,
    tenant_id="acme",
    tenant_isolation="strict",   # toda suscripción filtra; olvidarlo lanza
)
```

- `"off"` (default): se filtra si hay `tenant_id`, pero olvidarlo no rompe nada.
- `"strict"`: suscribirse sin tenant configurado lanza `TenantIsolationError` **al
  arrancar**, antes de tocar el broker.

Con filtro, **cada tenant tiene su propio consumidor** (`…__acme`): compartir uno reparte los
eventos y cada copia perdería los de la otra. Declara el tenant en el manifiesto
(`"consumes": [{ "subject": "…", "tenants": ["acme"] }]`) o la ACL no lo concede. Al estrenar
consumidor se vuelve a recibir la historia del stream.

El filtrado ocurre **antes** del handler: un evento de otro tenant se `ack`ea y se
descarta — no es un fallo, no es para nosotros
([09-multitenancy.md §3](../specification/09-multitenancy.md)).

El modo estricto es el punto que importa. Un filtro que hay que acordarse de poner es un
filtro que alguien olvidará, y el fallo —ver los datos de otro tenant— **no produce ningún
error**: produce un incidente de privacidad que se descubre semanas después.

`"system"` **no cuenta** como filtro de tenant: es la ausencia de tenant, no un tenant
([§5](../specification/09-multitenancy.md)). Aceptarlo dejaría fuera todos los eventos de
negocio y daría por satisfecho el modo estricto sin filtrar nada.

Lo que este modelo **no** cubre: un servicio legítimo comprometido puede publicar con el
`tenantid` de otro, y un consumidor comprometido puede leer el subject entero. El filtro
del SDK evita errores, no adversarios; para eso está el Modelo B (una account de NATS por
tenant).

## Firma de eventos — extensión opcional

Traslada la autenticidad **del canal al evento**: un evento firmado sigue siendo
verificable dentro de un fichero, un backup o un correo, donde ya no hay ninguna ACL que
lo respalde ([07-signing.md](../specification/07-signing.md)).

```python
from flux import SigningOptions, generate_key_pair

par = generate_key_pair()   # PEM: PKCS#8 la privada, SPKI la pública

bus = await flux.connect(
    ...,
    signing=SigningOptions(
        private_key_pem=par.private_key_pem,     # firmar al publicar
        key_id="pedidos-api-3",
        public_keys={"pedidos-api-3": par.public_key_pem},
        verify="require",                        # off (default) | warn | require
    ),
)
```

- Ed25519, sin negociación de algoritmo. Los formatos con algoritmo negociable acumulan
  una familia de vulnerabilidades —de `alg: none` a la confusión HMAC/RSA— que solo existe
  porque hay algo que negociar.
- Se firma `serialize(evento sin signature y sin las extensiones dlq*)`. **No hay
  canonicalización aparte**: es el mismo `serialize()` del productor, y funciona porque
  [01-envelope.md](../specification/01-envelope.md) §1.1, §2.2 y §6 fijan una única
  representación en bytes.
- **La clave es del servicio**: `<servicio>-<n>`, y ese servicio tiene que ser el del `source`. Si no,
  quien verifica lo rechaza (`SIGNING_KEY_MISMATCH`) y el SDK no conecta: nadie firma en nombre de otro.
- `signkeyid` va **dentro** de lo firmado. Si quedara fuera, un atacante lo cambiaría para
  que la verificación buscara otra clave.
- Un evento que pasa por la DLQ **sigue verificando**: las `dlq*` se añaden después de
  firmar y la verificación las ignora. El replay redistribuye un hecho ya emitido.

| Modo | Evento sin firma | Firma inválida |
|---|---|---|
| `off` (default) | Se acepta | Se acepta (no se mira) |
| `warn` | Se registra y se acepta | Se registra y se acepta |
| `require` | POISON `MISSING_SIGNATURE` | POISON `INVALID_SIGNATURE` / `UNKNOWN_SIGNING_KEY` / `SIGNING_KEY_MISMATCH` |

`warn` existe porque adoptar la firma en un ecosistema en marcha exige un periodo en el
que unos productores firman y otros no. Pasar directo a `require` convierte en POISON todo
evento de un servicio aún no migrado.

> **Conserva las claves públicas retiradas** mientras exista algún evento firmado con
> ellas — mínimo 90 días, la retención de la DLQ. Retirar una clave impide **emitir** con
> ella, no **verificar** lo ya emitido; tratarla como inválida convierte una rotación
> rutinaria en la invalidación retroactiva de todo el historial
> ([§6](../specification/07-signing.md)).

## Validación de esquema — L3

Sin esto, un productor puede publicar un payload que viola su propio `dataschema` y nadie
se entera hasta que un consumidor —posiblemente de otro equipo, otro lenguaje y otra
semana— se atraganta. El error aparece lejísimos de su causa. Validar en `publish()` lo
convierte en un fallo del servicio que lo provocó
([00-protocol.md §5](../specification/00-protocol.md)).

```python
from flux import ValidationOptions, load_bundle

bus = await flux.connect(
    ...,
    validation=ValidationOptions(
        mode="strict",                            # off (default) | warn | strict
        bundle=load_bundle("schemas/bundle.json"),
        on_consume=True,                          # validar también al consumir
    ),
)
```

| Modo | `publish()` con payload inválido | Coste |
|---|---|---|
| `off` (default) | Publica. Es L2. | Cero: `jsonschema` ni se importa |
| `warn` | Registra en el logger `flux` y publica | Una validación por evento |
| `strict` | **Lanza `SchemaValidationError`** | Una validación por evento |

- **Reporta TODOS los errores, no solo el primero.** De uno en uno, arreglar un payload
  con tres campos mal cuesta tres despliegues.
- Al **consumir**, un MINOR posterior del mismo contrato y mayor se valida con el más alto del bundle en
  modo lector: acepta campos nuevos y valores de enums con `x-extensible-enum`; lo demás se exige igual.
- Con `on_consume=True` el evento que incumple su contrato va a la DLQ como **PERMANENT**:
  es sintácticamente correcto, así que reintentarlo daría exactamente el mismo resultado
  ([04-errors.md §1.2](../specification/04-errors.md)). La clase la declara el propio
  error —`SchemaValidationError` hereda de `PermanentError`—, así que no depende de
  `unknown_error_policy`. La métrica lo etiqueta `outcome="invalid_schema"`.
- El bundle **resuelve además el `dataschema` exacto** de cada subject (gana sobre
  `schema_base_url`, pierde ante `schemas`). Sin él, el SDK solo puede asumir el
  `<major>.0.0`; con él usa el MINOR real, que es contra el que se valida.
- Un bundle ausente, un modo mal escrito o un esquema roto hacen fallar `connect()`. Un
  fallo de configuración debe romper el arranque, no la primera publicación — y un typo en
  el modo no puede significar "no valides nada en silencio".

> **El bundle se pasa como dato, no como URL.** Validar está en la ruta caliente: una
> petición de red por evento es inaceptable, y una caché con TTL abre una ventana en la
> que dos servicios validan contra versiones distintas del mismo esquema. `schemas/bundle.json`
> se genera con `node scripts/bundle-schemas.mjs` y **se despliega con el servicio**, así
> que la versión del esquema queda clavada a la del servicio — justo lo que
> `producerversion` promete poder acotar.

**El coste de la dependencia.** `jsonschema>=4.18` es un **extra** (`[validation]`) y se
importa de forma diferida, igual que `cryptography` para la firma: L3 es opt-in, así que
su coste también debe serlo, y un servicio en L2 no debería arrastrar —ni auditar— un
validador de JSON Schema que no va a ejecutar. Con `mode != "off"` y el extra sin
instalar, `connect()` falla al arrancar con el `pip install` exacto en el mensaje.

> ⚠️ Los esquemas declaran `$schema: draft/2020-12`. Un validador configurado para
> draft-07 **no** falla con un error de versión: falla con `no schema with key or ref
> ".../2020-12/schema"`, que no dice nada. El SDK elige el validador leyendo el `$schema`
> de cada esquema, y hay un test que comprueba que el bundle declara 2020-12.

## Métricas

Las métricas, con nombres y etiquetas fijados por el protocolo
([08-observability.md](../specification/08-observability.md)). No son una decisión del
SDK: si Python y Go nombraran distinto la tasa de DLQ, un panel del ecosistema sería
imposible.

```python
from flux import InMemoryMetrics

metrics = InMemoryMetrics()
bus = await flux.connect(..., metrics=metrics)

# En tu servidor HTTP:
#   return Response(metrics.render(), media_type="text/plain; version=0.0.4")
```

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `flux_events_published_total` | Counter | `subject`, `outcome` |
| `flux_events_consumed_total` | Counter | `subject`, `consumer`, `outcome` |
| `flux_event_handler_duration_seconds` | Histogram | `subject`, `consumer` |
| `flux_events_dlq_total` | Counter | `subject`, `consumer`, `reason`, `code` |
| `flux_events_retried_total` | Counter | `subject`, `consumer`, `attempt` |
| `flux_consumer_pending` | Gauge | `subject`, `consumer` |
| `flux_connection_state` | Gauge | — |
| `flux_rpc_client_requests_total` | Counter | `operation`, `outcome` |
| `flux_rpc_server_requests_total` | Counter | `operation`, `outcome` |
| `flux_rpc_duration_seconds` | Histogram | `operation`, `role` |
| `flux_state_writes_total` | Counter | `contract`, `outcome` (`ok`, `stale`, `conflict`, `invalid_schema`) |

- El default es **no-op**: un SDK no debe imponer un backend. `InMemoryMetrics` es una
  comodidad sin dependencias; si ya usas `prometheus_client`, implementa `MetricsSink`
  contra él y conserva los nombres.
- **Nunca** se etiqueta por `tenantid`, `id` ni `correlationid`. Por eso `MetricsSink`
  tiene parámetros nombrados y no un `labels: dict`: un diccionario genérico es
  exactamente por donde se cuela el `tenantid` que multiplica las series temporales. La
  cardinalidad no avisa — funciona con tres tenants en desarrollo y muere con diez mil en
  producción.
- El último bucket del histograma es `30` **porque es el `ack_wait`**: un handler que cae
  ahí está a punto de que su mensaje se reentregue mientras aún se ejecuta. Hay un test que
  falla si alguien cambia `ack_wait` y olvida el bucket.

- `flux_connection_state` (`1` conectado, `0` desconectado, `2` reconectando) va enganchado
  a los callbacks de `nats-py`: sin eso valdría `1` hasta el `close()` y no diría nada.

- `flux_consumer_pending` se alimenta de **dos fuentes**, y el SDK usa las dos
  ([§2.3](../specification/08-observability.md)):

  | Fuente | Coste | Falla cuando… |
  |---|---|---|
  | `msg.metadata.num_pending` de cada entrega | Gratis, fresco en cada evento | **No llegan mensajes** — y ese es el caso que importa |
  | Sondeo de `consumer_info().num_pending` | Una petición cada `pending_poll_ms` (15 s por defecto; `0` lo desactiva) | Nunca, mientras haya conexión |

  El razonamiento decide la regla: **si el bucle del consumidor muere, dejan de entregarse
  mensajes**, así que una métrica alimentada solo desde los metadatos se queda **plana en
  su último valor** en vez de crecer. Un panel mostraría una línea horizontal,
  indistinguible de "no pasa nada". El sondeo sigue corriendo y reporta el `num_pending`
  creciente: **esa** es la señal. Importa más de lo que parece — un consumidor cuyo bucle
  murió sigue reportando la conexión como sana ([§4](../specification/08-observability.md)).

  Un fallo del sondeo **no afecta al consumo**: se registra y se reintenta en el ciclo
  siguiente. Es telemetría. Y no se sondea con el sumidero nulo: sería una petición cada
  15 s por consumidor para tirar el resultado.

  Qué mide, con precisión: los mensajes del stream **aún no entregados** a ese consumidor.
  Un handler lento **no** la hace crecer (sus mensajes ya se entregaron y esperan ack: eso
  se ve en `flux_event_handler_duration_seconds`); un consumidor muerto sí, y sin techo.

---

## Qué cambia si ya usabas este SDK

- Requiere `nats-py>=2.12`.
- `connect()` valida el nombre del servicio (`^[a-z0-9]+(-[a-z0-9]+)*$`) y usa el inbox `_INBOX.<servicio>`:
  una ACL propia debe conceder `_INBOX.<servicio>.>`.
- `subscribe()` consulta el durable antes de crearlo, y lo crea por `CONSUMER.CREATE.<stream>.<durable>.<filtro>`
  (antes, `CONSUMER.DURABLE.CREATE`, que ninguna ACL concede).
- Los streams necesitan `allow_msg_ttl` para publicar `confidential` o `restricted`: en los ya creados,
  `flux provision`. Sin ello, `NOT_PROVISIONED`.
- El código `SCHEMA_INVALID` pasa a ser `INVALID_SCHEMA`: revisa alertas y paneles.
- `publish()` ya no guarda para después lo publicado sin conexión, y su tope baja de 1 MiB a 1 040 384 bytes.
- El `Nats-Msg-Id` de la DLQ lleva la secuencia: `dlq-<id>-<consumidor>-<secuencia>`.
- `dlqerror` se corta a 1024 **bytes** UTF-8; `NaN` e `Infinity` en un cuerpo son POISON.
- `subscribe()` rechaza un durable existente con varios filtros o sin ninguno.
- `bus.connected` es `False` mientras reconecta.

## Qué no cumple

- `publish()` no admite `external_key`: tras un `PUBLISH_UNKNOWN` no se puede repetir con el mismo `id`.
- No hay opción `from: "new"` al suscribirse (un durable nuevo creado por el SDK empieza por el principio).
- Un handler que no cede el control no tiene `WIP` (ver «Consumir»).

## Diferencias de port respecto al SDK de Node

Ninguna cambia la semántica en el cable. Se documentan porque son los sitios donde un
lector que venga de Node se sorprendería.

| Node | Python | Por qué |
|---|---|---|
| `AsyncLocalStorage` | `contextvars.ContextVar` | Equivalente directo. `use_context(ctx)` es un context manager en vez de `runWithContext(ctx, fn)`: envuelve handlers sync y async con una sola API. |
| Duraciones en **nanosegundos** (`nanos()`) | Duraciones en **segundos** (`seconds()`) | `nats-py` convierte a nanosegundos él mismo dentro de `ConsumerConfig.as_dict()`. Pasarle nanosegundos no da error: da un `ack_wait` de 950 años. |
| `js.publish(subject, data, { msgID })` | `js.publish(subject, data, headers={"Nats-Msg-Id": id})` | `nats-py` no tiene parámetro `msg_id`; la cabecera es la misma. |
| `js` + `jsm` (dos objetos) | Un solo `js` | En `nats-py`, `JetStreamContext` hereda de `JetStreamManager`. |
| `pull.ts` sobre `fetch()` | `flux/pull.py`, con su propia petición `CONSUMER.MSG.NEXT` | El `fetch()` de `nats-py` no permite devolver lo que aún viaja al parar. Para darse de baja sin dejar de escuchar usa `_send_unsubscribe` (privado) y dos `flush()`: `drain()` solo deja que su `PING` adelante a la baja. |
| `reconnectJitter` | `reconnect_time_wait` aleatorizado por proceso | `nats-py` no expone jitter. Aleatorizar la espera al conectar consigue lo que el jitter persigue: que mil servicios no reconecten en el mismo milisegundo. |
| `interface Classification { class }` | `Classification.error_class` | `class` es palabra reservada en Python. Es el único renombrado semántico del port. |
| `uuid` (paquete) | `flux.protocol.uuid7` | Python < 3.14 no trae `uuid.uuid7()`. Se implementa con la stdlib, con contador en `rand_a` para conservar la monotonía intra-milisegundo de la que depende [01-envelope.md §2.2](../specification/01-envelope.md). |
| `import { connect } from "@flux/sdk"` | `flux.connect` se resuelve de forma diferida | Así los tests de naming y envelope no necesitan tener `nats-py` instalado. |
| — | `extract_syscall_code` normaliza el prefijo `WSA` | En Windows `errno.errorcode[10054]` es `WSAECONNRESET`. Sin normalizar, el mismo corte de red sería RETRYABLE en Linux y PERMANENT en Windows. |
| `nkeys`/`credsAuthenticator` de `@nats-io` | Firmantes propios sobre `cryptography` | El paquete `nkeys` sería otra dependencia: se usan `signature_cb` y `user_jwt_cb`. Para una `nkey_seed` hay que fijar `_public_nkey` (privado). |
| `waitOnFirstConnect: false` en un bucle | `allow_reconnect=False` solo en la primera conexión | Con `max_reconnect_attempts=-1`, `connect()` de `nats-py` no falla nunca ante un rechazo. |
| `node:crypto` (sin dependencias) | `cryptography`, extra `[signing]` | La stdlib de Python no trae Ed25519. Es la única pieza de la fase que no sale gratis: se importa de forma diferida, así que un servicio que no firma no la necesita instalada. |
| `ajv/dist/2020`, dependencia opcional | `jsonschema>=4.18`, extra `[validation]` | Mismo trato: L3 es opt-in, así que su coste también. Node elige el build 2020-12 a mano; aquí se elige el validador leyendo el `$schema` de cada esquema, que resiste mejor a que alguien añada un esquema con otro draft. Los `$ref` se resuelven contra un `Registry` construido con el bundle entero, sin `retrieve` de red. |
| `SchemaValidationError extends Error` | `SchemaValidationError(PermanentError)` | En Node la clasificación PERMANENT al consumir depende de la política del clasificador para errores desconocidos; aquí la declara el propio error. Un evento que nunca podrá validar no debe gastar reintentos antes de llegar a la DLQ ([00-protocol.md §5](../specification/00-protocol.md)). |
| `TenantIsolationError` en `client.ts` | `flux.tenant.TenantIsolationError` | La regla de aislamiento tiene que poder probarse **sin `nats-py`**. Una regla de seguridad que solo se ejecuta con infraestructura delante es una regla que nadie prueba. Se reexporta desde `flux` y desde `flux.client`. |
| Firma añadida al final del objeto | Orden fijado en `FluxEvent.to_dict` | En Node el orden de claves es el de inserción y hay que cuidarlo a mano; aquí `signkeyid` y `signature` están declarados entre `tracestate` y las `dlq*`, y `data` queda último sin esfuerzo. El resultado en el cable es idéntico. |
| `render()` sustituye `"` por `_` | `render()` **escapa** `\`, `"` y `\n` | Prometheus define el escapado; sustituir pierde el valor. Un `code` con comillas no rompe el scrape en ninguno de los dos, pero aquí además se lee. |

Además, `parse_event` trata un atributo obligatorio con valor `null` como **ausente**
(POISON), donde Node solo comprueba `undefined`. `null` para significar "ausente" está
prohibido por [01-envelope.md §4](../specification/01-envelope.md), así que la
divergencia va en la dirección estricta a propósito.

## Qué rechaza `parse_event`

Todo fallo de parseo es POISON: el mensaje ni siquiera es interpretable, así que nunca
llega al handler ([04-errors.md §1.3](../specification/04-errors.md)). El `code` es el
mismo que dan Node, Go y Java ante el mismo cuerpo.

| `code` | Cuándo |
|---|---|
| `MALFORMED_JSON` | El cuerpo no es JSON |
| `NOT_AN_OBJECT` | Es JSON pero no un objeto en la raíz |
| `UNSUPPORTED_SPECVERSION` | `specversion` != `"1.0"` |
| `MISSING_REQUIRED_ATTRIBUTE` | Falta —o vale `null`— un atributo del núcleo CloudEvents |
| `MISSING_REQUIRED_EXTENSION` | Falta —o vale `null` o `""`— `correlationid`, `tenantid`, `producerversion` o `dataclassification` |
| `INVALID_DATACLASSIFICATION` | `dataclassification` fuera de `{public, internal, confidential, restricted}` |
| `WRONG_ATTRIBUTE_TYPE` | Un atributo de texto llegó como número, booleano u objeto |
| `UNSUPPORTED_CONTENT_TYPE` | `datacontenttype` != `application/json` |
| `UNKNOWN_ROOT_ATTRIBUTE` | Un atributo raíz fuera de la lista cerrada |
| `MISSING_SIGNATURE` | Modo `require` y el evento no va firmado — [07-signing.md §7](../specification/07-signing.md) |
| `INVALID_SIGNATURE` | La firma no verifica: el evento fue manipulado o no lo emitió esa clave |
| `UNKNOWN_SIGNING_KEY` | El `signkeyid` no está entre las claves conocidas |
| `SIGNING_KEY_MISMATCH` | La firma es buena, pero la clave es de otro servicio que el de `source` |

Las tres reglas del medio son las que un port suele dar por hechas y no lo están:

- Las cuatro extensiones son **obligatorias de verdad**
  ([§3.1](../specification/01-envelope.md)). No se les asume un default porque asumirlo
  es peligroso en las cuatro: un `dataclassification` ausente tomado como `internal` hace
  circular PII con 30 días de retención en vez de 7, y un `tenantid` ausente tomado como
  `system` cruza fronteras de tenant.
- Los tipos son **exactos** ([§2.4](../specification/01-envelope.md)): `{"tenantid": 42}`
  es POISON, no el tenant `"42"`. En Python hay que comprobarlo con `isinstance`, porque
  `json.loads` devuelve el `int` tal cual y nadie más lo mira hasta que una comparación
  con `==` falla en producción.

## Tests

```bash
python -m pytest sdk-python/tests -q
```

Las `test_broker_*` arrancan un `nats-server` por prueba: `NATS_SERVER=/ruta FLUX_REQUIRE_BROKER=1`
(puertos en `FLUX_TEST_PORTS`, por defecto `9400-9499`); sin binario se saltan. Las de seguridad (`tests/secure.py`)
necesitan además `node`, `(cd cli && npm install)` y `cryptography`. Las demás no lo necesitan. Varios casos leen `protocol.json` directamente, de modo que una
divergencia entre el SDK y el contrato falla en CI en vez de en producción — incluidos los
**nombres y etiquetas de las siete métricas**, que son contrato.

| Fichero | Qué fija |
|---|---|
| `test_protocol.py` | Naming, envelope, clasificación de errores, contexto |
| `test_signing.py` | Firma Ed25519: manipulación, DLQ, rotación de claves, modos |
| `test_metrics.py` | Nombres, etiquetas, buckets y formato de exposición |
| `test_tenant.py` | Filtro de tenant y modo estricto |
| `test_validation.py` | Validación L3: modos, todos los errores, bundle sin red, clasificación PERMANENT |
| `test_client_l3.py` | Que `publish()` **no publica** lo que no valida, y que el `dataschema` sale del bundle |
| `test_broker_entrega.py` | Lotes, `WIP`, reapertura, parada, métricas y `ack` que fallan |
| `test_broker_publicar.py`, `test_broker_parar.py` | Publicar sin dudas; estado de la conexión y `close()` |
| `test_security.py`, `test_broker_security.py` | Credenciales, TLS, primera conexión, permisos generados por `gen-acl.mjs` e inbox privado |
| `test_broker_dlq.py`, `test_broker_sensibles.py`, `test_broker_lector.py` | DLQ, `Nats-TTL`, modo lector |
| `test_state.py`, `test_broker_state.py`, `test_broker_state_semantics.py` | `put`, `delete`, `get` y `watch`; con los permisos generados y contra el SDK de Node; los casos de `state-semantics.json` |
| `test_rpc.py`, `test_broker_rpc.py` | `request` y `respond`: cada código en los dos sentidos, permisos, firma y parada |
| `test_consumer_pending.py` | Las dos fuentes de `flux_consumer_pending` y que un fallo del sondeo no mata el bucle |

Los módulos que necesitan una dependencia que puede no estar —`cryptography` para la
firma, `jsonschema` para la validación, `nats-py` para el cliente— llaman a
`pytest.importorskip` **a nivel de módulo**. Sin eso, el fallo ocurre en la fase de
recolección y pytest aborta con exit 2 sin ejecutar **ningún** test de **ningún** fichero:
una dependencia opcional que tumba la suite entera no es opcional. Compruébalo así:

```bash
pip uninstall -y jsonschema && python -m pytest sdk-python/tests -q
# → todo verde; solo se saltan los dos módulos que necesitan el extra
```

Para los invariantes que sí requieren un servidor real —que `ack_wait` sobrevive, que un
durable con puntos es rechazado, que `dlq.` queda disjunto— ver
[`conformance/cases/`](../conformance/cases/).
