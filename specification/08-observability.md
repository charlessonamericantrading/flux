# 08 — Observabilidad

> **Estado:** normativo para SDKs **L2**. Las métricas son parte del contrato, no un
> extra opcional de cada implementación.

---

## 1. Por qué está en el protocolo

Si cada SDK nombra sus métricas a su manera, un panel del ecosistema es imposible: la
tasa de DLQ de los servicios Node no se puede sumar con la de los de Go. Y como los
nombres de métrica son en la práctica un contrato con los dashboards y las alertas,
cambiarlos después cuesta más que acordarlos ahora.

El mismo argumento que el de los códigos POISON de
[01-envelope.md §3.1](01-envelope.md): **si dos SDKs emiten nombres distintos para lo
mismo, agrupar deja de funcionar en cuanto el ecosistema es polyglot — que es siempre.**

## 2. Métricas obligatorias

Un SDK L2 **DEBE** exponer estas siete. Nombres en formato Prometheus; un SDK con otro
backend **DEBE** conservar los nombres y las etiquetas. Un SDK que declara la capacidad `state`
([10-state.md](10-state.md)) **DEBE** exponer además la de [§2.4](#24-flux_state_writes_total--la-capacidad-state), y uno
que declara `rpc` ([11-request-reply.md](11-request-reply.md)), las tres de
[§2.5](#25-las-métricas-de-la-capacidad-rpc).

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `flux_events_published_total` | Counter | `subject`, `outcome` |
| `flux_events_consumed_total` | Counter | `subject`, `consumer`, `outcome` |
| `flux_event_handler_duration_seconds` | Histogram | `subject`, `consumer` |
| `flux_events_dlq_total` | Counter | `subject`, `consumer`, `reason`, `code` |
| `flux_events_retried_total` | Counter | `subject`, `consumer`, `attempt` |
| `flux_consumer_pending` | Gauge | `subject`, `consumer` |
| `flux_connection_state` | Gauge | — |

### 2.1 Valores de las etiquetas

```
outcome  = ok | retryable | permanent | poison | invalid_schema | invalid_signature
reason   = retryable | permanent | poison          (04-errors.md §1)
code     = el código estable de la clasificación   ("HTTP_503", "PEDIDO_YA_CANCELADO")
attempt  = 1..max_deliver
```

`flux_connection_state`: `1` conectado, `0` desconectado, `2` reconectando. **DEBE** cambiar con cada caída y cada vuelta, no solo en `connect()` y
`close()`: una métrica fija en `1` con el broker muerto es peor que no tenerla ([03-delivery.md §6](03-delivery.md)).

**`invalid_schema` e `invalid_signature` NO son opcionales.** Un SDK **DEBE** emitirlos
siempre que un evento muera por esas causas, incluido cuando `publish()` **lanza**.

Un `publish()` que falla sin dejar rastro en las métricas hace invisible el volumen de
contratos rotos: la aplicación ve una excepción, pero el panel del ecosistema no ve
nada, y nadie sabe cuántos productores están fallando ni desde cuándo. La excepción
sirve al desarrollador que la provoca; la métrica, a quien opera el ecosistema.

> Node era el único que no lo hacía al publicar: lanzaba sin anotar. Lo destaparon los
> ports a Java y .NET, donde la etiqueta ya estaba declarada en el enum y sin usar.

### 2.2 ⚠️ Cardinalidad

- `subject` es **acotado** —hay tantos como eventos declarados— así que sirve como
  etiqueta.
- `code` **DEBE** ser un identificador estable y agrupable, nunca el mensaje de error.
  Un mensaje contiene ids, timestamps y rutas: su cardinalidad es infinita y tumba el
  almacenamiento de métricas. Es la misma razón por la que
  [04-errors.md](04-errors.md) exige códigos estables para `dlqerror`.
- **NUNCA** se etiqueta con `tenantid`, `id` ni `correlationid`. Un tenant nuevo no
  debe crear series temporales nuevas; para eso están las trazas.

- **La etiqueta `consumer` es el durable sin el sufijo de tenant ni el de réplica**, también en los eventos, y `flux_consumer_pending` es la
  suma de los durables de la serie (§2.4).

> La cardinalidad no avisa: el sistema funciona en desarrollo con tres tenants y muere
> en producción con diez mil. Y el fallo se manifiesta como "Prometheus se ha quedado
> sin memoria", no como "alguien etiquetó por tenant".

### 2.3 `flux_consumer_pending`: metadatos **y** sondeo

Es la única de las siete que no sale limpiamente del flujo de eventos, y tiene dos
fuentes posibles. **Un SDK L2 DEBE usar las dos**, porque cada una falla justo donde
la otra sirve:

| Fuente | Coste | Falla cuando… |
|---|---|---|
| Metadatos del mensaje entregado | Gratis, fresco en cada evento | **No llegan mensajes** — y ese es el caso que importa |
| Sondeo de `num_pending` al servidor | Una petición cada ~15 s | Nunca, mientras haya conexión |

El razonamiento es el que decide la regla: **si el bucle del consumidor muere, dejan
de entregarse mensajes**, así que una métrica alimentada solo desde los metadatos se
queda **plana en su último valor** en vez de crecer. Un panel mostraría una línea
horizontal, que es indistinguible de "no pasa nada".

El sondeo sigue corriendo y reporta el `num_pending` creciente. Es la señal.

- El SDK **DEBE** actualizar el gauge desde los metadatos de cada mensaje entregado.
- El SDK **DEBE** además sondear periódicamente.
- Un fallo del sondeo **NO DEBE** afectar al consumo: es telemetría.

#### Semántica del intervalo — normativa

| Valor | Significado |
|---|---|
| Positivo | Ese intervalo |
| **`0`** | **El default (15 s)**, *no* "desactivado" |
| Negativo | Desactivado, explícitamente |

Que el cero signifique "default" y no "desactivado" **no es arbitrario**: en Go, Java y
C# un entero sin asignar **es** `0`. Si el cero desactivara, todo servicio que no
conozca este campo se quedaría sin la métrica **en silencio** — y son precisamente los
servicios que nadie ha revisado los que más falta hace vigilar.

Desactivar algo debe costar un gesto deliberado. Un valor negativo no se escribe sin
querer.

> Esta regla nació de una divergencia real: Node trataba el `0` como "desactivado" y Go
> como "default". El mismo valor de configuración con sentidos opuestos en dos SDKs del
> mismo ecosistema, y en la dirección peligrosa justo en el lenguaje donde el cero es el
> valor por defecto del tipo.


**Qué mide, con precisión:** `num_pending` son los mensajes del stream **aún no
entregados** a ese consumidor. No son los entregados y sin confirmar.

- Un handler **lento** no la hace crecer: sus mensajes ya se entregaron y están
  esperando ack. Se ve en `flux_event_handler_duration_seconds`.
- Un consumidor **muerto** sí: deja de recoger mensajes y `num_pending` sube sin
  techo. Es la señal, y la conexión sigue reportándose sana mientras tanto.

### 2.4 `flux_state_writes_total` — la capacidad `state`

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `flux_state_writes_total` | Counter | `contract`, `outcome` |

```
contract = <dominio>.<agregado>.v<major>      ("clientes.cliente.v1")
outcome  = ok | stale | conflict | invalid_schema
```

Cuenta cada `put` y cada `delete` ([10-state.md §3](10-state.md)), sin distinguirlos: una lápida
es un valor más.

| `outcome` | Cuándo |
|---|---|
| `ok` | Se escribió: `applied: true` |
| `stale` | La versión no avanzaba: `applied: false`, `outcome: "stale"`. **No es un error** |
| `conflict` | El chequeo de secuencia agotó sus 3 intentos: `STATE_CONFLICT` |
| `invalid_schema` | `MISSING_AGGREGATE_VERSION`, o la validación L3 de `data` falla: `INVALID_SCHEMA` (no cumple su esquema) **o `SCHEMA_NOT_FOUND`** (modo estricto: el esquema del contrato, o el de la lápida, no está en el bundle) |

**`invalid_schema` se emite también cuando la llamada lanza**, por la misma razón que en
[§2.1](#21-valores-de-las-etiquetas): una excepción sirve a quien la provoca, y la métrica a quien
opera el ecosistema. Es lo mismo que hace `publish()` con un evento: **cualquier** fallo de L3 es
`invalid_schema`, también el esquema ausente del bundle en modo estricto. Los demás errores de la
llamada —`INVALID_STATE_CONTRACT`, `INVALID_STATE_KEY`, `INVALID_TENANT_FOR_STATE`,
`RESERVED_DOMAIN`— son errores de programación y **no** se cuentan (el primero, además, porque su
valor es el de la etiqueta `contract`: uno mal formado crearía una serie por cada error de tipeo);
tampoco un fallo de transporte, que es RETRYABLE y ya lo cuenta la conexión.

**Cardinalidad.** `contract` está acotado —hay tantos como contratos de estado declarados— y sirve
como etiqueta. **Nunca** la clave ni el tenant: la clave tiene una serie por cada agregado del
dominio, y el tenant, una por cada cliente de la plataforma. Es la regla de
§2.2, aplicada a lo único que el estado añade.

**Lo que se reutiliza.** Un `watch` se mide con las métricas de consumo de §2 sin cambiar ninguna:

- `subject` = **`state.<contrato>`** (`state.clientes.cliente.v1`), acotado como cualquier otro;
- `consumer` = el durable **sin el sufijo de tenant** (`tienda-web__state_clientes_cliente_v1`),
  aunque el servicio tenga un durable por tenant ([10-state.md §5.2](10-state.md)): con el
  sufijo, cada tenant nuevo crearía series nuevas;
- `flux_consumer_pending` es la **suma** de los durables del servicio para ese contrato, no el
  valor del último sondeado: varios durables con las mismas etiquetas se pisarían entre sí.

### 2.5 Las métricas de la capacidad `rpc`

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `flux_rpc_client_requests_total` | Counter | `operation`, `outcome` |
| `flux_rpc_server_requests_total` | Counter | `operation`, `outcome` |
| `flux_rpc_duration_seconds` | Histogram | `operation`, `role` |

```
operation = <dominio>.<agregado>.v<major>.<operacion>      ("clientes.cliente.v1.calcular-descuento": sin el prefijo rpc.)
role      = client | server
```

Van en **su propio bloque** (`protocol.json` → `rpc.metrics`), **no entre las siete**: las suites de los SDKs cuentan
exactamente siete, y una capacidad opcional no puede cambiar esa cuenta (la de estado, §2.4, hace lo mismo).

**`outcome` del cliente** (`flux_rpc_client_requests_total`), uno por llamada:

| `outcome` | Cuándo |
|---|---|
| `ok` | Llegó una respuesta válida |
| `unavailable` | `RPC_UNAVAILABLE`: nadie escucha la operación |
| `timeout` | `RPC_TIMEOUT` |
| `retryable` | Llegó un error con `class: retryable` |
| `permanent` | Llegó un error con `class: permanent`, o `PERMISSION_DENIED`, `STALE_REQUEST`, `RPC_MESSAGE_TOO_LARGE` o un fallo de firma |
| `invalid_schema` | `INVALID_SCHEMA`, al construir la petición o al validar la respuesta |
| `invalid_reply` | `RPC_INVALID_REPLY`: lo que llegó no es la respuesta a esta petición |

**`outcome` del servidor** (`flux_rpc_server_requests_total`), uno por petición recibida:

| `outcome` | Cuándo |
|---|---|
| `ok` | El handler devolvió una respuesta |
| `retryable` / `permanent` | El handler falló con un error de esa clase (un error **desconocido** es `permanent`) |
| `poison` | La petición **no se pudo interpretar**, o no traía subject de respuesta. **Es lo que debe despertar a alguien**: alguien publica a mano, o hay un SDK roto |
| `invalid_schema` | La petición no cumple su esquema, o la respuesta del handler no cumple el suyo |
| `invalid_signature` | Firma ausente, inválida o de otro servicio en modo `require` |
| `stale_request` | `STALE_REQUEST`: `time` a más de 300 s |

**`invalid_schema` se emite también cuando la llamada lanza**, por la misma razón que en [§2.1](#21-valores-de-las-etiquetas).
Con la validación en `warn` la llamada sigue, y entonces `invalid_schema` **ocupa el sitio del `ok`**: una cuenta por
llamada y por petición, nunca dos (A-289). Si después falla, gana la clase del fallo.
Los errores de programación —`INVALID_RPC_CALL`, `RESERVED_DOMAIN`— **no** se cuentan.

**`flux_rpc_duration_seconds`**: en el cliente, desde que sale la petición hasta que llega la respuesta **o falla**
(un timeout dura su timeout); en el servidor, lo que tarda el handler desde que recibe la petición hasta que sale la
respuesta. **Mismos buckets** que [§3](#3-histograma-de-duración): el último, `30`, es el `ack_wait`, y una llamada
cerca de él es una llamada hecha desde un handler que está a punto de reentregarse.

**Cardinalidad.** `operation` está acotado —hay tantas como operaciones declaradas— y sirve como etiqueta.
**Nunca** el `tenantid`, el `id`, el `correlationid` **ni quién llama** (servicio o cliente): son una serie por cada
uno. Es la regla de §2.2, aplicada a lo único que la petición/respuesta añade. En **trazas** sí
([§5](#5-trazas)): un span por llamada y otro por petición atendida.

**Alertas.** Además de las cuatro de [§4](#4-alertas-mínimas): `poison` del servidor (es el POISON de las peticiones),
`invalid_reply` del cliente (es la trampa de un stream que captura `rpc.>`, [11-request-reply.md §8](11-request-reply.md))
y la tasa de `unavailable` y de `timeout` por operación.

## 3. Histograma de duración

Buckets **obligatorios**, en segundos:

```
0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30
```

El último bucket es `30` a propósito: **es el `ack_wait`**
([03-delivery.md §2](03-delivery.md)). Un handler que cae en el bucket superior está
a punto de que su mensaje se reentregue mientras aún se ejecuta, así que
`flux_event_handler_duration_seconds_bucket{le="30"}` frente al total mide
directamente cuántos eventos rozan la ejecución concurrente.

Ese bucket **DEBE** moverse si se cambia `ack_wait`. Un bucket que no coincide con el
plazo real mide algo que no le importa a nadie.

## 4. Alertas mínimas

Un ecosistema en producción **DEBERÍA** tener al menos estas cuatro:

| Alerta | Condición | Por qué |
|---|---|---|
| **POISON** | `increase(flux_events_dlq_total{reason="poison"}[5m]) > 0` | Un productor roto o alguien publicando a mano en el subject equivocado. Es el único caso que **debe despertar a alguien** ([04-errors.md §1.3](04-errors.md)) |
| **Tasa de DLQ** | `rate(flux_events_dlq_total[15m]) / rate(flux_events_consumed_total[15m]) > 0.01` | Más del 1% muriendo indica un fallo sistemático, no casos aislados |
| **Handler lento** | `histogram_quantile(0.99, ...) > 15` | La mitad del `ack_wait`. Avisa **antes** de que empiece la reentrega concurrente, no después |
| **Consumidor atascado** | `flux_consumer_pending > 1000` durante 10m | No da abasto, o dejó de consumir en silencio |

La cuarta importa más de lo que parece: un consumidor cuyo bucle murió **sigue
reportando la conexión como sana**. Solo el crecimiento de `pending` lo delata — es
el bug que apareció de verdad en el SDK de Node.

## 5. Trazas

El SDK ya propaga `traceparent` ([01-envelope.md §3.2](01-envelope.md)). Un SDK L2
**DEBERÍA** abrir un span por evento consumido con estos atributos:

```
messaging.system            = "nats"
messaging.destination.name  = <subject>
messaging.operation         = "publish" | "process"
messaging.message.id        = <id del evento>
flux.correlation_id         = <correlationid>
flux.tenant_id              = <tenantid>
```

Aquí **sí** se etiqueta por tenant: una traza es un evento individual, no una serie
temporal, y su cardinalidad no es un problema. Es la distinción que §2.2 explica desde
el otro lado.

## 6. Qué NO instrumentar

- **El contenido de `data`.** Ni en métricas ni en atributos de traza. Puede contener
  PII y las trazas se exportan a terceros ([06-security.md §5](06-security.md)).
- **El payload de eventos `confidential` o `restricted` en logs.** El SDK **DEBE**
  redactarlo.
- **Una métrica por tenant.** Ver §2.2.

Lo que **sí** va en el log es el **motivo** de cada reintento, no solo su código: un handler roto dejaba `RETRYABLE UNKNOWN`
y nada más hasta agotar el presupuesto (A-331). En un evento `confidential` o `restricted` el SDK **DEBE** omitir el texto de
la excepción, que puede citar `data`; el tipo del error basta. En estado se omite siempre ([10-state.md §6](10-state.md)).
