# 03 — Semántica de entrega

> **Garantía del protocolo: at-least-once.**
> Todo consumidor **DEBE** ser idempotente. No es una recomendación: es la condición
> de admisión al ecosistema.

---

## 1. La garantía, dicha en voz alta

flux entrega cada evento **al menos una vez**. Eso significa, literalmente:

- Un consumidor **verá duplicados**. No "podría": los verá.
- Los duplicados **no son un fallo**. Son el precio de no perder eventos.
- Un consumidor que asume unicidad **está roto**, aunque hoy funcione.

La alternativa —exactly-once— no existe de forma honesta en un sistema distribuido
con consumidores que tocan bases de datos externas. Lo que se vende como
exactly-once es siempre at-least-once más deduplicación en algún punto. flux pone
esa deduplicación **en el consumidor**, porque es el único lugar donde hay contexto
de negocio para decidir qué significa "el mismo evento".

## 2. Configuración canónica de consumidor

```
ack_policy:       explicit
ack_wait:         30s
max_deliver:      6
backoff:          [30s, 1m, 5m, 15m, 30m]
max_ack_pending:  256
deliver_policy:   all
replay_policy:    instant
```

> ✅ Verificado contra NATS Server 2.14.5. Ver
> [`conformance/cases/consumer-config.json`](../conformance/cases/consumer-config.json).

`max_deliver: 6` con 5 entradas de backoff = **1 entrega inicial + 5 reintentos**.
Los dos números tienen que cuadrar: si `max_deliver` fuese 5, la última entrada del
backoff (`30m`) no se aplicaría nunca y la configuración mentiría sobre su propio
comportamiento.

**Tiempo hasta la DLQ: entre 51 min 30 s y ~54 min.** El límite inferior es
`sum(backoff)` = 3090 s, y se da cuando el handler falla rápido: el `nak` es inmediato
y solo se espera el backoff. El límite superior añade hasta un `ack_wait` (30 s) por
intento, cuando el handler no falla sino que **agota el plazo** sin responder.
`protocol.json` publica el límite inferior (`totalTimeToDlqSeconds: 3090`) por ser el
determinista.

Ese número es una decisión de producto, no un detalle técnico: es cuánto tiempo estás
dispuesto a que un evento transitorio siga reintentando antes de que un humano se
entere. Es largo a propósito — los errores que llegan aquí son **solo** los RETRYABLE,
y la mayoría de fallos transitorios se resuelven solos. Un PERMANENT no gasta ni un
reintento ([04-errors.md](04-errors.md)).

### 2.1 ⚠️ `backoff[0]` **es** `ack_wait` — el servidor lo sobrescribe en silencio

Esta es la trampa más cara de JetStream y no aparece en ningún error:

```
Solicitado:  ack_wait = 30s,  backoff = [1s, 5s, 30s, 2m, 10m]
Efectivo:    ack_wait = 1s    ← el servidor lo reemplaza por backoff[0]
```

**El servidor acepta la petición, no avisa, y devuelve una configuración distinta de
la enviada.** Comprobado contra NATS 2.14.5 vía `$JS.API.CONSUMER.DURABLE.CREATE`.

La consecuencia es grave. Con `ack_wait` efectivo de 1 s, cualquier handler que tarde
más de un segundo —es decir, cualquier handler que escriba en una base de datos y
llame a una API— recibe **el mismo mensaje reentregado mientras aún se está
ejecutando**. Ejecución concurrente del mismo evento, en cada mensaje, bajo carga.

**Regla derivada:** `backoff[0]` **DEBE** ser el presupuesto de duración del handler,
porque es literalmente el `ack_wait`. De ahí que la config canónica empiece en `30s` y
no en `1s`. Un primer reintento rápido es imposible por construcción, y buscarlo es lo
que rompe la configuración.

Un SDK L2 **DEBE**:
- Establecer `ack_wait == backoff[0]` explícitamente, para que la config declarada
  coincida con la efectiva.
- **Verificar la config devuelta por el servidor** tras crear el consumidor y fallar
  en alto si difiere de la solicitada. Es la única defensa contra este tipo de
  sobrescritura silenciosa.
- Enviar `WIP` (work-in-progress) automáticamente cada `ack_wait / 2` mientras el
  handler siga vivo — esto sí extiende el plazo.
- Documentar que un handler que supere los 30 s sin emitir WIP es un bug de la
  aplicación.

### 2.2 ⚠️ Con `backoff` configurado, el delay de un `nak` solo cuenta la primera vez

La segunda trampa de la misma familia, y también silenciosa. Medido contra NATS 2.14.5
pidiendo `nak(300ms)` en **todas** las reentregas:

```
SIN backoff:  0ms → 300ms → 600ms → 900ms          ← el delay se honra siempre
CON backoff:  0ms → 300ms → 5300ms → 15300ms       ← solo la primera vez
              (backoff configurado: 300ms, 5s, 10s)
```

A partir de la segunda reentrega el servidor manda el array `backoff` y **el delay
solicitado se ignora sin ningún aviso**.

**Y flux configura `backoff` siempre**, así que la consecuencia es directa: un
`Retry-After: 5` de un proveedor **acorta el primer reintento y nada más**. Los
siguientes seguirán el backoff canónico (1 m, 5 m, 15 m, 30 m).

Por eso `Classification.retryAfterMs` es una **sugerencia para el primer reintento**,
no un control del calendario de reintentos. Un SDK **NO DEBE** documentarla como si
sobrescribiera el backoff, ni construir lógica que dependa de que se respete más allá
de la primera vez.

> Las tres trampas de JetStream que el protocolo ha tenido que documentar comparten
> forma: **el servidor acepta la petición, no devuelve error, y aplica otra cosa.**
> `ack_wait` reemplazado por `backoff[0]` (§2.1), el delay del `nak` ignorado (§2.2), y
> un `publish` de core a un subject sin stream que se evapora
> ([02-naming.md §1.1](02-naming.md)). Ninguna se detecta leyendo código: solo
> midiendo.

> **Nota no verificada:** un mensaje en espera de reintento consume una ranura de
> `max_ack_pending`. Con backoffs largos y muchos fallos simultáneos, el consumidor
> podría llenar la ventana de 256 y dejar de recibir mensajes nuevos. Monitorizad
> `num_ack_pending`; si se acerca al límite de forma sostenida, el problema no es la
> ventana sino la tasa de fallo.

### 2.3 Pedir solo lo que se va a procesar ya

`ack_wait` empieza a contar **cuando el mensaje sale del broker**, no cuando el handler lo empieza. Un SDK que pide cien mensajes y los
procesa de uno en uno tiene noventa y nueve esperando con el reloj en marcha: a los 30 s el broker los reentrega, aunque nada haya
fallado. Medido (A-264): 60 eventos con un handler de 0,8 s produjeron **83** ejecuciones en Node, y 200 con uno de 0,4 s, **314** en Rust.
Y la copia llega con `attempt = 2`, así que un error desconocido ocurrido **una** vez agota su presupuesto de 2 y va a la DLQ.

Un SDK **DEBE**:

- **Pedir por lotes que quepan en ~1 s de trabajo**, con la duración que viene midiendo del handler: `1` mientras no la conozca,
  `100` como máximo. Pedir de uno en uno cuesta poco (~6 000 mensajes/s) y pedir de cien en cien, nada (A-265).
- **Enviar `WIP` cada `ack_wait / 2` por TODO mensaje que tenga en la mano**, no solo por el que ejecuta el handler. Cubre al handler
  que de repente se vuelve lento con un lote ya pedido.
- **Reabrir el consumo si el durable desaparece** (`409 Consumer Deleted`, `404`, `503`), con espera creciente y **avisando en el log**. Un
  consumidor que deja de recibir sin decirlo es indistinguible de uno sano.
- **Notar en 15 s o menos que una petición se ha perdido** y volver a pedir, con `idle_heartbeat` o con un `expires` corto. Una que llega
  mientras se borra el durable no recibe **ninguna** respuesta: con `expires` de 30 s, son 30 s sin consumir y sin saberlo (A-285).

### 2.4 Desde dónde empieza un consumidor nuevo

`deliver_policy: all` entrega a un durable **nuevo** todo lo que guarda el stream: hasta 30 días. Es lo que quiere quien construye una
proyección, y un desastre para quien **actúa**: un `avisos-api` recién desplegado enviaría un correo por cada pedido del último mes.
El SDK no puede saber cuál de los dos es, así que lo dice el manifiesto:

```json
{ "subject": "pedidos.pedido.v1.creado", "from": "new" }
```

- `"all"` (el default) o `"new"`: solo lo que se publique a partir de crearlo.
- `flux provision` **DEBE** decir, al crear un durable con `all` sobre un stream con mensajes, cuántos recibirá.
- **Al pasar de `v1` a `v2`** ([05-compatibility.md §3.1](05-compatibility.md)), los dos eventos de la doble publicación llevan **`id` distintos** y
  la deduplicación por `id` no los une: el durable de `v2` se crea con `"new"` y el de `v1` se retira después.

### 2.5 Parar

Al cerrar, el SDK **DEBE**, en este orden: dejar de pedir; **esperar al handler en curso** y a su `ack`, con un tope de 25 s; devolver con `nak`
lo que tenía pedido y sin empezar, para que otra copia lo tome ya y no dentro de 30 s; y solo entonces cerrar la conexión.

«Lo que tenía pedido» incluye **lo que aún viaja**: el broker lo da por entregado al enviarlo, y si el SDK deja de escuchar en el acto nadie lo
devuelve. **DEBE** darse de baja, seguir escuchando un viaje de ida y vuelta, y mandar los `nak` después de la baja: antes, el broker se los
devuelve a quien los suelta (A-274). `close()` **DEBE** terminar también con el broker caído, y dejar de reconectar (A-275).

## 3. Deduplicación de productor

Un SDK L1 **DEBE** establecer la cabecera NATS:

```
Nats-Msg-Id: <id del CloudEvent>
```

Con `duplicate_window: 2m` en el stream, JetStream descarta mensajes con el mismo
`Nats-Msg-Id` recibidos dentro de esa ventana.

**Qué protege esto exactamente:** un productor que hace `publish()`, no recibe el ACK
del broker por un corte de red, y reintenta. Sin `Nats-Msg-Id` el stream acabaría con
dos copias.

**Qué NO protege:**

- Reintentos **después** de 2 minutos → dos copias en el stream.
- Reintentos con un `id` nuevo → son eventos distintos para JetStream; solo la lógica
  de negocio del consumidor puede saber que son el mismo hecho.
- Reentregas al consumidor. La ventana de duplicados es del **stream**, no del
  consumidor. Un `nak` reentrega el mismo mensaje con el mismo `Nats-Msg-Id` y eso es
  correcto y deseado.

> Esa última línea es el malentendido más común: `duplicate_window` no deduplica
> reintentos de consumo. **Nunca sustituye a la idempotencia del consumidor.**

## 4. Idempotencia del consumidor — obligatoria

Un consumidor **DEBE** implementar una de estas tres estrategias. El SDK **NO** la
elige por ti, porque la elección correcta depende de qué hace el handler.

### A. Tabla de eventos procesados

Insertas el `id` del evento en una tabla con clave única, **en la misma transacción**
que el efecto de negocio.

```sql
BEGIN;
  INSERT INTO eventos_procesados (event_id, consumer, processed_at)
  VALUES ($1, 'facturacion-api', now());   -- PK compuesta → falla si ya existe
  INSERT INTO facturas (...) VALUES (...);
COMMIT;
```

Si el `INSERT` viola la clave, la transacción entera aborta y el evento se `ack`ea sin
efecto. **Atómico y correcto.** Requiere que el efecto de negocio viva en la misma base
de datos transaccional; si el handler llama a una API externa, esta estrategia no
aplica.

### B. Operación naturalmente idempotente

La mejor: no hay nada que deduplicar porque repetir la operación no cambia el
resultado.

```
UPDATE pedidos SET estado = 'confirmado' WHERE id = $1;   -- idempotente
UPDATE pedidos SET intentos = intentos + 1 WHERE id = $1; -- NO idempotente
```

### C. Clave de idempotencia hacia el tercero

Si el efecto es una llamada externa, se propaga el `id` del evento como clave de
idempotencia del proveedor.

```
POST /v1/charges
Idempotency-Key: 01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55
```

**Regla:** la clave **DEBE** derivarse del `id` del evento, nunca generarse en el
handler. Una clave generada en el handler es distinta en cada reintento y no
deduplica nada.

## 5. Orden

> **flux v1 no garantiza orden global. Tampoco lo garantiza por agregado.**

JetStream entrega en orden de stream a un consumidor, pero con `max_ack_pending > 1`
o varias instancias del mismo durable, el **procesamiento** se solapa. Un `nak` con
backoff reordena de forma explícita: el mensaje reintentado llega después de otros
más recientes.

Las tres salidas posibles, con su coste real:

| Opción | Cómo | Coste |
|---|---|---|
| Handlers insensibles al orden | Diseño | Ninguno. **Es la opción por defecto de flux.** |
| `max_ack_pending: 1` | Config de consumidor | Serializa el consumidor entero. Throughput ≈ 1/latencia del handler. |
| Consumidor por partición | Un durable con filtro por rango de `partitionkey` | Complejidad operativa; rebalanceo manual |

### 5.1 Cómo se escriben handlers insensibles al orden

Se incluye en `data` un contador monotónico del agregado, y el consumidor descarta lo
que ya ha superado:

```json
"data": {
  "pedidoId": "ped-123",
  "aggregateVersion": 7,
  "estado": "confirmado"
}
```

```sql
UPDATE pedidos
   SET estado = $2, aggregate_version = $3
 WHERE id = $1
   AND aggregate_version < $3;   -- un evento viejo no pisa uno nuevo
```

Esto convierte el orden de un problema de infraestructura (caro, frágil) en una
condición del `WHERE` (barata, local, verificable en un test). Un productor
**DEBERÍA** incluir `aggregateVersion` en todo evento que represente un cambio de
estado de un agregado con ciclo de vida.

## 6. Reconexión

Un SDK L2 **DEBE**:

- Reconectar indefinidamente con backoff exponencial **con jitter** — sin jitter,
  mil servicios reconectan en el mismo milisegundo y tiran el cluster que acaba de
  levantarse.
- Hacer que un `publish()` durante la desconexión **espere** a que vuelva la conexión con un
  límite explícito —`publish.connectWaitMs`, 5 s— y **falle en alto** al alcanzarlo. Una cola
  sin límite convierte un corte de red en un OOM, y una que se vacía al volver publica lo que
  ya se dio por fallido.
- **NO DEBE** perder acks pendientes en silencio: un mensaje sin ack antes de la caída
  se reentregará, y eso es correcto — es exactamente el caso que la idempotencia
  cubre.
- Exponer el estado de conexión como un healthcheck consultable.

**«Conectado» significa conectado ahora.** Mientras la librería reintenta, el SDK **DEBE** decir que **no** lo está —en su propiedad de
estado y en `flux_connection_state` ([08-observability.md §2.1](08-observability.md))— y registrar en el log la caída y la vuelta. Preguntar a la librería
si la conexión «está cerrada» no sirve: con reconexión indefinida no se cierra nunca, y con el broker muerto el SDK de Node y el
`/healthz` del gateway seguían en verde (A-266).

**Un `publish()` que falla no ha publicado.** Es lo que la aplicación entiende, y lo que hace después es publicar otra vez: con otro
`id`, que es un segundo hecho que nadie puede deduplicar. Un SDK **DEBE** cumplirlo así (`protocol.json` → `publish`):

| Situación | Qué hace el SDK |
|---|---|
| Sin conexión | Espera hasta 5 s y falla con `NOT_CONNECTED`. **NO DEBE** entregar el mensaje a una librería que lo guarde para después: el error sería falso (A-267, medido en Rust) |
| El broker contesta que no (permiso, límites del stream, ningún stream captura el subject) | Falla: no está guardado. ⚠️ Un stream lleno (`discard: new`) contesta con **503** y `err_code` 10077: es un «no», y no el 503 de «ahora no puedo», que se repite (A-295) |
| Se envió y el acuse no llega | **DEBE** repetirlo él mismo, con los **mismos bytes** y el **mismo `Nats-Msg-Id`**, hasta que el broker conteste. Un «duplicado» en el reintento es que el primero llegó |
| Sigue sin contestar a los 60 s, o el servicio se cierra | Falla con `PUBLISH_UNKNOWN`, que dice que **puede** haberse publicado |

El tope es la mitad de `duplicate_window` (2 min): más allá, repetir puede guardar dos copias. Son copias con el mismo `id` y el
consumidor las descarta, pero no hay motivo para crearlas. Quien necesite repetir después de un `PUBLISH_UNKNOWN` publica con
`externalKey` y `time` ([01-envelope.md §2.6.1](01-envelope.md)): el `id` será el mismo.

### 6.1 La primera conexión: esperar al broker, no a lo que no cambia

Reconectar «indefinidamente» es lo correcto **una vez conectado**. La primera conexión es otro
caso, porque ahí hay dos clases de fallo que el cliente NATS no distingue y que piden
respuestas opuestas:

| El `connect()` inicial falla porque… | ¿Lo arregla reintentar? | El SDK | Código ([04-errors.md §5.3](04-errors.md)) |
|---|---|---|---|
| El broker aún no ha arrancado (conexión rechazada o sin respuesta) | **Sí** | **DEBE** esperar, con la misma espera con jitter que la reconexión | ninguno: no es un error |
| El broker rechaza las credenciales | No | **DEBE** fallar de inmediato | `CONNECTION_REJECTED`, motivo `auth` |
| El certificado del servidor no verifica: CA ausente o equivocada, host fuera de los SAN, caducado | No | **DEBE** fallar de inmediato | `CONNECTION_REJECTED`, motivo `tls` |
| Se exige TLS y el servidor no lo ofrece | No | **DEBE** fallar de inmediato, y **NO DEBE** bajar a texto plano | `CONNECTION_REJECTED`, motivo `tls` |
| Una opción local está mal formada: un `.creds` ilegible, una semilla que no es de usuario, una CA que no es PEM | No | **DEBE** fallar **antes** de abrir ningún socket | `INVALID_CREDENTIALS` o `INVALID_TLS_OPTIONS`, según la opción |
| Se exige mTLS y el cliente no presenta certificado | No | **DEBERÍA** fallar de inmediato: no todos los clientes NATS lo distinguen de un timeout | `CONNECTION_REJECTED`, motivo `tls` |

Un servicio que arranca antes que NATS es lo normal en un compose, y por eso la primera fila
existe: morir en el primer intento convertiría cada despliegue en una carrera. Pero esperar es
la respuesta equivocada a todas las demás.

**El motivo está medido, no es teórico** (evidencias A-24 y A-30 del
[Apéndice A del plan v1.1](../docs/plan-v1.1/PLAN.md#apéndice-a--evidencia), contra
nats-server 2.14.5). `waitOnFirstConnect` (Node, A-24) y `retry_on_initial_connect`
(`async-nats`, Rust, A-30) reintentan **cualquier** error y sin límite. Con un certificado de
servidor que no verifica, el primero no falla: **`connect()` se cuelga**; el segundo devuelve
el control al instante y el servicio queda arrancado, con el healthcheck de proceso en verde,
y **mudo**: la primera publicación espera su *timeout* y nada dice que el problema es el
certificado. Es lo peor que le puede pasar a quien acaba de
configurar TLS: no ve un error, ve un servicio que no hace nada. Con `waitOnFirstConnect:
false` el mismo fallo es un error en ~5 ms (A-24).

Por eso el bucle de espera lo escribe el SDK, no la librería: la librería reintenta todo y
solo el SDK sabe qué errores son de «aún no está» y cuáles de «esto no cambia por esperar».

- Cómo reconocerlos depende de la librería, y no siempre es por el tipo: en `async-nats` los
  tres fallos de TLS llegan como `ConnectErrorKind::Io` con un `io::Error` `InvalidData`
  dentro, no como `Tls` (A-30); en `@nats-io/*`, un servidor sin TLS ante un `tls` pedido llega
  como un `ConnectionError` más (A-24). Cada SDK **DEBERÍA** tener, contra un broker real, un
  caso por cada fila de la tabla: es la única forma de saber que sigue reconociéndose cuando
  la librería cambia.
- El error **DEBE** llevar el código de la tabla, decir la causa y qué revisar
  ([04-errors.md §5.3](04-errors.md)). El código importa tanto como el comportamiento: una
  fila que fallara «rápido» pero con el código de otra mandaría a quien opera a buscar donde
  no es. Por eso el caso de cada fila comprueba **qué** código sale, no solo que sale.
- Esta regla es de la **primera** conexión. Qué debe hacer un SDK si el broker rechaza las
  credenciales durante una *re*conexión (una credencial que caduca o se rota) **no está
  medido**, y este documento no lo fija.
