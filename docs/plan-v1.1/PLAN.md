# Plan v1.1 — flux como sustituto completo de API y webhooks internos

> **Estado:** propuesto · **Fecha:** 2026-11-26
> **Verificado contra:** nats-server 2.14.5 — ver [Apéndice A](#apéndice-a--evidencia)

---

## 0. Para el agente que ejecuta este plan

**Cómo se trabaja**

- **Una fase = una rama de fase + uno o varios PRs en borrador**, uno por frente de
  trabajo (spec e infraestructura, Node, Rust…), apilados sobre la rama de la fase. Los
  frentes de una misma fase **pueden ir en paralelo**. Las fases van en orden: no empieces
  una sin cerrar la anterior, porque cada una construye sobre los nombres y permisos de la
  previa.
- **Orden de lenguajes — decisión del dueño, 2026-11-26:** Node (referencia) → **Rust** →
  Go, Java, .NET y PHP → **Python al final**. Cada primitiva se implementa primero en Node
  y Rust.
- Antes de tocar nada, lee `AGENTS.md`, `specification/` entera y este fichero entero.
- **La spec manda sobre el código**, y **lo medido manda sobre la spec.** Si algo de este
  plan choca con lo que observas contra un NATS real, gana lo observado: corrige el plan
  en el mismo PR y explica por qué.
- No amplíes el alcance. Lo que no está en una fase, no entra en su PR.

**Las reglas del repo que este plan hereda**

1. Toda suposición sobre el broker va a `conformance/cases/*.json` con `spec`,
   `rationale`, `observed` (versión y fecha) y, si nace de un bug, `counterExample`.
   Una regla sin caso ejecutado es una hipótesis.
2. Todo lo que deba ser idéntico entre SDKs va a `conformance/harness/vectors.json` y se
   compara byte a byte con `conformance/cross-sdk.mjs`.
3. Las pruebas se ejecutan **en los dos sentidos**: lo correcto pasa y lo incorrecto
   falla. Una comprobación que solo se ha visto en verde no demuestra nada.
4. `llms-full.txt` y `schemas/bundle.json` son generados. Los esquemas publicados son
   inmutables.
5. Nada de identificadores de modelo en commits, PRs ni ficheros.

**Definición de hecho — toda fase, sin excepción**

```bash
node scripts/build-llms.mjs --check
node scripts/check-protocol-json.mjs
node scripts/bundle-schemas.mjs --check
node scripts/check-compat.mjs
node scripts/gen-acl.mjs examples/services.json --check
python scripts/check-workflow.py
node conformance/cross-sdk.mjs
(cd conformance && npm test)            # necesita NATS
# + los tests de cada SDK tocado, + los comandos de «Aceptación» de la fase
```

Además: tabla de SDKs del `README.md` al día, y la checklist de `AGENTS.md` §11.

**Entorno**

- El contenedor cloud **no tiene el daemon de Docker**. NATS se obtiene así (probado, ~1 min):
  `GOBIN=$PWD/bin go install github.com/nats-io/nats-server/v2@v2.14.5`
- `dotnet` no está instalado en el contenedor: el SDK de .NET se verifica en CI.

---

## 1. Objetivo

Que un desarrollador con varias webs, programas y servicios propios los conecte con flux
**en lugar de** con APIs y webhooks entre ellos. Tres propiedades, las tres obligatorias:

- **Completo.** Todo lo que hoy se resuelve con una API o un webhook interno tiene una
  primitiva flux. Sin huecos que obliguen a volver a HTTP.
- **Más ligero.** El dato llega solo cuando cambia. Nadie pregunta «¿hay algo nuevo?».
- **Seguro.** Lo que la spec promete sobre permisos está ejecutado contra un broker real.

**Criterio de éxito — medible**

1. Ninguna fila del mapa de §2 queda sin primitiva.
2. Una suite aplica los permisos generados a un NATS real y demuestra lo permitido **y**
   lo denegado.
3. La mejora de carga está medida y publicada en `bench/RESULTS.md`. Lo que no se haya
   medido no se afirma en el `README.md`.
4. Un ecosistema de ejemplo arranca con un comando y usa las tres primitivas.

---

## 2. Mapa de sustitución

Esto es lo que «completo» significa. Cada fila es algo que hoy se hace con HTTP.

| # | Hoy | En flux | Estado |
|---|---|---|---|
| 1 | Webhook: «te aviso de que pasó algo» | **Evento** | ✅ existe |
| 2 | Polling: `GET /cambios?desde=` | **Evento** | ✅ existe |
| 3 | `GET /clientes/123`: leer un dato de otro sistema | **Estado replicado** | ❌ Fase 2 |
| 4 | Carga inicial: `GET /clientes?page=` | **Estado replicado** | ❌ Fase 2 |
| 5 | `POST /accion` que necesita respuesta ya | **Petición/respuesta** | ✅ Fase 3: spec, esquemas, permisos, CLI y los SDKs de Node y Rust, con la capacidad `rpc` declarada |
| 6 | `GET /precio?…`: un cálculo, no un dato guardado | **Petición/respuesta** | ✅ Fase 3: ídem |
| 7 | `POST /accion` asíncrona (encolar trabajo) | **Evento** en el dominio de quien pide + evento de resultado, unidos por `correlationid` | ✅ existe — falta documentarlo (Fase 5) |
| 8 | Webhook entrante de un tercero (pasarela de pago…) | **Gateway**: HTTP → evento | ❌ Fase 4 |
| 9 | Webhook saliente a quien no puede conectarse | **Gateway**: evento → HTTP firmado | ❌ Fase 4 |
| 10 | Sistema sin conexión permanente (hosting compartido, cron, serverless) | **Gateway** HTTP | ❌ Fase 4 |
| 11 | Ficheros grandes | Claim-check (`01-envelope.md` §7) | ✅ existe |
| 12 | Tiempo real hacia el navegador | Fuera de alcance — §6 | declarado |

**La regla que evita recrear el problema.** Si lo que pides es *un dato que otro sistema
guarda*, es **estado**, no petición/respuesta. La petición/respuesta queda para órdenes
que necesitan respuesta inmediata y para cálculos. Usarla para leer datos es volver a
tener una API, con otro transporte.

---

## 3. Lo que está roto hoy

Verificado ejecutando, no leyendo. Reproducible con `node conformance/security.mjs`,
`node conformance/state-broker.mjs` y `node conformance/rpc-broker.mjs` (los experimentos ad-hoc de `evidencia/` ya son casos).

| # | Hallazgo | Evidencia |
|---|---|---|
| **H1** | **Con los permisos que genera `scripts/gen-acl.mjs`, un servicio no puede consumir nada.** No conceden nada sobre `$JS.API.*`, y JetStream se consume por ahí. El SDK falla también al publicar, porque antes consulta el stream. | A-1 |
| **H2** | **Con esos mismos permisos, un servicio lee dominios que no tiene concedidos.** `_INBOX.>` es común a todos y las entregas de JetStream viajan por el inbox. `facturacion-api` leyó un evento de `inventario`. | A-2 |
| **H3** | Ningún test aplica los permisos generados a un broker. CI solo valida el manifiesto (`--check`). | `.github/workflows/spec.yml` |
| **H4** | El SDK de Node no puede autenticarse con `.creds`: `credentials.creds` se pasa a una opción que el cliente ignora. Ningún SDK permite fijar una CA propia ni el prefijo del inbox. | `sdk-node/src/client.ts` (`connect`) |
| **H5** | La spec manda no meter datos personales en eventos y «pedirlos al dueño» (`06-security.md` §5.1). Eso devuelve las llamadas que flux quiere eliminar. | — |
| **H6** | No hay ninguna medición de rendimiento en el repo. | — |
| **H7** | Documentación desfasada. Incluye una regla dura ilegible: en `AGENTS.md` (regla 11) y en `01-envelope.md` §1.1 los dos ejemplos son `café`; se perdió el escape. | Fase 0 |

H1 y H2 juntos significan que **el modelo de permisos nunca se ha ejecutado**: tal como
se genera, o no funciona, o —si alguien lo «arregla» concediendo `$JS.API.>`— no protege.
Por eso la seguridad es la Fase 1 y no la última.

---

## 4. Decisiones de diseño — cerradas

### 4.1 Versión del protocolo

**1.1.0**, aditiva. Las siete decisiones fundacionales del `README.md` no se tocan. Estado
y petición/respuesta son **extensiones opcionales**, como la firma: un servicio que solo
use eventos sigue siendo conforme.

`00-protocol.md` §6 saca «request/reply» de «fuera de alcance» en la Fase 3.

### 4.2 Tres primitivas, un prefijo cada una

El prefijo es el mismo en el subject, en el `type` y en la ruta del esquema. Igual que
`dlq.` hoy: un espacio de nombres disjunto por construcción.

| | Evento (existe) | Estado (Fase 2) | Petición/respuesta (Fase 3) |
|---|---|---|---|
| **Qué es** | Un hecho que pasó | El valor actual de un agregado | Una orden o cálculo con respuesta |
| **Subject NATS** | `<dom>.<agr>.v<M>.<evento>` | `state.<dom>.<agr>.v<M>.<tenant>.<clave>` | `rpc.<dom>.<agr>.v<M>.<operacion>` |
| **Nombre de contrato** | el subject | `<dom>.<agr>.v<M>` | `<dom>.<agr>.v<M>.<operacion>` |
| **Stream** | `EVT_<DOM>` | `STATE_<DOM>` | ninguno — core NATS |
| **`type`** | `com.flux.<dom>.<agr>.<evento>.v<M>` | `com.flux.state.<dom>.<agr>.v<M>` | `com.flux.rpc.<dom>.<agr>.<op>.request.v<M>` / `.reply.v<M>` |
| **Esquema** | `schemas/<dom>/<agr>/<evento>/<semver>.json` | `schemas/state/<dom>/<agr>/<semver>.json` | `schemas/rpc/<dom>/<agr>/<op>/request/<semver>.json` y `…/reply/…` |
| **Quién escribe** | solo el dueño del dominio | solo el dueño | el dueño responde; llama quien tenga concesión |
| **Persistencia** | 30 d (según clasificación) | hasta que se borra | ninguna |
| **DLQ** | `dlq.<subject>` | `dlq.state.<dom>.<agr>.v<M>` | no aplica |

El sobre es **el mismo CloudEvent** en las tres. Así `tenantid`, `correlationid`,
`traceparent`, la clasificación, la validación L3 y la firma funcionan sin cambios.

### 4.3 Nombres de dominio reservados

`dlq`, `state`, `rpc`, `system`. Un dominio llamado así colisionaría con un espacio de
nombres del protocolo, **y en el broker** (`subjects overlap with an existing stream`, A-43).
**Hoy `dlq` no está reservado y debería**: se arregla en la Fase 2. **Hecho** en `02-naming.md` §1.3,
`protocol.json` (`naming.reservedDomains`) y `bundle-schemas.mjs`/`check-compat.mjs`; la API de los
SDKs responde con `RESERVED_DOMAIN`. Pendiente: `gen-acl.mjs` y `flux validate`.

### 4.4 Datos personales: la contradicción se resuelve con el estado

| | Evento | Estado |
|---|---|---|
| ¿Datos personales? | **No.** Solo referencias (`clienteId`). Regla 5 intacta. | **Sí**, clasificado `confidential` y con `x-pii` en el esquema. |
| ¿Se puede borrar? | No: es un log inmutable. | **Sí**: `state.delete` sustituye el valor por una lápida. |

El evento dice **qué pasó**. El estado lleva **el dato**. El consumidor ya no llama al
dueño: tiene el dato porque le llegó.

`restricted` (credenciales, salud, financiero) **no se admite en estado** en 1.1.

### 4.5 Capacidades por SDK

Los niveles L1–L3 no cambian. Cada SDK declara además qué extensiones implementa:
`signing`, `state`, `rpc`, `encryption`. La tabla del `README.md` gana esas columnas. Un
SDK no anuncia una capacidad hasta que pasa sus vectores cruzados.

### 4.6 Orden de implementación en los SDKs

Cada primitiva se implementa primero en **Node (referencia) y Rust**. Dos
implementaciones independientes antes de dar la spec por estable: el historial del repo
muestra que cada port destapó un fallo de la spec. Los otros cinco van en la Fase 6, en
este orden: Go, Java, .NET, PHP y Python al final.

---

## 5. Fases

### Fase 0 — Documentación al día

Pequeña. Un PR.

1. `AGENTS.md` (regla 11) y `specification/01-envelope.md` §1.1: el segundo ejemplo debe
   ser la forma escapada, barra invertida + `u00e9`. `CLAUDE.md` la tiene bien; cópiala.
   Comprobación: `grep -c 'caf\\u00e9' AGENTS.md specification/01-envelope.md` → `1` y `1`.
2. `README.md`, tabla «Estado de los SDKs»:
   - Una fila por SDK. Sobra la segunda de PHP (L2, 201).
   - Rust: L3 con la feature `validation` (`protocol.json` y `sdk-rust/README.md` lo dicen).
   - Borra la nota que dice que el transporte de PHP no está verificado:
     `sdk-php/README.md` dice que sí lo está.
   - «Los cinco primeros se compilan en CI» → los siete tienen job en `spec.yml`.
   - Recuentos de tests: ejecútalos o quítalos. No copies una cifra que no hayas visto.
3. `README.md`, árbol de estructura: falta `sdk-rust/`; sobran las etiquetas «fase 1/2».
4. Tamaños: `llms-full.txt` pesa ~110 KB (el README dice ~55, `AGENTS.md` ~100,
   `llms.txt` ~45); `protocol.json` ~28 KB (dice ~8); `AGENTS.md` ~15 KB (dice ~9).
5. `conformance/README.md`: el árbol lista 2 de los 5 casos y omite `run.mjs`,
   `cross-sdk.mjs` y `harness/`. El párrafo «el runner llega con el primer SDK» ya no es
   cierto.
6. `06-security.md` §4: la nota «queda en fase 4» contradice su propio §7.

**Aceptación:** la definición de hecho de §0.

#### Fase 0b — Huecos de CI y deuda de documentación

Los destapó la ejecución de la Fase 0 (PR #2). Verificados, no supuestos:

| # | Hueco | Dónde se cierra |
|---|---|---|
| 1 | El job de CI de Python instala solo `pytest cryptography`: los tests de `client` y de `validation` no corren en CI | `fase-0b-ci-docs` |
| 2 | El job de CI de Rust no usa `--all-features`: `validation` y `signing` no se prueban en CI y el README ya llama L3 a Rust | `fase-1-rust` |
| 3 | `sdk-php/README.md` se contradice (301 frente a 304 tests; «Sin verificar» frente a «verificado») | `fase-0b-ci-docs` |
| 4 | Etiquetas «fase 4» obsoletas en `01-envelope.md` y `06-security.md` §7; `verifiedAgainst` de los casos `cross-sdk-*` cita 3 y 4 SDKs, no 7 | `fase-0b-ci-docs` |
| 5 | `conformance/run.mjs` lleva las comprobaciones escritas en código; `cases/*.json` solo las documenta. Ningún runner ejecuta `nak-delay-ignored-with-backoff.json` | Fase 1.5: la suite de seguridad **debe** leer sus casos de datos y ejecutarlos, o no puede llamarse «el contrato, ejecutable» |

---

### Fase 1 — Seguridad que se ejecuta

**Objetivo:** que los permisos generados funcionen con los SDKs y confinen de verdad, y
que una suite lo demuestre en cada PR. Cierra H1–H4.

#### 1.1 Spec — `specification/06-security.md` §2 y §3

Reglas nuevas. Todas tienen evidencia en el Apéndice A.

- **Inbox privado.** Cada servicio usa `_INBOX.<servicio>.>` y solo puede suscribirse
  ahí. El SDK lo fija solo a partir del nombre de servicio; no es una opción. *(A-2, A-7)*
- **Un servicio no recibe ningún permiso de suscripción sobre subjects de dominio.** Los
  siete SDKs consumen por pull; lo que confina es `$JS.API`.
- **Permisos exactos por consumidor durable.** Por cada subject consumido, y solo esos:

  ```
  $JS.API.CONSUMER.CREATE.<STREAM>.<durable>.<subject>
  $JS.API.CONSUMER.INFO.<STREAM>.<durable>
  $JS.API.CONSUMER.MSG.NEXT.<STREAM>.<durable>
  $JS.ACK.<STREAM>.<durable>.>
  ```

  Más `$JS.API.INFO` y `$JS.API.STREAM.INFO.<STREAM>` de los streams propios y consumidos,
  **y de la DLQ de cada stream consumido**: `subscribe()` también consulta `DLQ_<DOM>`, y sin
  ese permiso intenta crearlo y falla. *(A-3, A-4, A-8b)*

  > **Corregido tras medir.** La versión original de este plan, y la candidata a mano de entonces,
  > no incluían `STREAM.INFO.DLQ_<DOM>`. Con la candidata, el SDK de Node **no** podía
  > suscribirse (`Permissions Violation for Publish to "$JS.API.STREAM.CREATE.DLQ_PEDIDOS"`).
- **El dueño lee su propia DLQ con un pull consumer**, no con una suscripción a
  `dlq.<dominio>.>`: un durable `<servicio>__dlq_<dominio>` sobre `DLQ_<DOM>`, con filtro
  `dlq.<dominio>.>` y los mismos permisos que cualquier durable, y ninguna suscripción. El plan no lo cubría
  (la v1 del generador le daba `sub: dlq.<dominio>.>`, que con pull consumers no sirve).
  Alternativa descartada: la suscripción core, que solo ve los muertos en vivo y reintroduce
  un permiso de suscripción fuera del inbox. *(A-8a)*

  > **Medido también en el SDK de Node** *(A-26, A-27)*: `subscribe()` comprueba que la DLQ
  > existe **al arrancar** (descubrirlo con el primer evento envenenado es el peor momento) y
  > sin el permiso lanza `PermissionDeniedError`; y cada permiso de la lista se probó
  > **quitándolo** (`sdk-node/test/integration/acl.test.ts`).

  Medido también en el SDK de Rust *(A-28)*:
  - `$JS.API.INFO` **no lo usa el SDK de Rust** (medido con un sniffer sobre el flujo completo).
    El cliente de Node sí lo emite con `jetstreamManager()` (A-3): confírmalo allí antes de
    quitarlo de la lista de Node.
  - `$JS.API.CONSUMER.CREATE.…` es **prescindible** si `flux provision` crea el consumidor:
    el SDK **pregunta primero** (`CONSUMER.INFO`) y solo crea si no existe. *(Antes intentaba
    crear primero: cada arranque dejaba una `Publish Violation` en el log del servidor aunque
    el SDK la absorbiera.)*
  - `$JS.API.CONSUMER.INFO.…` es **imprescindible**: lo primero que pregunta `subscribe()`; sin
    él falla con `PERMISSION_DENIED`. Lo usa además el sondeo de `flux_consumer_pending` (si hay
    métricas).
- **Nunca a un servicio:** `$JS.API.CONSUMER.DURABLE.CREATE.*` (el filtro va en el cuerpo
  y ninguna ACL lo ve), `$JS.API.STREAM.MSG.GET.*`, y crear, modificar, borrar o purgar
  streams. *(A-5, A-6)*
- **TLS obligatorio y credencial por servicio** (ya estaba): ahora los SDKs **DEBEN**
  aceptar una CA propia y credenciales nkey / `.creds`.
- **Streams y consumidores se aprovisionan fuera del SDK** en producción. Si el SDK
  intenta crear y el broker lo deniega, **DEBE** fallar con un error accionable
  (`NOT_PROVISIONED`), no con un timeout. *(A-8b)*

  > **Decidido tras medir: `CONSUMER.CREATE` NO se concede por defecto.** El plan original lo
  > incluía en los permisos de cada durable. No es imprescindible con un durable aprovisionado
  > (el SDK de Node, si le deniegan el `add`, cae a `CONSUMER.INFO`), y concederlo permite que
  > un durable borrado lo recree el propio servicio con `deliver_policy: all` —reentrega
  > silenciosa de hasta 30 días de eventos— o que un servicio comprometido cambie el `ack_wait`
  > o el `backoff` de su consumidor. `gen-acl.mjs --dev` lo concede, solo sobre el durable
  > propio y con su filtro exacto, para arrancar sin `flux provision`. Los SDKs hacen *info
  > antes de crear* (Fase 1.4 y 6).

  **Ojo: el broker no contesta a una petición
  denegada** (A-28): el SDK tiene que escuchar los `-ERR 'Permissions Violation…'` de la
  conexión y competirlos con la respuesta, o el síntoma es un timeout de 5–30 s. Falta
  además un segundo código, `PERMISSION_DENIED`, para cuando ni siquiera hay permiso de
  *consultar* el recurso (una ACL de la v1): `NOT_PROVISIONED` se reserva para «el recurso
  falta y no puedo crearlo». Los dos son PERMANENT.

Añade a `AGENTS.md` §8 dos trampas: «los permisos de subject no gobiernan JetStream» y
«`_INBOX.>` común = cualquiera lo lee todo».

#### 1.2 `scripts/gen-acl.mjs` v2

- `consumes` acepta subjects exactos, o un patrón acabado en `>` que se **expande contra
  `schemas/bundle.json`**. Un patrón que no encaja con ningún subject declarado es un
  error. Motivo: el nombre del durable es un único token y NATS no permite comodines
  dentro de un token; hay que conocer el subject exacto.
- Emite los permisos de 1.1. La forma objetivo se escribió a mano en
  `evidencia/candidata.conf`, con las dos diferencias de arriba
  (la DLQ de los streams consumidos y la DLQ propia). Tras la 1.5 la genera `gen-acl.mjs` y la ejecuta
  la suite; los usuarios de estado y de petición/respuesta son `acls.estado` de `state-broker.json` y `acls.rpc` de
  `rpc-semantics.json` (la carpeta `evidencia/` ya no existe; está en el historial de git).
- `--nkeys <mapa.json>`: sustituye cada `<NKEY_DE_*>` por la clave pública real. Rechaza una
  **semilla** (es un secreto), una clave repetida entre servicios (credencial compartida) y un
  servicio sin clave.
- Actualiza también la rama `--tenants` (Modelo B). Las claves de `--nkeys` son
  `<servicio>@<tenant>`: NATS rechaza la misma nkey en dos accounts (*Duplicate nkey*, A-8d).

**Interfaz fijada** (la suite de seguridad se construye sobre ella):

```
node scripts/gen-acl.mjs <services.json> [--bundle <bundle.json>] [--nkeys <mapa.json>]
                         [--check] [--tenants] [--json] [--dev]
```

- `--json` imprime un array con un elemento por servicio (por servicio y tenant con
  `--tenants`): `{ name, publish, subscribe, owns, consumes, durables }`, donde `consumes` ya
  está **expandido** a subjects exactos y `durables` es `[{ stream, durable, filter, kind }]`
  (`kind` ∈ `events | dlq | state | dlq-state`; los de estado llevan además `contract` y `tenant`). Con la
  Fase 2, cada elemento trae también `stateOwns` y `watches`.
- `--dev` añade `CONSUMER.CREATE` de cada durable propio (ver arriba). Sin él, ningún permiso
  de `CREATE`. Una lista de permisos **nunca** sale vacía: en NATS `allow: []` significa «sin
  restricción», no «nada» (medido).
- La salida por defecto es un bloque `accounts { … }` **incluible** con `include`; no define
  puerto, TLS ni JetStream de servidor. No genera el usuario de operación: quien aprovisiona lo
  añade (p. ej. insertándolo tras `users: [`).
- `--bundle` por defecto es el `schemas/bundle.json` **de este repositorio**, no el del
  directorio actual.
- Un patrón de `consumes` sin coincidencias, o un subject exacto inexistente, es un error con
  pista; también un comodín que no sea el `>` final y dos subjects que den el mismo durable.
- La lógica compartida con `flux provision` vive en `scripts/lib/manifest.mjs`;
  `protocol.json` → `security.acl` fija la lista **cerrada** de permisos concedibles y la de los
  denegables, y `check-protocol-json.mjs` comprueba que el generador la cumple.

[`scripts/verify-acl.mjs`](../../scripts/verify-acl.mjs) aplica lo generado a un nats-server
real y comprueba lo permitido y lo denegado, **la minimalidad de cada permiso** (quitando uno,
el ciclo del servicio se rompe) y que las sondas **detectan** una ACL rota (dos mutantes
sembrados) y la ACL v1 congelada.
- `examples/services.json`: cada subject consumido debe existir en `schemas/`. Añade los
  esquemas de ejemplo que falten.

#### 1.3 `flux provision <services.json> [--dry-run]` — `cli/`

Crea streams `EVT_`/`DLQ_` (`02-naming.md` §3.3) y los consumidores durables con la
configuración canónica (`03-delivery.md` §2). Idempotente. Informa de diferencias. **Nunca
borra.** Usa credenciales de operación, no de servicio.

Implementado como `flux provision <services.json> [--dry-run] [--replicas n] [--bundle …]
[--server …] [--creds …]`. Crea, además, el durable con el que cada dueño lee su DLQ. Sale con
`1` si algún recurso existe con otra configuración (se informa y no se toca) o dio error.
`--replicas` por defecto 1; producción, 3. Los nombres y la expansión de `consumes` los comparte
con `gen-acl.mjs` (`scripts/lib/manifest.mjs`); las configuraciones salen de `protocol.json`.

> **Corregido tras medir.** `--creds` de la CLI **no funcionaba**: se pasaba a una opción
> `creds` que el cliente NATS ignora, y el servidor respondía *Authorization Violation* (A-8e).
> Ahora se entrega con `credsAuthenticator`, para todos los comandos.

#### 1.4 SDKs — Node y Rust ahora; el resto en la Fase 6

Mientras un SDK no lo implemente, no es compatible con la configuración segura (usaría el
inbox `_INBOX.>` común y el broker se lo denegaría). La tabla de capacidades del
`README.md` lo debe decir.

| Cambio | Detalle |
|---|---|
| Prefijo de inbox | `_INBOX.<service>`, siempre. Opción del cliente NATS: `inboxPrefix` (Node; confirmado en `@nats-io/transport-node` 3.4.0 y comprobado que rige también las peticiones de la API de JetStream y las entregas del pull), `inbox_prefix` (Python), `CustomInboxPrefix` (Go), `inboxPrefix` (Java), `InboxPrefix` (.NET), `custom_inbox_prefix` (Rust). **PHP usa inboxes `_REQS.n`: verifica cómo se configura en `basis-company/nats`.** Nombres por confirmar en cada librería. |
| TLS | Opción `tls: { caFile, certFile?, keyFile? }` que pasa al cliente. |
| Credenciales | Node: cablear `.creds` y semilla nkey con los autenticadores del cliente (H4). Los demás ya aceptan `.creds`; añade nkey donde falte. **Hecho en Node:** `creds` es una **ruta** (como `CredsFile` en Go y Rust), más `credsContent`, `nkeySeed`, `token` y `user`+`pass`; un solo método, y todo lo mal formado lanza en `connect()`. |
| `NOT_PROVISIONED` | Si falta el stream o el consumidor y crear está denegado. **Node:** `NotProvisionedError`, PERMANENT. Una petición de la API denegada llega en ~1 ms como `RequestError` con `cause: PermissionViolationError` *(A-21)*: reconócela por la `cause`, no por el texto. |
| Primera conexión | **Añadido tras medir *(A-24)*.** Con `waitOnFirstConnect` el cliente NATS reintenta **cualquier** error sin límite: un certificado que no verifica deja `connect()` esperando para siempre, sin error. El SDK debe esperar a un broker caído y **fallar** ante lo que no se arregla esperando (TLS que no verifica, credenciales rechazadas, TLS pedido y no ofrecido). Node: `ConnectionRejectedError`. |
| Denegaciones asíncronas | **Añadido tras medir *(A-19, A-20)*.** `ack` y el pull son publicaciones sueltas: si se deniegan no hay excepción. Sin vigilarlas, un ack denegado reentrega para siempre y un pull denegado deja un consumidor inerte «sano». Node: `subscribe()` lanza si el pull se deniega; el ack solo puede avisar por `logger`. |
| `NOT_PROVISIONED` (Rust) | Si falta el stream o el consumidor y crear está denegado. Más `PERMISSION_DENIED` si ni consultar está permitido. En `async-nats` la denegación solo llega como `Event::ServerError` (A-28) |
| Conexión inicial (Rust) | **Rust:** `retry_on_initial_connect` de `async-nats` reintenta para siempre y sin distinguir causas, así que una credencial rechazada o un TLS que no encaja dejaban un servicio mudo hasta el primer timeout. `connect()` espera ahora al broker, pero devuelve al instante lo que reintentar no arregla. **Comprueba el mismo patrón en el resto de SDKs** (`waitOnFirstConnect` en Node) |

#### 1.5 Suite de seguridad — `conformance/security.mjs` + `conformance/cases/security-acl.json`

Como `run.mjs`: habla NATS directamente, sin SDK (salvo S10 y S11, que existen justo para lo
contrario). Pasos: genera claves nkey de prueba (`@nats-io/nkeys`, dependencia directa de
`conformance/`), genera la config con `gen-acl.mjs`, arranca un `nats-server` con TLS,
aprovisiona con `flux provision`, y ejecuta la matriz.

**Al revés que `run.mjs`: los casos son DATOS y el runner los ejecuta.**
[`conformance/cases/security-acl.json`](../../conformance/cases/security-acl.json) define el
vocabulario de operaciones y, por caso, `spec`, `rationale`, `observed` y `counterExample`;
[`conformance/security.mjs`](../../conformance/security.mjs) no sabe qué es S1. La matriz:

| Caso | Debe |
|---|---|
| S1 | Un servicio publica en su dominio y consume lo concedido, de extremo a extremo |
| S2 | No puede crear un consumidor con un filtro más amplio *(A-4)* |
| S3 | No puede usar `CONSUMER.DURABLE.CREATE` *(A-5)* |
| S4 | No puede leer un stream con `STREAM.MSG.GET` *(A-6)* |
| S5 | No puede pedir mensajes del consumidor de otro servicio *(A-8)* |
| S6 | No puede suscribirse a `_INBOX.>` ni al inbox de otro *(A-7)* |
| S7 | No puede publicar en un dominio ajeno ni en la `dlq.` de lo que no consume |
| S8 | Una conexión sin TLS o con credencial inválida es rechazada |
| S9 | **Regresión:** con la ACL antigua, congelada como fixture, S1 falla y la fuga de A-2 ocurre |
| S10 | El SDK de Node pasa su test de integración bajo esta configuración |
| S11 | El SDK de Rust pasa su test de integración bajo esta configuración |

> **Hecho, y corregido tras medir** (nats-server 2.14.5, 2026-11-26). Además de S1–S11, la suite
> lleva S12 (A-19, A-20: sin permiso de ack o de pull el fallo es silencioso), S13 (A-21: denegado,
> «no existe» y «no hay respuesta» se distinguen) y S14 (A-25: una lista vacía no deniega). Lo que
> la ejecución cambió respecto a lo escrito arriba:
>
> - **S8, texto plano.** La librería de NATS sube sola a TLS contra un servidor que lo exige
>   (`nats://` acaba en `UNABLE_TO_VERIFY_LEAF_SIGNATURE`, no en texto plano), así que no prueba
>   que una credencial en claro se rechace. Se habla el protocolo a mano por un socket: el
>   servidor cierra sin contestar en cuanto llegan bytes que no son un ClientHello.
> - **`flux provision` por TLS.** La CLI no tiene `--ca`: la CA de la PKI efímera le llega por
>   `NODE_EXTRA_CA_CERTS`. Un operador con una CA privada tendría que hacer lo mismo.
> - **S11 destapó que Rust no cumplía «info antes de crear», y ya está corregido.** §1.1 decide que
>   los SDKs preguntan por el consumidor (`CONSUMER.INFO`) antes de crearlo, y Node lo hacía (S10:
>   cero violaciones en el log del servidor). El SDK de Rust intentaba `CONSUMER.CREATE` primero:
>   bajo la ACL generada, que no lo concede, cada `subscribe()` dejaba **una `Publish Violation`**
>   en el log del servidor aunque el ciclo funcionase. Una violación de permiso es una señal de
>   alerta: una por arranque la vuelve ruido y tapa las reales. La alineación de Rust lo corrigió, y
>   S11 exige ahora `serverViolations: 0`, igual que S10.
> - **Los jobs de integración de Rust y PHP siguen contra un NATS abierto.** Pasarlos a la
>   configuración segura queda para la Fase 6, junto a la paridad de los SDKs.

Job nuevo `security` en `.github/workflows/spec.yml`, justo después de `acl-verify`, que se queda:
no es redundante (verifica el generador, `flux provision`, la minimalidad de cada permiso, `--dev` y
el Modelo B). Que los jobs de integración que ya levantan NATS (Rust, PHP) pasen a usar la
configuración segura queda pendiente (ver arriba).

`docker-compose.yml`: perfil `secure` con TLS y la ACL generada, para desarrollo local.
[`scripts/dev-secure.mjs`](../../scripts/dev-secure.mjs) genera en `.dev-secure/` (ignorado por git)
la CA, las nkeys, la ACL y la configuración del servidor que el perfil monta. Verificado arrancando
`nats-server` directamente con esa configuración y haciendo un ciclo con el SDK de Node; el perfil
de compose en sí no se ha podido ejecutar (el contenedor de desarrollo no tiene Docker).

**Aceptación**

```bash
FLUX_REQUIRE_BROKER=1 node conformance/security.mjs                  # S1–S20 en verde
node conformance/security.mjs --acl conformance/fixtures/acl-v1.conf # DEBE fallar en S1 y S6
```

Borra de `docs/plan-v1.1/evidencia/` lo que ya sea un caso (`acl-generada.mjs` y la
parte 3 de `diseno-candidato.mjs`). *(Hecho; y la Fase 3 se llevó lo que quedaba.)*

---

### Fase 2 — Estado replicado

**Objetivo:** «el dato llega solo». Sustituye `GET /recurso/123`, la carga inicial y el
polling de datos. Filas 3 y 4 del mapa. Cierra H5.

Documento nuevo: [`specification/10-state.md`](../../specification/10-state.md), **normativo**. Lo que
sigue es el plan tal como quedó **tras medir y escribir la spec**: la fase se hizo en un frente de
spec e infraestructura de esquemas, y los de SDKs, permisos y CLI los implementan sobre ese
contrato. Donde esto y la spec discrepen, manda la spec.

> **Corregido tras medir.** Lo que la ejecución contra nats-server 2.14.5 (Apéndice A, A-31 … A-50)
> cambió respecto al plan original, y por qué:
>
> - **El conflicto de secuencia tiene DOS códigos, no uno.** El plan decía «wrong last sequence»
>   (10071). En un cluster de 3 nodos, una carrera da **10164** y sin número; el 10071 solo sale
>   sin carrera. Un SDK que reconozca solo el 10071 pasa todas las pruebas contra un nodo y, en
>   producción, no reintenta. *(A-33, A-49; el mutante `only-10071` solo lo detecta el caso de
>   cluster.)*
> - **El chequeo de secuencia va ANTES que el de duplicados.** Un reenvío con el mismo
>   `Nats-Msg-Id` y la `S` vieja da el error de secuencia, no `duplicate`: `duplicate_window` no
>   protege a `put`, y un acuse perdido convertiría una escritura buena en `stale`. Se añade el
>   **paso 1b** (reconocer la propia escritura por el `id`, que el broker conserva en las
>   cabeceras) y la regla de **mismo `id` y mismos bytes en todos los intentos**. *(A-32, A-33)*
> - **`STREAM.INFO` con `subjects_filter` lista todas las claves y todos los tenants.** Se **deja de
>   conceder `STREAM.INFO.STATE_<DOM>` a los observadores** y el SDK no lo usa: `watch` y `get`
>   funcionan sin él (`CONSUMER.INFO` distingue stream y consumidor ausentes). Eso obliga a una
>   excepción acotada a «`DIRECT.GET` nunca» de [06-security.md §3.5](../../specification/06-security.md): la forma **por subject** de
>   un contrato y un tenant; la forma de cuerpo sigue denegada, y el broker rechaza un cuerpo en la
>   forma por subject (408). *(A-38, A-39, A-48)*
> - **El broker no valida las claves**: acepta `*`, `a.b` (dos tokens: la entrada queda fuera de
>   todo filtro) y 2000 caracteres. La validación es del SDK, con coincidencia **completa** (en Python
>   y PHP el `$` acepta un `\n` final). La clave no puede empezar por `_` (reservado). *(A-41)*
> - **El tenant de estado** tiene un máximo de 64 caracteres (los nombres de consumidor admiten 255,
>   A-42) y **no tiene valor por defecto**: ni `system` implícito.
> - **La entrada lleva `tenantId`** además de `{ key, deleted, data, aggregateVersion, revision }`: un
>   `watch` sin tenant recibe `cli-1` de varios y la clave sola mezclaría los tenants en la copia local.
> - **`onSynced`** se define con precisión (§2.4): `num_pending` solo no basta.
> - **Dominios reservados**: también `system` (el plan lo daba por reservado solo en §4.3), y la API
>   rechaza con `RESERVED_DOMAIN`, no con «subject inválido». *(A-43)*
> - **`DLQ_<DOM>` captura `dlq.state.<dom>.>` solo si el dominio tiene estado**: 1.1 sigue siendo
>   aditiva. *(A-44)*

#### 2.1 Modelo

- **Stream** `STATE_<DOMINIO>`, subjects `state.<dominio>.>`, **un valor por clave**:

  ```
  max_msgs_per_subject: 1     # un valor por clave: el stream ES el estado actual
  allow_direct:         true  # lecturas puntuales sin consumidor
  max_age:              0     # sin caducidad: el estado vive hasta que se borra
  discard:              old   # NO `new`: con discard_new_per_subject sería un create-only (A-46)
  duplicate_window:     2m    # no interviene en las escrituras: el chequeo de secuencia va antes
  replicas:             3 (producción) / 1 (SDK en desarrollo)
  ```

  *(A-31, A-32, A-46, A-49)*. `flux doctor` audita las cuatro líneas que, mal puestas, no dan error.
- **Subject** `state.<dominio>.<agregado>.v<major>.<tenant>.<clave>` — 6 tokens fijos.
  - El tenant va en el subject para que **el broker** filtre y confine *(A-38)*. Con el tenant
    solo en el sobre, dos tenants con el mismo id de agregado se pisarían en silencio.
  - `tenant`: `^[a-z0-9]+(-[a-z0-9]+)*$`, **64 caracteres como máximo**. Si no,
    `INVALID_TENANT_FOR_STATE`. Sin valor por defecto.
  - `clave`: `^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$` (**no empieza por `_`**). Si no, `INVALID_STATE_KEY`.
    Sin codificación automática, con coincidencia completa *(A-41)*.
- **Sobre:** un CloudEvent normal. `subject` (el atributo) = la clave y `tenantid` = el token de
  tenant del subject de NATS: si discrepan, POISON `STATE_SUBJECT_MISMATCH`.
  `dataclassification` ∈ `public | internal | confidential`.
- **`data` DEBE incluir `aggregateVersion`** (entero ≥ 1 y ≤ 2^53 − 1). El esquema lo declara
  `required`; `bundle-schemas.mjs` y `check-compat.mjs` rechazan un esquema de estado que no lo
  haga. **Hecho.**

#### 2.2 Escribir — solo el dueño

`put` es condicional. Sin esto, dos instancias del dueño pueden dejar un valor viejo como
«actual», y un consumidor nuevo lo recibiría como verdad.

```
0. Validar sin red y construir el evento UNA vez (mismo id y bytes en todos los intentos).
1. Leer el último mensaje de la clave (direct get) → secuencia S, versión V. Sin valor: S = 0.
1b. Si el id leído es el de ESTE put → ya se aplicó (acuse perdido): resultado «ok».
2. Si nueva.aggregateVersion <= V → no escribir. Resultado `stale`. No es un error.
3. Publicar por JetStream con  Nats-Expected-Last-Subject-Sequence: S   y   Nats-Msg-Id: <id>.
4. Error 10071 o 10164 («wrong last sequence») → volver a 1. Máximo 3 intentos: STATE_CONFLICT.
```

*(A-32, A-33, A-49)*. El SDK **PUEDE** recordar en memoria la última secuencia de cada clave que él
mismo escribió, para ahorrarse el paso 1. Un `publish` de **core** a un subject de estado
sobrescribe **sin chequeo**: siempre por JetStream *(A-45)*. Resultado:
`{ applied, outcome: "ok" | "stale", revision }`. Detalle y porqués: `10-state.md` §3.

#### 2.3 Borrar

`delete` publica una **lápida** en el mismo subject con **el mismo algoritmo**: un CloudEvent con
`type: com.flux.state.<dom>.<agr>.deleted.v<M>`, `data: { "aggregateVersion": n }`,
`dataclassification: internal` y `dataschema` fijo
`https://schemas.internal/system/state/eliminado/1.0.0.json`. Al entrar, el valor anterior
sale del stream *(A-34)*.

- La lápida lleva versión porque `put` la lee para decidir si una escritura es `stale`.
- **Una clave borrada se recrea con una versión estrictamente mayor que la de la lápida** *(A-34)*.
  La trampa: un dueño que borra su fila y la recrea con `aggregateVersion: 1` recibe `stale` y la
  clave sigue borrada, sin error.
- Borrar una clave que nunca existió escribe la lápida. `get` de una lápida devuelve `null`.
- La lápida es permanente en 1.1. Compactarlas queda fuera — §6.
- Un consumidor **DEBE** borrar o anonimizar su copia local al recibir una lápida. Es lo
  que hace real el derecho de supresión aguas abajo.

#### 2.4 Leer

- **`watch`** — foto completa y después los cambios, por el mismo canal:
  - durable `<servicio>__state_<dom>_<agr>_v<M>`, con sufijo `__<tenant>` si filtra (los guiones del
    tenant pasan a `_`): **un durable compartido reparte los mensajes** entre quienes lo usan
    *(A-47)*;
  - `deliver_policy: last_per_subject`; el resto, la config canónica de `03-delivery.md` §2;
  - filtro `state.<dom>.<agr>.v<M>.<tenant>.*` (o `*.*` sin tenant; `tenantIsolation: "strict"`
    lo prohíbe). Con tenant en `connect()`, **siempre** filtra, también si es `system`.

  *(A-35)*. Un consumidor que estuvo caído recibe **solo el último valor** de cada clave que
  cambió, no los intermedios; un valor reemplazado mientras estaba en vuelo **no se reentrega**
  *(A-36)*. La recuperación es borrar y recrear el durable *(A-37)*.
- **`get`** — una clave, pedida al broker por subject:
  `$JS.API.DIRECT.GET.STATE_<DOM>.<subject>`. Clave inexistente → `404`; stream inexistente o sin
  `allow_direct` → **sin respuesta** (se ven igual). *(A-32)*
- La entrada que recibe el handler: `{ key, tenantId, deleted, data, aggregateVersion, revision }`,
  donde `revision` es la secuencia del stream y `data` es `null` si `deleted`.
- `onSynced`: se invoca **una vez por `watch`**. Si al abrir el consumidor no tiene nada pendiente
  (`num_pending` y `num_ack_pending` a 0: el stream está vacío), **de inmediato**, antes de
  entregar nada. Si no, cuando llega una entrega con `pending == 0` en sus metadatos **y** todos los
  handlers lanzados hasta ahí han terminado. Las escrituras durante la sincronización llegan en la
  misma foto (lo reescrito, una vez y con su valor más reciente) y retrasan `onSynced`.
  *(A-35)*

#### 2.5 Errores y DLQ

- Misma taxonomía que los eventos (`04-errors.md`), con los **siete códigos de estado** de §6 de ese
  documento: `INVALID_STATE_CONTRACT`, `INVALID_TENANT_FOR_STATE`, `INVALID_STATE_KEY`,
  `MISSING_AGGREGATE_VERSION`, `RESERVED_DOMAIN` (PERMANENT), `STATE_SUBJECT_MISMATCH` (POISON) y
  `STATE_CONFLICT` (RETRYABLE). *(Nacieron seis: el séptimo cierra el hueco de un contrato mal formado,
  que Node lanzaba sin código y Rust como `InvalidSubject`.)*
- Subject de DLQ: `dlq.state.<dom>.<agr>.v<M>` — sin tenant ni clave, para que no se multiplique. El
  stream `DLQ_<DOM>` de un dominio **con estado** captura `dlq.<dom>.>` **y** `dlq.state.<dom>.>`;
  uno sin estado no cambia. El dueño lee la DLQ de estado con `<servicio>__dlq_state_<dom>`.
- **El evento de DLQ de estado no lleva el dato**: `data` se sustituye por
  `{ "key": "…", "revision": n }`. Si no, un dato personal borrado seguiría 90 días en la DLQ. Por lo
  mismo: `dlqerror` no cita valores, un mensaje ilegible no se copia, y la firma original no se
  conserva (firma un `data` que ya no está).
- **El estado no se reproduce desde la DLQ.** Republicar un valor viejo pisaría uno nuevo.
  `flux dlq replay` **DEBE** rechazar `dlq.state.>`. La recuperación es `flux state resync`.

#### 2.6 API de referencia (Node)

```ts
await bus.state.put("clientes.cliente.v1", "cli-1",
  { clienteId: "cli-1", nombre: "Ana", email: "ana@example.com", aggregateVersion: 7 },
  { classification: "confidential" });        // → { applied: true, outcome: "ok", revision }

await bus.state.delete("clientes.cliente.v1", "cli-1", { aggregateVersion: 8 });

const actual = await bus.state.get("clientes.cliente.v1", "cli-1");   // entrada | null

await bus.state.watch("clientes.cliente.v1", async (entrada, ctx) => {
  if (entrada.deleted) return borrarLocal(entrada.tenantId, entrada.key);
  await guardarLocal(entrada);        // UPDATE … WHERE aggregate_version < $n
}, { onSynced: () => listo() });
```

`publish()` **DEBE** rechazar los dominios reservados `dlq`, `state`, `rpc` y `system` con
`RESERVED_DOMAIN`. Sin `classification`, `put` usa `confidential`; `restricted` se rechaza.

#### 2.7 Entregables

| Dónde | Qué | Estado |
|---|---|---|
| `specification/10-state.md` | Todo lo anterior, con el porqué de cada regla | **Hecho** |
| `specification/06-security.md` §5.1 | Reescribir según §4.4 de este plan | **Hecho** (§2, §3, §4 y §7: de la fase 1) |
| `specification/02-naming.md` | Nombres reservados; stream `STATE_`; durable de estado | **Hecho** |
| `specification/04-errors.md` §6 | Los siete códigos de estado | **Hecho** (el séptimo, `INVALID_STATE_CONTRACT`, en la corrección de la Fase 2) |
| `specification/08-observability.md` | `flux_state_writes_total{contract,outcome}` con `outcome = ok \| stale \| conflict \| invalid_schema`. Las métricas de consumo existentes se reutilizan con `subject="state.<contrato>"` y el `consumer` **sin el sufijo de tenant**. **Nunca** la clave ni el tenant como etiqueta | **Hecho** |
| `protocol.json` | `version: "1.1.0"`; bloque `state`; `errors.codes`; definición de la capacidad `state` (sin ningún SDK que la declare); `security.piiInPayload` por primitiva | **Hecho** |
| `scripts/check-protocol-json.mjs` | Casos que deben pasar y fallar para cada patrón nuevo, invariantes de estado y 56 mutaciones | **Hecho** |
| `scripts/bundle-schemas.mjs`, `check-compat.mjs` | Recorrer `schemas/state/`; índice `state` en el bundle; error con pista si falta `aggregateVersion` | **Hecho** (reglas en `scripts/schema-rules.mjs`) |
| `schemas/state/clientes/cliente/1.0.0.json`, `schemas/system/state/eliminado/1.0.0.json` | Esquema de ejemplo con `x-pii`, y la lápida | **Hecho** |
| `conformance/cases/` | `state-broker.json` (A-31 … A-49), `state-semantics.json` (A-50) y `cross-sdk-state-envelope.json`; los ejecuta `conformance/state-broker.mjs` | **Hecho** |
| `scripts/gen-acl.mjs` | Clave `watches`. Dueño: publica en `state.<dom>.>` y `DIRECT.GET` de su dominio. Observador: `CONSUMER.INFO`, `MSG.NEXT` y `ACK` de su durable, `DIRECT.GET` acotado a su tenant, `dlq.state.<contrato>` y `STREAM.INFO.DLQ_<DOM>`; **sin** `STREAM.INFO.STATE_<DOM>`. Patrones en `protocol.json` → `state.acl` | **Hecho** (`fase-2-acl`): `watches` es `"clientes.cliente.v1"` (todos los tenants) o `{ contract, tenants }` (confinado; un durable y un `DIRECT.GET` por tenant). El dueño tampoco recibe `STREAM.INFO.STATE_<DOM>` (el SDK no lo usa): `state.acl` y la spec ya lo dicen igual. Rechaza dominios reservados, `tenants: []`, claves desconocidas y observar el propio dominio. `06-security.md` §3.8 |
| `cli/` | `flux state ls \| get \| resync`; `provision` crea `STATE_` y amplía `DLQ_<DOM>`; `doctor` audita su config; `dlq replay` rechaza `dlq.state.>`; `tail` entiende `state.` | `provision`: **hecho** (`fase-2-acl`: `STATE_<DOM>`, durables `last_per_subject`, la DLQ de estado y la ampliación de `DLQ_<DOM>`, que es lo único que cambia en un recurso existente). Lo demás, pendiente (agente de CLI) |
| `sdk-node/`, `sdk-rust/` | La API de 2.6, con tests contra NATS real y los escenarios de `state-semantics.json` | Pendiente |
| `conformance/harness/` | Operaciones `state-build`, `state-tombstone`, `state-subject`, `state-dlq`, con los vectores de `cross-sdk-state-envelope.json` | **Hecho** (`fase-2-arnes`): arneses de Node (referencia) y Rust; `stateVectors` en `vectors.json`; el runner solo las ejecuta en quien declara `state` (los demás, «N/A: no declara state») y exige que quien la declara las implemente; mutaciones (`--mutant`) en CI. Los vectores dan los mismos bytes en Node y Rust; las divergencias que se encontraron **fuera** de los vectores están en `conformance/harness/README.md` → «Ajustes» (decididas, con vector: A-121 a A-129) y «Lo que no se admite» (de lenguaje) |
| `conformance/security.mjs` | Otro servicio no escribe estado ajeno; un tenant no lee el de otro. Los casos de datos de `state-broker.json` (`acls.estado`) ya lo miden contra una ACL a mano | **Hecho** (`fase-2-acl`): S15 (ciclo de extremo a extremo), S16 (solo el dueño escribe), S17 (un tenant no lee el de otro), S18 (el stream de estado), S19 (la DLQ de estado) y S20 (minimalidad); más la sección de estado de `verify-acl.mjs` |

**Aceptación:** la definición de hecho, más un test de extremo a extremo: el dueño escribe
100 claves, un observador nuevo las recibe todas y recibe `onSynced`, se borra una, el observador
recibe la lápida, y `get` de esa clave devuelve `null`.

---

### Fase 3 — Petición/respuesta

**Objetivo:** órdenes y cálculos con respuesta inmediata, sin HTTP. Filas 5 y 6.

Documento nuevo: [`specification/11-request-reply.md`](../../specification/11-request-reply.md), **normativo**. Lo que
sigue es el plan tal como quedó **tras medir y escribir la spec**: la fase se hizo, como la 2, en un frente de spec,
herramientas de esquemas y casos medidos, y los de SDKs (Node y Rust), permisos y CLI implementan sobre ese contrato. Donde
esto y la spec discrepen, manda la spec.

> **Corregido tras medir.** Lo que la ejecución contra nats-server 2.14.5 (Apéndice A, A-56 … A-76) cambió respecto al
> plan original, y por qué:
>
> - **El dueño se suscribe al subject EXACTO de cada operación, no a `rpc.<dominio>.>`.** El plan decía lo segundo. El
>   *permiso* sigue siendo `rpc.<dominio>.>`, pero con la suscripción ancha una operación que el servicio no atiende
>   recibe interés y quien llama espera un timeout en vez de `no responders` en 1 ms. *(A-64)*
> - **El `no responders` no llega solo.** Exige `headers` y `no_responders` en CONNECT; sin ellos, silencio. Un SDK nuevo cuya
>   librería no lo active convierte `RPC_UNAVAILABLE` en un timeout. *(A-57)*
> - **La trampa A-18 es una carrera, no un fallo constante.** El acuse del stream gana casi siempre (394 de 400), no
>   siempre: el síntoma es intermitente. Y los filtros más anchos (`>`, `*.>`, `*.*.*.*.*`) solo se pueden crear sin
>   acuse: no contestan, pero convierten `no responders` en un timeout y persisten la petición. `flux doctor` compara
>   contra `rpc.*.*.*.*`, la forma de toda operación. *(A-67, A-69)*
> - **`allow_responses: true` admite UNA respuesta y NO caduca.** El plan lo daba por suficiente; se recomienda
>   `{ max: 1, expires: 30s }`. *(A-68)*
> - **Una petición denegada falla rápido con `@nats-io/*` y NO con `async-nats`** (timeout; el `-ERR` solo se ve en el
>   evento de la conexión): el SDK de Rust tiene que competirlo con la respuesta. *(A-66, A-72)*
> - **Una respuesta que no cabe falla en silencio**: la librería lanza en quien responde y quien llama ve un timeout. El que
>   responde comprueba el tamaño y contesta con un error. *(A-65)*
> - **`RPC_TIMEOUT` es ambiguo por cuatro vías**: responder lento (A-61), responder que muere (A-62), instancia colgada
>   (A-63) y la ventana de un cluster al irse el último (A-70). Por eso el que responde deduplica por `id`.
> - **Los códigos son seis, no cuatro**: a los del plan (`RPC_UNAVAILABLE`, `RPC_TIMEOUT`, `STALE_REQUEST`, y `INVALID_SCHEMA`,
>   que ya existía) se añaden `RPC_INVALID_REPLY`, `RPC_MESSAGE_TOO_LARGE` e `INVALID_RPC_CALL`.
> - **El error binario**: `class` es `retryable` o `permanent`; `poison` no viaja. Un error desconocido del handler se responde
>   como `permanent`.
> - **La compatibilidad se invierte para la petición**: añadir un valor a un enum de una petición no exige
>   `x-extensible-enum` (el lector es el dueño); el orden de despliegue es primero quien responde.

#### 3.1 Modelo

- **Subject** `rpc.<dominio>.<agregado>.v<major>.<operacion>`. La operación va en
  **infinitivo**, `kebab-case`: `obtener`, `crear`, `calcular-precio`.
- **Core NATS**, no JetStream. Una petición no se persiste: si nadie responde, quien
  llama lo sabe al instante *(A-15)*.
- **Ningún stream DEBE capturar `rpc.>`.** Si uno lo hace, quien llama recibe el acuse de
  JetStream como si fuera la respuesta *(A-18)*. `flux doctor` lo comprueba.
- **Solo el dueño responde**: su permiso es `rpc.<dominio>.>` pero **se suscribe al subject exacto de cada operación** que
  atiende, con *queue group* = su nombre de servicio. Así varias instancias se reparten las peticiones *(A-58, A-64)*.
- **Sobre:** petición y respuesta son CloudEvents. La respuesta hereda `correlationid` y
  `tenantid`; su `causationid` es el `id` de la petición.

#### 3.2 Errores

La respuesta de error es un CloudEvent `type: com.flux.rpc.error.v1` con
`data: { class, code, message, retryAfterMs? }`, donde `class` es la taxonomía de
`04-errors.md`. El SDK de quien llama lo convierte en `RetryableError` o `PermanentError`.
Así, un handler de eventos que llama a una operación hereda la clasificación sin hacer nada.

| Situación | Código | Clase |
|---|---|---|
| Nadie escucha | `RPC_UNAVAILABLE` | RETRYABLE — inmediato |
| No llega respuesta a tiempo | `RPC_TIMEOUT` | RETRYABLE — **ambiguo** |
| La petición no cumple su esquema | `INVALID_SCHEMA` | PERMANENT |
| Petición firmada fuera de la ventana | `STALE_REQUEST` | PERMANENT |
| Lo que llega no es la respuesta a esta petición (p. ej. el acuse de un stream) | `RPC_INVALID_REPLY` | PERMANENT |
| El mensaje no cabe en `max_payload` | `RPC_MESSAGE_TOO_LARGE` | PERMANENT |
| Operación mal formada, `timeoutMs` fuera de rango, `data` que no es un objeto | `INVALID_RPC_CALL` | PERMANENT |

La lista es **cerrada** y está en [04-errors.md §7](../../specification/04-errors.md).

Timeout por defecto **5 s**, máximo **25 s**: por debajo del `ack_wait`, para que una
llamada hecha desde un handler no provoque su reentrega.

#### 3.3 Reglas

- **Idempotencia.** Una orden puede llegar dos veces. El handler **DEBE** deduplicar por
  el `id` de la petición. Si el SDK reintenta, **reutiliza el mismo `id`**.
- **Tamaño.** 1 MiB en cada sentido (o el `max_payload` del broker, si es menor). Más: claim-check, o paginar con un cursor
  en `data`. Una respuesta que no cabe se contesta con `RPC_MESSAGE_TOO_LARGE`: de otro modo quien llama solo vería un timeout *(A-65)*.
- **No es para leer datos guardados.** Eso es estado — §2.

#### 3.4 Seguridad

- Quien llama: publicación sobre el subject **exacto** de cada operación concedida. Clave
  `calls` en el manifiesto *(A-17)*.
- El dueño: suscripción a `rpc.<dominio>.>` y `allow_responses`. No necesita permiso de publicación sobre ningún inbox *(A-16)*.
  Medido: `true` admite **una** respuesta y **no caduca**; se recomienda `{ max: 1, expires: 30s }` *(A-68)*. Un dueño sin permiso de
  suscripción parece un servicio caído (`no responders`): `respond()` falla al arrancar con `PERMISSION_DENIED` *(A-73)*.
- **Sin el inbox privado de la Fase 1, cualquiera leería las respuestas ajenas.**
- Con firma en modo `require`: el dueño rechaza peticiones cuyo `time` se aleje más de
  300 s. La firma por sí sola no impide reenviar una petición capturada. La respuesta va
  firmada por el dueño.

#### 3.5 API de referencia (Node)

```ts
const cliente = await bus.request("clientes.cliente.v1.calcular-descuento",
  { clienteId: "cli-1", totalCents: 9990 }, { timeoutMs: 2000 });

await bus.respond("clientes.cliente.v1.calcular-descuento", async (peticion, ctx) => {
  return { descuentoCents: 500 };            // lanzar PermanentError / RetryableError para fallar
});
```

#### 3.6 Entregables

| Dónde | Qué | Estado |
|---|---|---|
| `specification/11-request-reply.md` | Todo lo anterior, con el porqué y lo medido | **Hecho** |
| `specification/00-protocol.md` §5, §6 | La capacidad `rpc`; quitar «request/reply» de fuera de alcance | **Hecho** |
| `specification/02-naming.md`, `04-errors.md` §7, `05-compatibility.md` §6 | El subject y que no hay stream; los seis códigos; la dirección invertida | **Hecho** |
| `specification/08-observability.md` §2.5 | `flux_rpc_client_requests_total{operation,outcome}`, `flux_rpc_server_requests_total{operation,outcome}`, `flux_rpc_duration_seconds{operation,role}`, en su bloque (las siete siguen siendo siete) | **Hecho** |
| `protocol.json`, `check-protocol-json.mjs` | Bloque `rpc`; `errors.codes`; la capacidad `rpc`; quitar de `outOfScopeV1`; 54 patrones y 78 mutaciones | **Hecho**. La capacidad la **declaran Node y Rust** (`fase-3-cruzado`: `capabilities.sdks`, con su evidencia, y la columna del README); `check-sdk-codes.mjs` comprueba sus seis códigos y su evidencia, con 89 mutaciones |
| `scripts/bundle-schemas.mjs`, `check-compat.mjs`, `schema-rules.mjs` | `schemas/rpc/`; índice `rpc`; pares; la dirección invertida (`scripts/test-schema-tools.mjs` las prueba en negativo) | **Hecho** |
| `schemas/rpc/clientes/cliente/{obtener,calcular-descuento}/…`, `schemas/system/rpc/error/1.0.0.json` | Esquemas de ejemplo, con `x-pii` donde toca, y el error | **Hecho** |
| `conformance/cases/rpc-semantics.json`, `cross-sdk-rpc-envelope.json`; `conformance/rpc-broker.mjs` | A-56 … A-76 como casos con `observed`, cuatro mutantes, y los ejemplos byte a byte | **Hecho** |
| `scripts/gen-acl.mjs` | Claves de llamada y de servicio; `allow_responses` para el dueño | **Hecho** (`fase-3-acl`): `calls` y `serves`, con `allow_responses: { max: 1, expires: 30s }` para el dueño ([06-security.md §3.9](../../specification/06-security.md#39-peticiónrespuesta-calls-serves-y-sus-permisos)), y `verify-acl.mjs` ejecuta lo que genera |
| `cli/` | `doctor`: ningún stream captura `rpc.*.*.*.*` (algoritmo en `protocol.json` → `rpc.doctor`). `flux call <operacion> --data '{…}'` para depurar | **Hecho** (`fase-3-cli`): `flux doctor` y `flux call`, y `flux provision` no crea ningún stream que se solape (A-110 a A-116) |
| `sdk-node/`, `sdk-rust/` | `request` y `respond` | **Hecho** (`fase-3-node`, `fase-3-rust`): `bus.request` / `bus.respond` y `Bus::request` / `Bus::respond`, los seis códigos, las tres métricas, y el ciclo de aceptación contra un `nats-server` real con los permisos de `gen-acl.mjs` (A-79 a A-95) |
| `conformance/harness/` | Operaciones `rpc-request`, `rpc-reply`, `rpc-error`, `rpc-operation`, `rpc-timeout`, con los vectores de `cross-sdk-rpc-envelope.json` | **Hecho** (`fase-3-cruzado`): los arneses de Node (referencia) y Rust las implementan; `rpcVectors` en `vectors.json` (100: los 4 sobres de §3.5 con su SHA-256 y su longitud, los 20 de operación y los 14 de timeout del caso, y 62 más); el runner solo las ejecuta en quien declara `rpc` (los demás, «N/A: no declara rpc»), exige que quien la declara las implemente y **aborta** si la spec, el caso, los vectores y `protocol.json` dejan de coincidir; siete mutantes propios (`--mutant`) y `--exigir` (A-130 a A-135) |
| `conformance/security.mjs` | Llamada no concedida denegada; respuesta ajena no legible | **Hecho** (`fase-3-acl`): S21 a S29, con clientes `@nats-io/*` en bruto y los permisos que genera `gen-acl.mjs` (A-100 a A-109) |

**Aceptación:** la definición de hecho, más: una operación atendida por dos instancias
reparte las peticiones; al parar ambas, quien llama recibe `RPC_UNAVAILABLE` en menos de
100 ms.

`docs/plan-v1.1/evidencia/` **ya no existe**: lo que quedaba (A-15 … A-18) es ahora `rpc-semantics.json`.

---

### Fase 4 — Gateway de borde

**Objetivo:** que lo que **no puede** mantener una conexión NATS siga dentro del
ecosistema. Filas 8, 9 y 10. HTTP queda solo en el borde; dentro, nada lo usa.

Paquete nuevo `gateway/`, en Node, sobre `sdk-node`. Sin framework web: `node:http`.

#### 4.1 Modelo

**El gateway aloja servicios; no los suplanta.** Cada cliente de borde es un servicio
flux normal del manifiesto, con sus credenciales y sus permisos, cuya conexión NATS vive
dentro del gateway. Así `source`, los durables y la ACL son los suyos, y el gateway no
necesita ningún permiso especial. En el manifiesto: `"via": "gateway"`.

#### 4.2 Entrada — HTTP → flux

| Ruta | Hace |
|---|---|
| `POST /v1/events/{subject}` | Publica. Cuerpo = `data`. Responde `202 { id }` |
| `PUT` · `DELETE` · `GET /v1/state/{contrato}/{clave}` | Estado |
| `POST /v1/rpc/{operacion}` | Petición/respuesta |
| `POST /v1/hooks/{nombre}` | Webhook de un tercero → evento |

- Autenticación: `Authorization: Bearer <token>`. El gateway guarda solo el SHA-256 del
  token y compara en tiempo constante.
- Webhooks de terceros: verificación HMAC-SHA256 configurable (cabecera, secreto por
  variable de entorno, tolerancia de tiempo).
- **Duplicados de terceros — `id` determinista.** Un proveedor reenvía el mismo aviso
  durante horas. Si cada reenvío recibe un `id` nuevo, ningún consumidor puede
  deduplicarlo. Regla nueva en `01-envelope.md` §2.6: para un hecho importado, el `id` es
  un UUIDv7 con los milisegundos del hecho externo y los 74 bits restantes tomados de
  `SHA-256(<source> "|" <clave externa>)`. Es un UUIDv7 válido y es siempre el mismo. API:
  `publish(…, { externalKey, time })`. Vector cruzado obligatorio.

#### 4.3 Salida — flux → HTTP

- Por cada cliente, una lista de entregas: subject o contrato de estado → URL.
- Cuerpo: el CloudEvent tal cual, `Content-Type: application/cloudevents+json`.
- Cabecera `Flux-Signature: t=<unix>,v1=<hmac-sha256(secreto, t + "." + cuerpo)>` e
  `Idempotency-Key: <id>`.
- Reintentos con la taxonomía de siempre: `2xx` → ack; `429`/`5xx`/timeout → RETRYABLE;
  otro `4xx` → PERMANENT → DLQ.

#### 4.4 Seguridad

- Límite de cuerpo: 1 MiB. Límite de peticiones por token.
- La configuración (`gateway.json`) no contiene secretos: solo nombres de variables.
- No se registra el `data` de eventos `confidential`.
- TLS termina delante (proxy inverso) o en el propio gateway; documenta las dos.

#### 4.5 Entregables

`gateway/` con tests de extremo a extremo contra NATS real, `Dockerfile`, entrada en
`docker-compose.yml`, job en `spec.yml`. `gen-acl.mjs` entiende `"via": "gateway"`.
Documento `specification/12-edge.md`: es normativo solo el formato de entrega saliente
y el `id` determinista; el resto del gateway es una implementación, no el protocolo.

**Aceptación:** un script con `curl` publica un evento, escribe y lee estado y hace una
llamada; un servidor HTTP de prueba recibe una entrega saliente y verifica su firma; el
mismo webhook de tercero enviado tres veces produce **un** efecto en el consumidor.

---

### Fase 5 — Medición, ejemplo y guía

**Objetivo:** demostrar la mejora y dejar el camino de adopción hecho. Cierra H6.

#### 5.1 `bench/`

| Escenario | Línea base HTTP | flux |
|---|---|---|
| **A. Enterarse de un cambio** — N consumidores, C cambios por minuto | Polling cada T segundos | `state.watch` |
| **B. Avisar a muchos** — 1 productor, N receptores | N webhooks por hecho | 1 evento |
| **C. Llamada con respuesta** | `node:http`, con y sin keep-alive | `request` |

Se mide: peticiones emitidas, segundos de CPU de cada proceso, bytes en la red, latencia
p50/p99. La línea base **DEBE** ser justa: HTTP con keep-alive, no el peor caso.

`bench/RESULTS.md` se genera, con la máquina y las versiones. **Se publica lo que salga,
favorezca o no.** El `README.md` solo cita cifras de ese fichero.

#### 5.2 `examples/ecosistema/`

Tres servicios y un cliente de borde, arrancables con un comando:

- `crm` — dueño de `clientes`: estado, eventos y una operación.
- `tienda-web` — observa `clientes`, publica `pedidos`.
- `facturacion` — consume `pedidos`, llama al `crm`.
- `web-php` — un script que habla solo con el gateway.

Test de extremo a extremo en CI. Bajo la configuración segura de la Fase 1.

#### 5.3 Guía y herramientas

- `docs/migracion.md`: el mapa de §2 fila a fila, con el antes (HTTP) y el después (flux).
  Incluye el patrón de la fila 7.
- `flux new event | state | rpc <nombre>`: crea el esquema con `$id` correcto y los campos
  obligatorios, y regenera el bundle.
- `README.md`, `AGENTS.md`, `llms.txt`, `.cursor/rules/flux.mdc`,
  `.github/copilot-instructions.md`: flux pasa de «contrato de eventos» a «protocolo de
  integración: eventos, estado y petición/respuesta». `AGENTS.md` gana las reglas duras
  de estado y de petición/respuesta, y una sección «qué primitiva usar».

**Aceptación:** `bench/RESULTS.md` existe y es reproducible con un comando; el ejemplo
pasa su test en CI.

---

### Fase 6 — Paridad de SDKs

Estado, petición/respuesta, `id` determinista y los permisos de la Fase 1 (inbox
privado, TLS, credenciales, `NOT_PROVISIONED`) en los cinco SDKs restantes, en este orden:

1. Go
2. Java y .NET
3. PHP
4. Python — el último, por decisión del dueño

**Hecho en los siete.** Lo medido con cada librería está en el README de su SDK y en el Apéndice A.

Cada uno: arnés ampliado con las operaciones nuevas, vectores cruzados en verde, test de
integración contra NATS bajo la configuración segura, columna de capacidades en el
`README.md`.

**Seguridad (Fase 1) en Go, Java, .NET, PHP y Python — dos cosas más que el inbox privado, TLS
y credenciales.** Lo que se pidió a los cinco, y ya cumplen:

- **(a) Medir si su primera conexión se cuelga.** El agente de la spec midió que
  `waitOnFirstConnect` (Node, A-24) deja `connect()` esperando para siempre ante un certificado
  que no verifica, y que `retry_on_initial_connect` (`async-nats`, A-30) deja el servicio
  arrancado y mudo. **No midió los demás.** Go usa `RetryOnFailedConnect` y Java
  `connectReconnectOnConnect`: hay que ejecutarlos contra un broker real con una credencial
  rechazada, una CA que no firmó el certificado, un host fuera de los SAN y TLS exigido sin TLS
  en el broker, y apuntar qué hace cada uno (falla, se cuelga o se queda mudo). Si no falla
  rápido, el SDK escribe su propio bucle de espera (`03-delivery.md` §6.1). Lo medido va a
  `conformance/cases/` y al Apéndice A.
- **(b) Emitir los tres códigos y hacer fallar `subscribe()` ante un pull denegado.**
  `CONNECTION_REJECTED` (motivo `auth` o `tls`), `INVALID_CREDENTIALS` e `INVALID_TLS_OPTIONS`
  (`04-errors.md` §5.3), todos PERMANENT; y `subscribe()` con `PERMISSION_DENIED` si se deniega
  `$JS.API.CONSUMER.MSG.NEXT.…` (`06-security.md` §3.7: **DEBE**, no DEBERÍA). El pull denegado
  no da error y deja un consumidor inerte que parece sano; cómo detectarlo depende de si la
  librería permite un PING/PONG (Node) o no (Rust: una petición propia al mismo subject). Cada
  código se prueba **en los dos sentidos**: en su situación y en ninguna otra
  (`sdk-rust/tests/security.rs`, `h_*` y `g_*`). `node scripts/check-sdk-codes.mjs` exige los
  literales a todo SDK que declare `security`.

**PHP:** `watch` y `respond` necesitan un proceso de larga duración. Documenta que en
hosting compartido el camino es el gateway.

**Aceptación:** `node conformance/cross-sdk.mjs` con los siete SDKs y todas las
operaciones nuevas; `"pending": []` en `conformance/harnesses.json`.

---

### Fase 7 — Cifrado del payload *(opcional — necesita decisión del dueño del repo)*

Solo si hace falta confidencialidad frente a quien opera el broker o lee sus copias de
seguridad. Las fases 1–6 no dependen de esta.

Documento `specification/13-encryption.md`. Diseño de partida:

- Se cifra `data`; el resto del sobre queda legible para enrutar y medir.
- **AES-256-GCM**, sin negociación. Disponible en los siete lenguajes sin dependencias exóticas.
- `datacontenttype: application/flux-encrypted+json` y
  `data: { "kid", "iv", "ct" }`. Un SDK que no entienda el cifrado lo trata como POISON
  por `datacontenttype` no soportado: falla cerrado, sin atributos nuevos en el sobre.
- Datos autenticados adicionales: `id`, `source`, `type` y `tenantid`.
- Orden: validar → cifrar → firmar. Al consumir: verificar → descifrar → validar.
- Una clave por contrato, repartida por el gestor de secretos; rotación como la de firma.
- Vectores cruzados con `iv` fijo, solo para test.

---

## 6. Fuera de alcance — declarado, no olvidado

| Tema | Por qué |
|---|---|
| Tiempo real hacia el navegador (SSE, WebSocket) | El navegador es cliente de una web, no un sistema del ecosistema. Cada web lo sirve desde su backend. |
| Compactar lápidas de estado | Optimización de almacenamiento. Una lápida pesa unos cientos de bytes. |
| Borrado físico garantizado en disco | Depende de la compactación del broker. Mitigación: cifrado en reposo de JetStream; garantía fuerte: Fase 7. |
| Propagar el plazo de una petición al que responde | La idempotencia por `id` cubre el caso peligroso. |
| Auditoría inmutable de accesos | Sigue siendo los logs y *advisories* del servidor NATS. |
| Sagas, Protobuf/Avro, federación multi-cluster | Igual que en v1. |

---

## 7. Riesgos y puntos por verificar

| Riesgo | Qué hacer |
|---|---|
| El formato de `$JS.ACK.…` cambia con dominios JetStream o entre versiones | Caso de conformidad que fije el formato observado (A-3). Si cambia, la ACL se rompe en alto, no en silencio. |
| Algún cliente NATS no permite fijar el prefijo de inbox, o usa la API antigua de creación | Verificar librería por librería en 1.4. Si una no puede, ese SDK exige consumidores preaprovisionados y se documenta. |
| Un `durable` personalizado en `subscribe()` no coincide con la ACL | Falla con violación de permisos. Decláralo en el manifiesto o no lo uses. |
| Dos instancias del mismo servicio con distinto `tenantId` comparten durable de **eventos** y cada una descarta los del otro | **Confirmado en la Fase 2.** El broker reparte los mensajes de un durable compartido entre quienes lo usan (A-47, caso `shared-durable-splits-messages`); el SDK de Node confirma y descarta lo que no es de su tenant (`sdk-node/src/client.ts`, `#dispatch`), y el durable de eventos no lleva tenant: cada instancia pierde la mitad, en silencio. **El de estado lo evita** con el sufijo `__<tenant>`. El de eventos sigue igual: arreglarlo es cambiar el nombre del durable de eventos (decisión del dueño; ver el informe de la fase). |
| `flux provision` y el auto-aprovisionado del SDK divergen | Una sola fuente de la config canónica: `protocol.json`. |
| El alcance es grande: siete SDKs por tres primitivas | Por eso Node y Rust primero. Las fases 1–5 ya dan un sistema completo; la 6 es paridad. |

---

## Apéndice A — Evidencia

Observado el **2026-11-26** contra **nats-server 2.14.5**, con `@nats-io/jetstream` 3.4.0.
Reproducible con los runners de `conformance/` (cada fila dice cuál).

| # | Qué se probó | Resultado observado |
|---|---|---|
| A-1 | Con la ACL generada hoy, `facturacion-api` consulta el stream que tiene concedido | `Permissions Violation for Publish to "$JS.API.STREAM.INFO.EVT_PEDIDOS"`. Igual para `$JS.API.INFO` y `$JS.API.CONSUMER.CREATE.…` |
| A-2 | Con la ACL generada hoy, `facturacion-api` (sin concesión sobre `inventario`) se suscribe a `_INBOX.>` mientras otro servicio consume `inventario.stock.v1.ajustado` | **Leyó el evento completo.** La suscripción directa a `inventario.>` sí fue denegada |
| A-3 | ACL candidata: crear el consumidor, consumir, WIP y ack | Funciona. Subject de ack: `$JS.ACK.EVT_PEDIDOS.<durable>.1.1.1.<ts>.0` |
| A-4 | Mismo subject de API, pero con un filtro más amplio en el cuerpo | `Consumer create request did not match filtered subject from create subject` |
| A-5 | API antigua `$JS.API.CONSUMER.DURABLE.CREATE.…` | `Permissions Violation` |
| A-6 | Leer el stream con `$JS.API.STREAM.MSG.GET.…` | `Permissions Violation` |
| A-7 | Otro servicio se suscribe a `_INBOX.>` y a `_INBOX.fx-fact.>` | Denegadas las dos |
| A-8 | Otro servicio pide mensajes del consumidor ajeno (`CONSUMER.MSG.NEXT`) | `Permissions Violation` |
| A-8a | El dueño de un dominio lee su DLQ con un pull consumer: `CONSUMER.CREATE.DLQ_<DOM>.<durable>.dlq.<dom>.>` exacto, y sin `STREAM.INFO` | Crea el durable y consume. Con filtro `dlq.>`, o sobre la DLQ de otro dominio: `Permissions Violation` |
| A-8b | El SDK de Node bajo la ACL generada, quitando permisos de uno en uno (`scripts/verify-acl.mjs`) | Cada permiso es necesario **salvo `CONSUMER.CREATE`** con un durable aprovisionado (cae a `CONSUMER.INFO`). Sin `STREAM.INFO.DLQ_<DOM>`, `subscribe()` intenta `STREAM.CREATE.DLQ_<DOM>` y falla |
| A-8c | El SDK real de Node, sin modificar, con `inboxPrefix` y autenticador nkey inyectados por `credentials` | `connect`, `subscribe`, `publish`, ruta a la DLQ y lectura de la DLQ por el dueño: todo funciona bajo la ACL generada |
| A-8d | La misma nkey en dos accounts de una config | `nats-server` no arranca: `Duplicate nkey` |
| A-8e | `.creds` con un JWT de relleno contra un servidor con nkeys estáticas; y la opción `creds` del cliente NATS | El `credsAuthenticator` autentica (solo importa la semilla). La opción `creds` se ignora: `Authorization Violation` |
| A-8f | Cómo se manifiesta una denegación en `@nats-io/*` 3.4.0 | Una petición sin permiso falla en ~2 ms con `Permissions Violation for Publish`. Con el inbox por defecto, la primera petición falla en ~3 ms (`…for Subscription to "_INBOX.….*"`). Una suscripción denegada **no lanza** al suscribirse, pero su iterador **lanza** `PermissionViolationError` al consumirlo |
| A-9 | Stream con `max_msgs_per_subject: 1`: 3 escrituras sobre 2 claves | 2 mensajes en el stream |
| A-10 | Lectura puntual con *direct get* (`last_by_subj`) | Devuelve el último valor |
| A-11 | Escribir con `Nats-Expected-Last-Subject-Sequence` desfasada, y crear una clave existente con `0` | `wrong last sequence: N` en ambos |
| A-12 | Consumidor con `deliver_policy: last_per_subject` y filtro con comodín | Recibe el último valor de cada clave y, después, los cambios en vivo |
| A-13 | Publicar una lápida sobre una clave | El valor anterior desaparece; queda 1 mensaje por clave |
| A-14 | Estado por tenant bajo ACL: crear el consumidor con filtro de todos los tenants; *direct get* por subject de otro tenant; clave inexistente | Denegados los dos primeros. La librería usa la forma `$JS.API.DIRECT.GET.<stream>.<subject>`, así que la ACL puede acotar por tenant. Clave inexistente: `404 Message Not Found` |
| A-15 | Petición a una operación sin nadie escuchando, con timeout de 5 s | `no responders`, en ~1 ms |
| A-16 | Petición atendida por un servicio con `allow_responses: true` y sin permiso de publicación sobre inboxes | Respuesta correcta en ~0,7 ms (local) |
| A-17 | Llamar a una operación no concedida | `Permissions Violation` |
| A-18 | Petición a un subject que captura un stream | La «respuesta» recibida es el acuse de JetStream: `{"stream":"TRAMPA","seq":1}` |
| A-19 | Pull consumer con permisos exactos **sin** `$JS.ACK.<S>.<D>.>` | Se entrega y se procesa; nunca se confirma: `ack_floor=0`, el evento se **reentrega cada `ack_wait`, sin fin**. Ninguna excepción: solo un evento de estado `PermissionViolationError` en `nc.status()` |
| A-20 | Pull consumer **sin** `$JS.API.CONSUMER.MSG.NEXT.<S>.<D>` | `consume()` no lanza y el consumidor queda inerte, parece sano. Solo el evento de estado. **El primer pull no se publica hasta que alguien itera** el consumidor |
| A-21 | Petición de la API de JetStream denegada; suscripción denegada | Petición: `RequestError` con `cause: PermissionViolationError`, en ~1 ms (no timeout). Suscripción denegada: el **iterador** de esa suscripción lanza `PermissionViolationError`. «Stream no existe» es `code 10059` y «consumidor no existe» `10014`, distintos de la denegación |
| A-22 | Espía con `_INBOX.>` mientras un servicio consume por pull con inbox privado | El espía recibe **el evento completo**. Las entregas de un pull llegan con el **subject original** del evento aunque viajen por el inbox: así funciona la fuga H2, y por eso solo la ACL la evita, no el SDK |
| A-23 | `.creds` contra un broker en modo operador/JWT (JWT firmados a mano con `nkeys`, sin `nsc`) | `.creds` válido conecta; con la semilla de otra clave y sin credenciales: `AuthorizationError`. Ruta y contenido se comportan igual |
| A-24 | `connect()` con `waitOnFirstConnect: true` y un certificado de servidor que no verifica | **No falla: se cuelga.** Con `false`, falla en ~5 ms con `UNABLE_TO_VERIFY_LEAF_SIGNATURE` (CA que falta o equivocada) o `ERR_TLS_CERT_ALTNAME_INVALID` (host fuera de los SAN). Un servidor sin TLS ante `tls` pedido: `ConnectionError "server does not support 'tls'"` (no baja a texto plano). mTLS sin certificado de cliente: solo `TimeoutError`; el motivo está en el log del servidor |
| A-25 | Usuario con `subscribe: { allow: [] }` | **Sin restricción**: una lista vacía no deniega. La variante «sin inbox propio» de la matriz de tests no fallaba hasta sustituir la lista vacía por el inbox de otro servicio |
| A-26 | SDK de Node con la candidata exacta | `subscribe()` falla con `Permissions Violation for Publish to "$JS.API.STREAM.INFO.DLQ_PEDIDOS"`: falta ese permiso en `candidata.conf` |
| A-27 | Consumidor aprovisionado por `ops`, servicio **sin** `CONSUMER.CREATE` | Funciona si el SDK pregunta antes de crear (`CONSUMER.INFO`); sin consumidor y sin ese permiso: `NotProvisionedError`, en milisegundos y no tras un timeout |
| A-28 | SDK de Rust (`async-nats` 0.50) con una publicación denegada por la ACL: ¿qué ve quien la hizo? | **Nada**: el servidor descarta el mensaje y manda `-ERR 'Permissions Violation for Publish to "…"'` por la conexión; la petición espera a su timeout. Solo es observable como `Event::ServerError(ServerError::Other(texto))`. El log **del servidor** dice otra cosa: `Publish Violation - Subject "…"`. Fuente: `sdk-rust/tests/security.rs` |
| A-29 | SDK de Rust bajo permisos exactos: subjects que publica un consumidor y un dueño en un flujo completo (publicar, consumir, ack, WIP, nak, term, DLQ, sondeo) | `STREAM.INFO.EVT_<D>`, `STREAM.INFO.DLQ_<D>` (¡no estaba en la candidata!), `CONSUMER.CREATE.<S>.<d>.<subject>`, `CONSUMER.INFO.<S>.<d>`, `CONSUMER.MSG.NEXT.<S>.<d>`, `$JS.ACK.<S>.<d>.<…>`, `dlq.<subject>`; ninguno de `$JS.API.INFO`. Toda petición responde bajo `_INBOX.<servicio>.` incluida la del pull (`MSG.NEXT`) |
| A-30 | Fallos de conexión inicial en `async-nats`: credencial rechazada, CA que no firmó, TLS exigido sin TLS en el broker, mTLS sin certificado de cliente | `AuthorizationViolation` el primero; **los tres de TLS llegan como `ConnectErrorKind::Io`** con un `io::Error InvalidData` dentro (`UnknownIssuer`, `InvalidContentType`, `CertificateRequired`), no como `Tls` |
| A-31 | Stream de estado: `max_msgs_per_subject: 1`, `allow_direct`, `max_age: 0`, `discard: old`; 3 escrituras sobre 2 claves. Reproduce A-9 | **2 mensajes.** El servidor devuelve la configuración pedida, sin sobrescribirla (también con 3 réplicas). Sin `max_msgs_per_subject`, las mismas 3 escrituras dejan 3. Caso `one-value-per-key` |
| A-32 | `DIRECT.GET` por subject. Reproduce A-10 | Devuelve el cuerpo y las cabeceras `Nats-Stream`, `Nats-Subject`, `Nats-Sequence`, `Nats-Time-Stamp` **y las que se publicaron** (`Nats-Msg-Id`). Clave inexistente: `404 Message Not Found`. **Stream inexistente, o sin `allow_direct`: nadie contesta (`no responders`), y se ven igual.** Con comodín devuelve el último mensaje escrito que lo cumple. Caso `direct-get-by-subject` |
| A-33 | `Nats-Expected-Last-Subject-Sequence`: crear con `0`, S vieja, mismo `Nats-Msg-Id` reenviado. Reproduce A-11 | `0` crea si el subject no tiene mensaje; si lo tiene, err **10071** «wrong last sequence: N» (N = la real). **El chequeo de secuencia se evalúa ANTES que el de duplicados**: el mismo id con la S vieja da 10071, no `duplicate`. **Un publish rechazado por secuencia no gasta el `Nats-Msg-Id`.** Sin cabecera de secuencia el mismo id sí es `duplicate`. Caso `conditional-write` |
| A-34 | Lápida sobre una clave; recrearla. Reproduce A-13 | El valor anterior **sale del stream** (un mensaje por clave) y `DIRECT.GET` devuelve la lápida. Recrear con `expected=0`: 10071 con la secuencia de la lápida; con la secuencia de la lápida: se aplica. Caso `tombstone-replaces-and-recreates` |
| A-35 | Consumidor `last_per_subject` sobre estado: tamaño, orden, `pending`, stream vacío, escrituras durante la sincronización, igualdad con `all`. Reproduce A-12 | `num_pending` = número de **claves** del filtro, lápidas incluidas. Entrega en orden de secuencia con el `pending` de los metadatos bajando hasta **0** en la última. Stream vacío: `num_pending 0` y no entrega nada. Una clave reescrita durante la sincronización aparece **una vez**, con su secuencia nueva; una nueva, al final. En este stream `deliver_policy: all` entrega lo mismo. Casos `snapshot-*`, `writes-during-the-snapshot` |
| A-36 | Revisión 1 entregada y `nak`; entra la revisión 2 que la sustituye | **La 1 no se reentrega**: el siguiente pull entrega solo la 2; `num_redelivered 0`. Caso `replaced-message-is-not-redelivered` |
| A-37 | Borrar y recrear el durable (`flux state resync`) | Vuelve a entregar el último valor de cada clave. Caso `resync-by-recreating-the-durable` |
| A-38 | ACL por tenant sobre el estado, escrita a mano: dueño y observador de `acme`. Reproduce A-14 | El dueño escribe en todos sus tenants y lee; no escribe en otro dominio. El observador **no escribe**; lee `acme.*`; se le **deniega** `globex`, `v1.*.*`, `state.<dom>.>`, la forma de **cuerpo** de `DIRECT.GET` y `STREAM.MSG.GET`; el comodín en la clave pasa (es su tenant). Su `CONSUMER.INFO`, `MSG.NEXT` y `ACK` funcionan; los del durable de otro servicio, no. **`DIRECT.GET` por subject con un cuerpo `{seq}` da `408 Bad Request`**: no se puede colar un cuerpo por un permiso de subject. Casos `acl-owner-writes-observer-reads-only-its-tenant`, `subject-form-direct-get-rejects-a-body` |
| A-39 | `STREAM.INFO` con `subjects_filter` en el cuerpo, con y sin permiso | **Lista TODOS los subjects del stream con su recuento: todas las claves y todos los tenants.** Sin ese permiso, `put`, `get` y `watch` funcionan igual. Casos `stream-info-lists-keys-and-tenants`, `acl-stream-info-needs-its-own-permission` |
| A-40 | `CONSUMER.CREATE` por subject con un filtro más ancho en el cuerpo: `filter_subject`, `filter_subjects` o ninguno | 10131 «did not match filtered subject» para el primero y para ninguno (no hereda el del subject); **10137** «consumer with multiple subject filters cannot use subject based API» para el array. Caso `acl-consumer-create-filter-cannot-be-widened` |
| A-41 | Publicar a un subject de estado con claves `*`, `a>b`, `a.b`, `café`, 2000 caracteres y `a b` | **El broker acepta todas salvo la que lleva un espacio** (`illegal subject`). `a.b` son dos tokens: queda fuera del filtro `…acme.*`, sin error. Casos `broker-does-not-validate-keys`, `put-validates-before-the-network` |
| A-42 | Longitud de nombres | Consumidor: **255** como máximo (256 → err 10102): caso `name-length-limits`. Medido a mano, sin caso: un stream de 255 caracteres se acepta, y un subject de 3,9 KiB se publica pero uno de 5 KiB no recibe respuesta |
| A-43 | `EVT_STATE` (`state.>`) con `STATE_CLIENTES` existente; `EVT_DLQ` (`dlq.>`) con `DLQ_PEDIDOS` | Err **10065** «subjects overlap with an existing stream» en los dos. `state-clientes` no está reservado y convive. Caso `reserved-domains-collide-in-the-broker` |
| A-44 | Ampliar `DLQ_CLIENTES` con `dlq.state.clientes.>` teniendo mensajes; publicar antes y después; publicar a un subject sin stream | Se amplía sin perder mensajes. Publicar por JetStream a un subject que nadie captura **falla** (a diferencia de core). El `DLQ` de otro dominio no captura `dlq.state.clientes.>`. Caso `dlq-stream-can-be-widened` |
| A-45 | Publicar por **core** a un subject de estado | **Lo captura el stream sin acuse y sin chequeo de secuencia**: sobrescribe. Caso `core-publish-bypasses-the-conditional-write` |
| A-46 | Stream con `discard: new` y `discard_new_per_subject` | La segunda escritura en una clave da err **10077** «maximum messages per subject exceeded»: sería un create-only. Descartado. Caso `discard-new-per-subject-is-create-only` |
| A-47 | Dos clientes pidiendo del MISMO durable | **Reparten los mensajes** (3 y 3, disjuntos). Por eso el durable de estado lleva el tenant, y por eso el riesgo de §7 sobre eventos es real. Caso `shared-durable-splits-messages` |
| A-48 | `CONSUMER.INFO` de un consumidor inexistente y de un stream inexistente | 404 con err **10014** «consumer not found» y **10059** «stream not found»: se distinguen sin `STREAM.INFO`. Caso `consumer-info-distinguishes-missing-stream-and-consumer` |
| A-49 | Cluster de 3 nodos locales: stream R3 con la config de estado; carrera de 8 escritores con la misma S; lectura directa tras un `put`; 3 instancias del dueño | Config devuelta tal cual. **Bajo carrera: 210 de 210 rechazos con err 10164 «wrong last sequence», SIN número**; sin carrera sigue siendo 10071 con número. 400 `put` seguidos de su lectura inmediata: 0 lecturas obsoletas (**no** demuestra que no ocurra con latencia real). 3 instancias sobre la misma clave sin pausa: de 90 `put`, 49 ok, 27 `stale`, 14 `STATE_CONFLICT`. Casos `cluster-r3-cas-conflict-code`, `cluster-three-owner-instances-converge` |
| A-50 | El algoritmo de `put`/`delete`/`get` y la foto de `watch` (10-state.md §3.2, §5.5), como implementación de referencia sobre NATS crudo | Los escenarios de `state-semantics.json`: versiones y `stale`; recrear tras la lápida; clave inexistente; versión 0, decimal o > 2^53 − 1; propia escritura tras un acuse perdido; 3 conflictos → `STATE_CONFLICT`, un rival con versión mayor → `stale`; 3 instancias convergen; mismo `cli-1` en dos tenants; foto con lápida, vacía y con escrituras. Nueve mutantes de la referencia (`--mutant`) los hacen fallar todos |
| A-51 | Dos escrituras a claves **distintas** con el mismo `Nats-Msg-Id` dentro de `duplicate_window`, ambas con `Nats-Expected-Last-Subject-Sequence: 0` (hallado en S15) | **La segunda no se escribe y el acuse no es un error**: `duplicate: true` con la secuencia de la primera. El chequeo de secuencia pasa (la clave es nueva) y el de duplicados la descarta. Un `Nats-Msg-Id` que no sea el `id` único del evento —un fixture que lo reutilice— pierde escrituras en silencio |
| A-52 | Ampliar `DLQ_<DOM>` con `dlq.state.<dom>.>` por `flux provision` teniendo un mensaje; `--dry-run` antes | `se ampliaría`, y después `ampliado`: el mensaje sigue ahí (1), y repetir da «sin cambios». Reproduce A-44 por la CLI |
| A-53 | `streams.update` de `STATE_<DOM>` con `max_age: 60s` y `duplicate_window` de 2 m | Err «duplicates window can not be larger then max age»: un `max_age` corto no es una forma de que el estado caduque con la ventana de la 1.0; el estado usa `max_age: 0` |
| A-54 | La ACL generada ejecutada de extremo a extremo (S15 a S20): el dueño, un observador confinado a `acme` y uno sin confinar | Sin una sola violación en los ciclos positivos. Con `DIRECT.GET…v1.acme.*` se lee una clave de `acme` y un `…acme.>` (sigue siendo su tenant); se deniegan `globex`, `…v1.*.<clave>`, `state.<dom>.>` y la forma de cuerpo. Un `publish` de core a un subject de estado se deniega a todos menos al dueño. `STREAM.INFO.STATE_<DOM>`, `STREAM.MSG.GET`, `STREAM.PURGE` y el durable de otro: denegados a los cuatro roles. Quitar cualquiera de los permisos de estado rompe el ciclo (`verify-acl.mjs`, 5b) |
| A-55 | Qué pide `@nats-io/jetstream` 3.4.0 bajo los permisos de estado generados (observador confinado y dueño) | `DirectStreamAPIImpl.getMessage(stream, { last_by_subj })` emite exactamente `$JS.API.DIRECT.GET.<stream>.<subject>`, sin cuerpo y **sin ninguna violación**; **no es público** (`jetstream(nc).direct` es `undefined`), así que un SDK pide `nc.request` a ese subject y mira `headers.code` (404 = no hay valor; las cabeceras traen `Nats-Sequence`). `jsm.streams.getMessage` usa `STREAM.MSG.GET` y `jsm.streams.info("STATE_…")` usa `STREAM.INFO`: **denegados**, también al dueño. `consumers.get` (CONSUMER.INFO) y `publish` con `expect: { lastSubjectSequence }` funcionan; el conflicto llega como `JetStreamApiError` con `code` 10071 |
| A-56 | Petición a una operación sin nadie escuchando, con un timeout de 5000 ms. Reproduce A-15 | `no responders` en **1-2 ms** (`RequestError: no responders: '<subject>'`). Caso `no-responders-is-instant` |
| A-57 | La misma petición por un cliente en bruto, con y sin `no_responders` en CONNECT | Con `"headers":true,"no_responders":true`: un mensaje HMSG de estado `NATS/1.0 503` sin cuerpo en ~0,6 ms. **Sin la bandera: silencio** (en 500 ms no llega nada): quien llama espera su timeout. Caso `no-responders-needs-the-connect-flags` |
| A-58 | Dos instancias en el mismo grupo de cola; 600 y 2000 peticiones seguidas | Todas respondidas, **cada una por UNA instancia**, repartidas **al azar**, no por turnos: 295 / 305 de 600; 979 / 1021 de 2000. Sin grupo de cola cada instancia las recibe todas (mutante `no-queue-group`). Caso `queue-group-splits-requests` |
| A-59 | Una instancia deja de escuchar; después, la última | Las 100 siguientes van a la que queda (100 de 100); tras irse la última, `no responders` en ~1 ms. Caso `queue-group-instance-leaving` |
| A-60 | Dos SERVICIOS (dos grupos de cola) sobre la misma operación | **Cada grupo recibe y ejecuta la petición.** Quien llama ve UNA respuesta, la del que conteste antes (`svc-a` o `svc-b` según la ejecución). Caso `two-services-on-one-operation-both-execute` |
| A-61 | Un responder de 600 ms con un timeout de 300 ms; después, una petición en bruto sin timeout | `TimeoutError` a los ~300 ms, **pero el responder recibió y respondió una vez**; la respuesta tardía **llega al inbox** a los ~600 ms (el broker no la descarta) y la conexión de quien llamó sigue sana. Caso `slow-responder-times-out-but-executes-and-the-late-reply-arrives` |
| A-62 | La única instancia recibe la petición y cierra su conexión sin responder; y parar con un handler de 400 ms: cerrar la conexión a los 100 ms frente a `unsubscribe` a los 100 ms | `TimeoutError` a los ~1000 ms; la siguiente petición, `no responders`. **Cerrar de golpe pierde la petición en vuelo** (timeout); con `unsubscribe` la petición nueva falla en ~1 ms con `no responders` y la que estaba en vuelo termina con su respuesta. Casos `responder-dies-mid-request-looks-like-a-timeout`, `stopping-gracefully-does-not-lose-what-is-in-flight` |
| A-63 | Una instancia viva y un cliente en bruto suscrito al mismo grupo que **no responde**; 40 peticiones con timeout de 150 ms | Entre 19 y 22 respondidas y entre 18 y 21 con timeout (se lleva su parte, 1/N, al azar); al destruir su socket, 20 de 20. Caso `a-hung-instance-takes-its-share-of-the-requests` |
| A-64 | Suscripción al subject exacto de la operación frente a `rpc.<dominio>.>`, con una petición a una operación sin handler | Exacta: `no responders` en ~1 ms. Con el comodín el servicio **tiene interés** y quien llama espera su timeout. Caso `exact-subscription-gives-no-responders-for-an-unknown-operation` |
| A-65 | `max_payload` y qué pasa al superarlo: la librería de Node, un cliente en bruto y una respuesta que no cabe | `max_payload` anunciado: **1048576**. EXACTAMENTE ese tamaño se entrega y se responde; con 1048577 la librería lanza **al instante** (`InvalidArgumentError: 'payload' max_payload size exceeded`; `async-nats`, `MaxPayloadExceeded`) sin tocar la red; **las cabeceras cuentan** (1048576 de cuerpo y una cabecera ya lo supera). Un PUB en bruto de 1048577: `-ERR 'Maximum Payload Violation'` y **cierre de la conexión**. Una respuesta de 1048577: quien responde recibe el error de la librería y **quien llama, un timeout**. Caso `max-payload-and-oversize` |
| A-66 | Reproduce A-17: llamar a una operación no concedida con la librería de Node; y a una concedida sin nadie | `RequestError` con causa `PermissionViolationError` en **~1 ms**: `Permissions Violation for Publish to "rpc.clientes.cliente.v1.obtener"`. La concedida sin nadie: `no responders` en ~1 ms. Caso `denied-call-fails-fast-in-node` |
| A-67 | Reproduce A-18: un stream sobre `rpc.x.>` con un responder real; sin nadie; y un stream `no_ack` | De 20 peticiones, **entre 18 y 20 «respuestas» son el acuse del stream** `{"stream":"TRAMPA","seq":n}` (394 de 400 seguidas, 341 de 400 concurrentes: **una carrera**, gana casi siempre el acuse); el responder ejecuta todas y el stream **guarda las 20**. Sin nadie escuchando, la petición también se «responde» con el acuse. Con `no_ack`: sin acuse y **sin `no responders`**: timeout. Casos `stream-on-rpc-answers-with-its-ack`, `a-stream-without-acks-turns-no-responders-into-a-timeout` |
| A-68 | `allow_responses` en el dueño, sin permiso de publicación sobre inboxes. Reproduce A-16 | `true`: de **tres** respuestas se entrega **una** y las otras dos son `Permissions Violation for Publish to "_INBOX.llama.…"`; una respuesta a los **2 s** se entrega (**no caduca**). `{ max: 3 }`: de 4, 3. `{ max: 1, expires: "1s" }`: a los 1,5 s se **deniega**, a los 0,3 s pasa. Publicar a un inbox que no es el `reply` de la petición: **denegado**. Sin `allow_responses`: el dueño no puede contestar y quien llama ve un timeout. Casos `allow-responses-*`, `without-allow-responses-the-owner-cannot-reply`, `the-owner-can-only-reply-to-the-requests-reply-subject` |
| A-69 | 16 subjects de stream como filtro (`rpc.>`, `>`, `*.>`, `*.*.*.*.*`, `rpc.otro.>`…): ¿capturan una operación? ¿Se pueden crear con acuse? | El broker captura la operación **exactamente donde predice el algoritmo de solape** (token a token, contra `rpc.*.*.*.*`). **`>`, `*.>`, `*.*.*.*.*`, `*.*.*.*` y `*.*.*.*.*.*` solo se pueden crear SIN acuse** (`capturing all subjects requires no-ack to be true` / `subjects that overlap with jetstream api require no-ack to be true`); los tres primeros capturan (timeout), los dos últimos no. Caso `which-stream-subjects-capture-rpc` |
| A-70 | Cluster de 3 nodos: el responder (nodo 2) cierra y la petición del nodo 0 sale a 0, 5, 20 y 100 ms | **Ventana**: sin esperar, **4 de 10** peticiones agotan su timeout (el resto, `no responders`); a los 5 ms, 0 de 10; a 20 y 100 ms, 0 de 10. En un nodo suelto, 1 de 10 sin esperar. Pasados ~150 ms, `no responders` en ~1 ms. Caso `cluster-window-after-the-last-responder-leaves` |
| A-71 | Un servicio con `_INBOX.>` (la ACL v1) y otro con inbox privado, mientras `llama` recibe una respuesta de `crm` | El primero **oye la respuesta completa** dirigida a otro; el segundo ve **denegada** la suscripción a `_INBOX.llama.>` y su iterador lanza `PermissionViolationError`. Caso `shared-inbox-leaks-replies-and-a-private-inbox-does-not` |
| A-72 | `async-nats` 0.50 (el SDK de Rust): la petición DENEGADA de A-66 | **No falla rápido**: `TimedOut` a los ~2500 ms (el timeout); mientras, el evento `ServerError` de la conexión recibe `Permissions Violation for Publish to "rpc.clientes.cliente.v1.obtener"`. Caso `denied-call-times-out-in-async-nats` (sonda `conformance/probes/rpc-async-nats`) |
| A-73 | Un dueño con permiso de publicar pero **no de suscribirse** a `rpc.clientes.>`, y `llama` | El servidor registra `Permissions Violation for Subscription to "rpc.clientes.cliente.v1.obtener" using queue "crm"` en la conexión del dueño (la suscripción **no lanza al crearse**; el iterador sí) y `llama` recibe `no responders` en ~1 ms: **parece un servicio caído**. Caso `owner-without-subscribe-permission-looks-like-no-responders` |
| A-74 | Una petición con las cabeceras `traceparent` y `Nats-Msg-Id`; la misma `Nats-Msg-Id` otra vez; una publicación sin `reply` | **Las cabeceras viajan** en los dos sentidos (el responder ve las de la petición y quien llama recibe las que el otro puso). Dos peticiones con el mismo `Nats-Msg-Id`: **se entregan las dos** (core no deduplica). Una publicación sin subject de respuesta llega, con `reply` ausente. Caso `headers-travel-and-core-does-not-deduplicate` |
| A-75 | Cluster de 3 nodos: una instancia del mismo grupo en cada nodo; quien llama en el nodo 0 | **Reparte entre los tres** (180 / 221 / 199 de 600; 286 / 312 / 302 de 900), no se queda en el nodo local. Un responder solo en otro nodo: p50 0,55 ms, p99 1,14 ms (exploración; sin caso). Caso `cluster-queue-group-spreads-across-nodes` |
| A-76 | `async-nats` 0.50 frente a las demás situaciones de §4.3 | Sin nadie: `NoResponders` en 0-1 ms. Responder de 600 ms con timeout de 300: `TimedOut` a los ~301 ms. Petición de max_payload + 1: `MaxPayloadExceeded` al instante; justo max_payload se publica. Una respuesta de max_payload + 1: quien responde recibe `MaxPayloadExceeded` y quien llama, `TimedOut`. Atendida: ~0,5 ms. Caso `async-nats-no-responders-timeout-and-oversize` |
| A-77 | `ConnectOptions::servers` con varias direcciones separadas por coma, en el SDK de Rust (`async-nats` 0.50): `nats://a,nats://b` con las dos válidas, con la primera caída, con espacios y sin `nats://` | **Falla siempre y al instante** (~20 µs): «la lista de servidores no se entiende». `async-nats` interpreta un `&str` como UNA dirección (`impl ToServerAddrs for str`) y solo admite una lista como `Vec`/slice. Con `connect()` separando por comas: conecta al segundo con el primero caído; y al morir el servidor al que está conectado, se reconecta al otro (medido con `/connz`) |
| A-78 | Un `watch` abierto y un `flux state resync` (borrar y recrear el durable), tiempo hasta la primera entrada de la foto nueva | `nats.js` 3.4.0: **43,0 s** (tres veces; el `consumer_deleted` llega al borrar, el pull no se repite hasta `heartbeats_missed`). `async-nats` 0.50: **nunca** (120 s, ni un `put` en vivo posterior): el flujo termina (`Err(ConsumerDeleted)` y `None`) y el bucle salía en silencio. Reabriendo el consumo (`CONSUMER.INFO` por nombre, sin `CONSUMER.CREATE`): 0,1 s y 0,2–0,3 s |
| A-79 | Qué pide `@nats-io/transport-node` 3.4.0 en CONNECT: un servidor falso (`net`) que anuncia `headers: true` o `headers: false` en su INFO y captura la línea CONNECT que manda la librería con las opciones que `connect()` del SDK de Node le pasa (`natsOptionsFor`). Reproduce A-57 con la librería | Con `headers: true`: **`"headers":true,"no_responders":true`** sin que nadie los pida; con `false`, ninguno de los dos. **No hay opción para quitarlos**: los pone `processInfo` cuando el INFO trae `headers`. Al SDK no le queda nada que activar, pero sí una guarda: si una versión de la librería dejara de hacerlo, `RPC_UNAVAILABLE` sería un timeout (A-57) y ningún error lo diría. Un mutante que quita `no_responders` de la librería hace fallar 1 prueba unitaria y 7 de integración |
| A-80 | Una suscripción con grupo de cola denegada por la ACL: `nc.subscribe(subject, { queue })` y `flush()` (el SDK de Node, `respond()`) | No lanza. **Tras el `flush` la suscripción ya está cerrada** (1,7 ms: el `-ERR` llega antes del PONG del PING/PONG) y su iterador lanza `PermissionViolationError` con `operation: "subscription"`, el `subject` y **`queue`**; el evento de estado de la conexión lleva lo mismo. Un `flush` y un turno de event loop bastan para que `respond()` falle al arrancar con `PERMISSION_DENIED`, sin temporizadores (A-73 por el SDK) |
| A-81 | Una petición publicada a mano a la operación, sin `reply` (`nats pub`), vista por la librería de Node | `m.reply === ""` —una cadena vacía, no `undefined`— y `m.headers === undefined`. Quien responde no puede contestar: «no se atiende» (11-request-reply.md §5.1) se decide con `!m.reply`, y el responder cuenta `poison` sin invocar al handler |
| A-82 | Cinco peticiones concurrentes al MISMO subject denegado, y una concedida sin nadie escuchando, con la librería de Node | Las cinco fallan juntas en ~2 ms con `RequestError` de causa `PermissionViolationError`: cada `-ERR` rechaza a una petición distinta y ninguna espera su timeout. La concedida sin nadie: `RequestError` con causa `NoRespondersError` en 1,2 ms |
| A-83 | `nc.drain()` de la conexión del dueño con un handler de 300 ms en vuelo (a los 100 ms) | **La respuesta se pierde**: el `nc.publish(reply)` del handler lanza `ClosedConnectionError` y quien llama ve un `TimeoutError`; el `drain` tardó 1,9 s. Cerrar con `drain()` no espera a los handlers: `bus.close()` para primero los responders (UNSUB con drenaje, espera a lo que está en vuelo) y solo después cierra. Un mutante que quita esa espera hace fallar la prueba de integración. Es A-62 con el `drain` de la conexión |
| A-84 | `nc.info.max_payload` con un broker configurado con `max_payload: 65536` y con otro de `8192`, con la librería de Node | `65536` y `8192`: la librería lo expone desde el INFO. El límite efectivo es `min(1 MiB, nc.info.max_payload)` (§4.4) y el SDK lo lee de ahí, no de una constante: con 8192, la petición de EXACTAMENTE 8192 bytes pasa, una de 8193 falla antes de salir con `RPC_MESSAGE_TOO_LARGE`, y una respuesta de más de 8192 se contesta con ese error en ms |
| A-85 | `nc.request` con `timeout` 0, 0.5, 1, 1.5, −1, `NaN`, `Infinity`, `"300"`, `null` y `undefined` contra un responder que no contesta | **`0`, `NaN`, `null` y `undefined` valen 1000 ms, en silencio** (`opts.timeout = opts.timeout \|\| 1000`); `0.5` y `-1` → `InvalidArgumentError`; `1.5` → ~2 ms; **`Infinity` → 1 ms** (`TimeoutOverflowWarning`); `"300"` → 301 ms. Por eso `timeoutMs` se valida antes de la red y **fuera de rango es `INVALID_RPC_CALL` y no se recorta**: pasárselo a la librería daría esperas que nadie pidió |
| A-86 | El ciclo de aceptación por el SDK de Node bajo permisos exactos (`rpc.acl`): dos instancias del mismo servicio atienden la operación, 400 peticiones seguidas, tres ejecuciones; después paran ambas y se llama 5 veces. Reproduce A-58, A-59 y A-56 con el SDK | **Cada petición la atiende UNA instancia** y se reparten al azar: 193 / 207, 184 / 216 y 215 / 185 de 400. Latencia de una llamada: p50 0,9–1,0 ms, p99 1,7–3,8 ms. Con ambas paradas (`responder.stop()`), las 5 llamadas dan **`RPC_UNAVAILABLE` en 0,5–2,4 ms**, y con `bus.close()` de las dos, también en menos de 100 ms. Un mutante sin grupo de cola hace fallar la prueba de integración |
| A-87 | Un dueño SIN `allow_responses` (A-68) atendiendo por el SDK; tres llamadas de 300 ms; y el `-ERR` en bruto de su conexión | Quien llama ve **`RPC_TIMEOUT` a los 301 ms las tres veces y el handler se ejecutó TRES veces**: la orden se aplicó y nadie lo supo. El `-ERR` es `Permissions Violation for Publish to "_INBOX.llama.9KoQSfahE9gOPWmonNCZgB.q8eCzgcT"` (prefijo + nuid + token: **distinto en cada petición**), así que el SDK lo normaliza a `_INBOX.<servicio>.>` y el dueño registra **una línea**, no una por petición, que dice que falta `allow_responses` y que quien llama verá un timeout |
| A-88 | Un stream sobre `rpc.clientes.>` y quien llama por el SDK sin nadie escuchando. Reproduce A-67 con el SDK | `RPC_INVALID_REPLY` en 0,8–1,3 ms las tres veces: el cuerpo es el acuse `{"stream":"TRAMPA","seq":n}`, que no es un CloudEvent (`UNSUPPORTED_SPECVERSION`), y el mensaje apunta a `flux doctor` y a `rpc.>`. **El stream guardó las 3 peticiones**, datos incluidos |
| A-89 | 300 peticiones simultáneas de 50 ms a una operación con el límite de handlers por defecto, por el SDK de Node | Las 300 se contestan, el pico es **256 handlers a la vez** y el total tarda 169 ms (dos tandas): el exceso espera en la cola de la suscripción, sin perderse. Con `maxConcurrent: 4` y 12 peticiones de 100 ms el pico es 4 y el total ≥ 290 ms. Un mutante sin límite hace fallar la prueba |
| A-90 | SDK de Rust (`async-nats` 0.50): cuánto tarda el aviso de una **suscripción denegada** (`respond()` de un dueño sin permiso de suscripción), 200 intentos contra nats-server 2.14.5 | **p50 0,26 ms, p99 0,92 ms, máx 1,73 ms** desde que se crea la suscripción hasta que el aviso está en el registro de denegaciones. El texto del servidor lleva ` using queue "<grupo>"` cuando la suscripción tiene grupo (`Permissions Violation for Subscription to "rpc.clientes.cliente.v1.obtener" using queue "crm"`) y el SDK extrae el subject igual. No hay una señal **positiva** de «suscripción aceptada» (el `flush()` de `async-nats` no es un viaje de ida y vuelta y el dueño no puede publicar en ningún sitio para provocar uno): `respond()` espera el aviso hasta 100 ms, el único temporizador fijo del módulo. Prueba `medida_la_denegacion_de_una_suscripcion_llega_en_milisegundos` |
| A-91 | `Subscriber::drain` de `async-nats` 0.50 con **latencia de red real** (proxy TCP con retardo en cada sentido; sonda de la librería sola: un mensaje por ms y `drain()` a los 150 ms) y el SDK de Rust parando un responder con carga continua | **El `drain` no espera al `PONG`**: `drain_pings` retira la suscripción de la tabla en el siguiente `poll` tras escribir el `UNSUB` (`lib.rs`, «safe to assume subscription drain has completed»), y lo que el servidor ya envió y aún viaja se descarta. Librería sola: con 0 / 5 / 15 / 30 ms por sentido se pierden **0 / 4 / 13 / 23** mensajes de ~69 / 74 / 79 / 84 con `drain()` y 1 / 5 / 15 / 28 con `unsubscribe()`: casi lo mismo. SDK, 10 paradas con 16 llamantes con *jitter*: 0 ms → **1** perdida; 5 ms → **97 a 111**; 15 ms → **126 a 131** (todas `RPC_TIMEOUT`); con los llamantes sincronizados (ráfagas) y parando entre ráfagas, 0: la primera versión de la medida no lo vio. **Desmiente** la nota «No medido» de 11-request-reply.md §5.5 («el *drain* de la librería espera al viaje de ida y vuelta»). Prueba `medida_parar_con_carga_y_latencia_no_pierde_peticiones` (`-- --ignored`) |
| A-92 | La **cola de una suscripción** de `async-nats` 0.50 con un responder a 1 handler bloqueado y 70 000 peticiones de golpe | La cola es de **65 536** mensajes (`subscription_capacity`): se atienden **65 537** (la cola y la que está en el handler) y las **4 463** restantes se **descartan sin error** (evento `SlowConsumer`); quien llama ve `RPC_TIMEOUT`. Cierra el «no se ha medido el límite de mensajes pendientes por suscripción» de §13. El SDK avisa por el `logger` (`DESCARTANDO mensajes`, a lo sumo una vez por segundo). Prueba `medida_cola_de_la_suscripcion_acotada` (`-- --ignored`) |
| A-93 | Qué anuncia en CONNECT la conexión del SDK de Rust (`async-nats` 0.50.0) | **`"headers": true, "no_responders": true` siempre** (`connector.rs`: fijos, no una opción); comprobado con un servidor de mentira que lee el CONNECT del SDK real. Sin esa bandera `RPC_UNAVAILABLE` sería un timeout (A-57). Prueba `broker_la_conexion_anuncia_headers_y_no_responders_en_connect` |
| A-94 | Subject de respuesta de una petición del SDK de Rust bajo la ACL de `acls.rpc` | El multiplexor de `async-nats` publica la petición con `reply` = `_INBOX.<servicio>.<aleatorio>.<id>` (cuatro tokens) y se suscribe una vez a `_INBOX.<servicio>.<aleatorio>.*`: lo cubre `_INBOX.<servicio>.>` de `llama`, y el dueño contesta con `allow_responses` sin **ningún** permiso de publicación sobre inboxes: **0 violaciones** en 200 peticiones repartidas entre dos instancias. Pruebas `broker_el_subject_de_respuesta_es_el_inbox_privado_del_servicio` y `acl_ciclo_de_aceptacion_…` |
| A-95 | El arnés de Rust frente al de Node con los vectores de `cross-sdk-rpc-envelope.json` y con 66 entradas fuera de ellos | **38 de 38 idénticos** a los bytes de la spec (SHA-256 y longitud) y entre sí: los cuatro ejemplos de §3.5, 20 vectores de operación y 14 de timeout. Fuera de los vectores **27 divergen**, todas con causa conocida: `data` verbatim en Rust frente a `JSON.parse`+`stringify` en Node (enteros > 2^53, `4995.00`, `1E+2`, `-0`, claves repetidas, espacios, `\u007f`); `time` no canónico (Rust lo normaliza, Node lo copia); `id`, `source` o `tenantId` vacíos (Rust rechaza, Node construye); **versión mayor enorme** (`v99999999999999999999`: Rust la conserva y Node escribe `v100000000000000000000`, contra el patrón sin tope); **`message` de 1000 emojis** (Rust lo acepta, cuenta caracteres como `maxLength`; Node lo rechaza, cuenta unidades UTF-16); errores de construcción del error sin código estable en Node (`TypeError`) frente a `INVALID_RPC_CALL` en Rust; `timeoutMs: 1e400` (Rust `HARNESS_INPUT`, Node `INVALID_RPC_CALL`) |
| A-100 | Los permisos GENERADOS para `calls` de petición/respuesta, ejecutados: llamar a una operación no concedida —otra del mismo dominio, de otro, la que otro servicio sí tiene concedida, la propia del dueño— y publicar a pelo en ella | `Permissions Violation for Publish to "rpc.…"` en **1–6 ms**, sin esperar al timeout de 3 s (cinco llamadas y una publicación). La concedida sin nadie escuchando da `no responders` en 3 ms: la denegación se distingue de las dos cosas que se le parecen. Con `rpc.<dominio>.>` o `rpc.>` de más, la no concedida da `no responders` en 1 ms en vez de denegarse. Caso S21 |
| A-101 | Una petición de core con una SEGUNDA suscripción de la misma conexión que casa con su `reply` (`_INBOX.<servicio>.>`, `_INBOX.<servicio>.*.*`), antes o después de la primera petición; por otra conexión con la misma identidad; con un subject que no casa (`_INBOX.<servicio>.zzz`) | **El `no responders` no llega**: timeout en **6 de 6** peticiones (con la suscripción antes o después de la primera) y en las dos formas con comodín. Por **otra conexión**, o con un subject que no casa: `no responders` en 1–2 ms. Un SDK que se suscriba a su propio inbox por la misma conexión que pide convierte `RPC_UNAVAILABLE` en `RPC_TIMEOUT`. Caso S29 |
| A-102 | Suscribirse a `rpc.…` con los permisos generados: quien llama (a `rpc.>`, `rpc.clientes.>` y a la operación, también con `queue "crm-api"`), el dueño de otro dominio, y el dueño (a `rpc.>`, `rpc.*.>` y al `rpc.<dominio>.>` de otro) | **Todas se deniegan**, con `Permissions Violation for Subscription to "…"` (y `using queue "crm-api"` al suplantar el grupo) y sin lanzar al crearla. Solo el dueño se suscribe a `rpc.clientes.>` y al subject exacto con su grupo de cola. Con `rpc.>` de más se suscriben los dos. Caso S22 |
| A-103 | La respuesta a facturacion-api de una petición atendida por crm-api, con un espía (logistica-api) suscrito a `_INBOX.>` y a `_INBOX.facturacion-api.>`; con `_INBOX.>` concedido al espía; con un servicio que no fija su inbox privado | Las dos suscripciones del espía se **deniegan** y no lee nada (leaked=false; la respuesta llega a quien llama). Con `_INBOX.>` concedido, **lee la respuesta completa**. Un servicio con el inbox por defecto: `Permissions Violation for Subscription to "_INBOX.<nuid>.*"` y **la petición falla en 1 ms** (no es un timeout), cuando ya había salido y llegó al dueño. Caso S23 |
| A-104 | `allow_responses: { max: 1, expires: "30s" }` generado: el dueño contesta dos veces a la misma petición; contesta a un inbox que no es el `reply`; publica a pelo en `_INBOX.<otro>.…` y en el suyo; con `_INBOX.>` de publicación; con `max: 3` | De dos respuestas **llega una** y el broker deniega la otra (aviso `Permissions Violation for Publish` en la conexión del dueño, 3 ms). La respuesta a otro inbox se deniega (quien llama: timeout). El dueño no publica en ningún inbox. Con `_INBOX.>` de publicación o con `max: 3` **llegan las dos**: `max: 1` desaparece. Caso S24 |
| A-105 | El mismo `allow_responses`: una respuesta a los 24 s a una llamada con timeout de 25 s, y una a los 31 s a una llamada ya expirada | A los 24 s **llega** (answered a los 24005 ms, sin denegaciones); a los 31 s **se deniega** (delivered=0, un aviso en el dueño). Sin `expires` la de 31 s se entregaría, y con `expires: 5s` la de 24 s se denegaría: los dos mutantes del generador hacen fallar el caso. ~58 s. Caso S25 |
| A-106 | Un dueño sin la suscripción `rpc.clientes.>` (la que le da `serves`) y el dueño de OTRO dominio que intenta atender la operación; quien llama es facturacion-api | La suscripción **no lanza**; el aviso queda en la conexión del dueño: `Permissions Violation for Subscription to "rpc.clientes.cliente.v1.obtener" using queue "crm-api"`. Quien llama recibe **`no responders` en 1–2 ms**: parece un servicio caído (reproduce A-73 con los permisos generados). Caso S26 |
| A-107 | La minimalidad de petición/respuesta: quitar cada permiso a quien llama (publicación, inbox) y al dueño (suscripción, `allow_responses`) | Sin la publicación, `denied` en 1 ms. **Sin el inbox privado, la petición falla en 3 ms** con `Permissions Violation for Subscription to "_INBOX.facturacion-api.<nuid>.*"` (la librería rechaza la petición al ver denegada la suscripción) y **la petición ya había salido: llegó al dueño**. Sin la suscripción, `no responders` en 3 ms. Sin `allow_responses`, el dueño recibe y ejecuta, su respuesta se deniega y quien llama ve un timeout. Caso S27 |
| A-108 | Dos instancias de crm-api (la misma identidad, dos conexiones, grupo `crm-api`) y 100 peticiones concurrentes de facturacion-api; después UNSUB y flush de las dos; y, en el Modelo B (`--tenants`), la misma operación pedida desde la account de otro tenant | **100 de 100 respondidas**, reparto al azar (50/50 y 60/40 en dos ejecuciones), **0 respuestas denegadas** (`allow_responses` lleva cien entradas a la vez: `max` y `expires` son por petición); tras parar, **`no responders` en 1 ms**. En el Modelo B, facturacion-api@globex recibe `no responders` en <500 ms mientras crm-api@acme atiende en su account: el espacio `rpc.` es de cada account. Caso S28; `verify-acl.mjs`, sección 8 |
| A-109 | Un servicio con `allow_responses` y SIN el permiso `$JS.ACK…` de su durable, que recibe una entrega de un pull consumer y hace `ack()`; `working()` y después `ack()`; `nak()`; `term()`; y el mismo servicio sin `allow_responses` | **El ack pasa** con `allow_responses` (ack_pending 0, sin violaciones): el `reply` de una entrega es su subject de ack y el servidor admite UNA publicación al `reply` de cada mensaje recibido. `nak()` y `term()` también. `working()` seguido de `ack()` publica DOS veces al mismo `reply`: **la segunda se deniega** y la entrega queda pendiente. Sin `allow_responses`, el ack se deniega. Consecuencia: la minimalidad de los permisos de ack **de un dueño de operaciones** solo se ve sin `allow_responses` (S20 y la sección 5b de `verify-acl.mjs` quitan el suyo). `verify-acl.mjs`, sección 5c |
| A-110 | `STREAM.NAMES` con `subject=rpc.*.*.*.*` (un filtro con comodines) frente al algoritmo de solape de `flux doctor`, sobre 25 filtros de stream: los 16 de A-69 y nueve más (`rpc.*.*.*.*.>`, `rpc.*.*.*.*.*`, `*.*.*.*.>`, `rpc`, `rpc.a.b.c`, `rpc.a.b.c.>`, `*.a.*.*.*`, `x.*.*.*.*`, `*.rpc.*.*.*`) | **El broker y el algoritmo coinciden en los 25** (15 solapan, 10 no): `STREAM.NAMES` devuelve el stream exactamente donde el doctor lo marca, también con un `>` que exige un token más (`rpc.*.*.*.*.>` NO se solapa con cinco tokens). Con un subject concreto devuelve los mismos que A-69 y `streams: null` —no `[]`— si ninguno. `STREAM.LIST` trae `config.no_ack: true` solo en los `no_ack`: en los demás el campo **se omite**. Caso: `cli/test/rpc.test.mjs` («EL BROKER MANDA») |
| A-111 | `flux call --json` de una respuesta de 900 KB por una tubería: `console.log` y `process.exit` inmediato (Node 22.23.5, Linux) | **Trunca**: con 200 001 bytes llegan 146 176, y con 1 200 001, también 146 176 (con 70 001 llegan todos): un JSON cortado. `salir()` espera a que stdout y stderr terminen antes de `process.exit`. (`state ls --json` de 1 500 claves, 397 KB, llega entero porque `nc.drain()` da tiempo antes de salir: suerte, no garantía.) Caso: «UNA RESPUESTA DE 900 KB…» |
| A-112 | `@nats-io/transport-node` 3.4.0: ¿pide `headers` y `no_responders` en CONNECT sin que se le diga?; ¿cuánto tarda `no responders` en una conexión recién abierta? | **Sí lo pide**: contra un servidor falso cuyo INFO dice `"headers":true`, el CONNECT lleva `"no_responders":true,…,"headers":true`; ni la CLI ni el SDK de Node necesitan activarlo (A-57 mide qué pasa sin ello). `no responders` en **0,6-1,9 ms** en la primera petición de una conexión nueva (4 de 4) y 0,4-0,7 ms en la segunda. Caso: «NADIE ESCUCHA» (`ms < 100`) |
| A-113 | Una conexión con la ACL de un llamante (`publish` solo `rpc.clientes.cliente.v1.calcular-descuento`; `subscribe` solo `_INBOX.flux-cli.>`) llama con `@nats-io/transport-node`: con `inboxPrefix: "_INBOX.flux-cli"`, con el inbox por defecto y a una operación no concedida | Con `inboxPrefix`, la concedida se atiende (`reply` = `_INBOX.flux-cli.<nuid>.<token>`) y la no concedida da `RequestError` con causa `PermissionViolationError: Permissions Violation for Publish to "…"` en **0,4-0,5 ms**. Con el inbox por defecto **falla siempre**, antes de publicar: `Permissions Violation for Subscription to "_INBOX.<nuid>.*"` en 0,6-4 ms: el inbox privado no es opcional (06-security.md §3.3). `nats://usuario:clave@host` **no se aplica** (`Authorization Violation`): las pruebas usan `no_auth_user`. Casos: «flux call bajo la ACL de un llamante» |
| A-114 | Reproduce A-67 desde la CLI: `flux call` y `flux doctor` con un stream `rpc.>` con acuse y nadie escuchando, y con uno `no_ack` | Con acuse: `RPC_INVALID_REPLY` que cita `{"stream":"TRAMPA","seq":1}` y el stream **guardó la petición** (1 mensaje). Con `no_ack`: `RPC_TIMEOUT` a los ~300 ms (no `no responders`) y el mensaje **nombra el stream** preguntando `STREAM.NAMES` (una petición más; sin permiso sobre la API se calla). `flux doctor` sale `1` con las dos configuraciones. Casos: «EL ACUSE DE UN STREAM», «un stream `no_ack` que captura la operación» |
| A-115 | `flux provision examples/services.json` en un broker limpio; y un manifiesto con un dominio `rpc` | Ningún stream creado (de las tres familias, `EVT_`/`DLQ_`/`STATE_`) se solapa con `rpc.*.*.*.*` y `flux doctor` lo confirma. Un dominio `rpc` daría `EVT_RPC` (`rpc.>`): antes lo paraba `permisosDe` con otro mensaje y después de calcular los streams; ahora `recursosDeseados` se niega antes de crear nada y dice por qué. Casos: «`flux provision` del manifiesto de ejemplo NO crea…», «un dominio llamado `rpc`…» |
| A-116 | El `subjectsIntersect` de `flux doctor` anterior a la Fase 3 (solape entre streams): `rpc.*.*.*.*.>` frente a `rpc.*.*.*.*` | Daba **solape**: tomaba el `>` por «cero o más» tokens. El algoritmo de la spec («uno o más») y el broker (A-110) dicen que **no**. No tenía efecto práctico —JetStream no deja crear dos streams que se solapan— pero era la misma función que habría marcado de más. `rpc-model.mjs` → `solapan` es ahora la única; la prueba lleva el caso |
| A-120 | La **excepción de §4.3.4** contra nats-server 2.14.5 con un responder en bruto (`@nats-io/*`, `async-nats` 0.50 y `flux call`): contesta el error de una petición ilegible —`com.flux.rpc.error.v1` con `tenantid: system`, `correlationid` igual a su propio `id` y `causationid` = el `id` de la petición— | Llega como `PermanentError` con **el código del sobre** (`MALFORMED_JSON`), no como `RPC_INVALID_REPLY`, en los tres. Con el predicado siempre `false` (mutante) los tres fallan sus pruebas, unitarias y de broker; con la excepción ensanchada (`esError`, o `esError` y tenant `system`) falla la prueba de que es **estrecha**. Sin `causationid` de la petición, con otro `correlationid` o con un tenant ajeno sigue siendo `RPC_INVALID_REPLY` (3 de 3) |
| A-121 | Los arneses de Node y Rust con las **mismas 361 entradas** fuera de los vectores (`conformance/harness/explorar-divergencias.mjs`: las de A-95, las de la Fase 2 y las que salieron al explorar eventos y consumo) | **157 salidas distintas** antes de decidir. Clasificadas: (a) el SDK incumple la spec (Node: UTF-8 laxo, tipos de lo opcional, atributos vacíos, clasificación; Rust: la operación de `rpc-error`, el `tracestate`, el orden de §4.1), (b) la spec callaba (`data`, `time`, `dlqerror`, versión mayor, longitudes), (c) lenguaje. Después: **0 divergencias sin marca y 34 documentadas** («Lo que no se admite») |
| A-122 | `dlqerror` de 1500 × `é` y de un emoji en el corte de 1024, en Node y Rust (state-dlq) | Node cortaba a **1024 unidades UTF-16** (`dlqerror` de 2048 bytes; 2693 en total) y Rust a **1024 bytes** (1669 en total): el primer byte distinto era el 1593. El envío de un POISON, en los dos SDKs, usaba **caracteres** (Node unidades, Rust `chars().take`). Ahora **1024 bytes UTF-8 sin partir un carácter** en los tres sitios de cada SDK: 512 `é`; 1023 `a` + `é` queda en 1023 `a`; 1022 `a` + `é` (1024 justos) se conserva; 1021 `a` + 😀 queda en 1021 `a`. 6 vectores `ajuste-dlqerror-*`; sin la regla (mutantes de Node y de Rust) fallan 5 de 6 |
| A-123 | `maxLength` de JSON Schema (ajv 8.20) con un `message` de **1000 emojis** | **Válido** (1001: inválido): JSON Schema cuenta caracteres Unicode, no unidades UTF-16 (`"😀".repeat(1000).length` es 2000). Node rechazaba lo que su propio esquema aceptaba; la CLI también (`d.message.length`). Ahora los tres cuentan puntos de código. Vectores `ajuste-rpc-message-*` |
| A-124 | Una versión mayor de 20 dígitos (`v99999999999999999999`) en Node y Rust | Node la **aceptaba** en subject, estado y rpc y escribía el `type` `…request.v100000000000000000000` (el entero pasaba por `Number`); Rust la rechazaba en subject y estado (`u32`) y la **conservaba** en rpc (`…request.v99999999999999999999`): para el mismo contrato, dos bytes distintos. Ahora **1 a 4 dígitos** en los 24 patrones de `protocol.json` donde aparece la versión; el comprobador detecta 7 de 7 mutaciones que quitan el tope. Vectores `ajuste-*-v9999` / `-v10000` / `-v99999999999999999999`. El CI del PR lo cazó en Python y PHP: su test compara `SUBJECT_PATTERN` con el patrón de `protocol.json`; el tope va ya en el patrón de subject de Python, Go, Java, .NET y PHP (con un `v99999` rechazado y un `v9999` aceptado en cada test), y **todo lo demás de A-120..A-129 queda pendiente en esos cinco SDKs (Fase 6)** |
| A-125 | `time` que da quien llama a un constructor, ~45 formas, en Node y Rust | Node **copiaba** lo que le daban (`…39Z`, `…+02:00`, `ayer`); Rust normalizaba, pero aceptaba un **segundo 60** (`…23:59:60`) y escribía `+10000-01-01…` o `-0001-12-31…` para un desfase que sacaba el año de 0000–9999. Ahora los dos **normalizan** (T o `t` o espacio; `Z` o `z` o `±hh:mm`; decimales de cualquier longitud, **truncados**) o rechazan con `WRONG_ATTRIBUTE_TYPE` (`INVALID_RPC_CALL` en rpc); 25 formas válidas y 28 inválidas idénticas. 25 vectores `ajuste-*-time-*`, varios con los bytes de la spec |
| A-126 | La forma canónica de `data`: fuzz diferencial entre Node (`JSON.parse` + `stringify`) y el reescritor de Rust (`canonical.rs`) con **1700 entradas aleatorias** (cadenas con escapes, emojis y controles; claves repetidas; espacios; enteros de ±2^53; decimales llanos) | **0 divergencias.** Lo que no coincide está medido y es de lenguaje: enteros > 2^53 (Node `9007199254740992`, Rust `…993`), flotantes (`4995.00` → `4995`), exponentes (`1E+2` → `100`), `-0` → `0`, claves índice de array (JavaScript las ordena primero), sustitutos sueltos, > 128 niveles, `1e400` (`Infinity` → `null` en `JSON.stringify`) |
| A-127 | `parseEvent` de Node con un BOM al principio y con un byte `0xff` dentro de un valor | `new TextDecoder()` **se come el BOM** y **sustituye** `0xff` por U+FFFD: ambos parseaban como JSON válido, y Rust (`serde_json`) los rechazaba (`MALFORMED_JSON`). Con `fatal: true, ignoreBOM: true`, `MALFORMED_JSON` en los dos |
| A-128 | `parseEvent` con un atributo **no obligatorio** de tipo equivocado (`subject: 5`, `causationid: 7`, `traceparent: 5`, `dlqattempts: "1"` o `1.5` o `-1`, `dlqreason: "x"`…, 15 casos) | Node los **aceptaba y propagaba**; Rust, Java y .NET: `INVALID_ATTRIBUTE_TYPE`. Ahora Node también, después de todos los demás códigos de §3.1 (el orden es del contrato) |
| A-129 | Lo que el arnés cruzado de rpc (PR #29) vio en Node y Rust fuera de sus vectores | Con una clasificación inválida y un `data` que no es objeto, Node daba `INVALID_RPC_CALL` y el arnés de Rust `INVALID_DATACLASSIFICATION` (convertía la clasificación antes de llamar al SDK); `rpc-error` con un error mal formado era `TypeError` en Node (ahora `INVALID_RPC_CALL`); Rust no validaba la operación en `rpc-error` y escribía `tracestate` en la respuesta y el error, que §3.2 no prevé. Alineado, con 12 vectores `ajuste-rpc-*` que fallan antes y pasan después (mutantes: 11 de 11 detectados) |
| A-130 | `node conformance/cross-sdk.mjs --only node,rust --exigir state,rpc` con los 100 `rpcVectors`: los 4 sobres de §3.5, los 20 vectores de operación y los 14 de timeout del caso, y 62 más (petición sin `aggregateId` y nacida de otro evento, `v2`, UTF-8 y escapes, `retryAfterMs: 0`, el orden de §4.1 paso 0, 25 de sintaxis y dominio reservado de la operación, los tipos del timeout) | **100 de 100 idénticos** en Node y Rust a la primera ejecución y sin tocar ningún SDK; los 25 generales y los 87 de estado siguen idénticos. Los 4 sobres, con su SHA-256 y su longitud (668, 703, 677 y 791 bytes). Lo que la spec dice del sobre, calculado **sin llamar a ningún SDK**, se cumple en la salida de la referencia: el orden normativo de los atributos y `data` el último, el `type` y el `dataschema` derivados de la operación (`…request.v2`, `…/reply/2.0.0.json`), lo que hereda la respuesta y el error, el error `internal` con las claves de `data` en orden, y ni `subject` ni `partitionkey` sin `aggregateId`. La ejecución pasa de 25 s a 47 s |
| A-131 | 16 mutaciones del **código** de los SDKs, en una copia fuera del repo (`sdk-node/src/rpc.ts`, `protocol.ts`; `sdk-rust/src/rpc.rs`, `protocol.rs`), cada una con el cruzado completo | **16 de 16 detectadas** (exit 1). Node: `correlationid` de respuesta y error = `request.id` (2 vectores); `retryAfterMs: 0` perdido por un `&&` (1); patrón con ceros a la izquierda `v0*[1-9]` (1: `rpc-operacion-major-cero-a-la-izquierda`); `!timeoutMs` en vez de `=== undefined` (4: `0`, `null`, `false` y `""`); `subject: ""` sin `aggregateId` (1); dominio reservado por **prefijo** (2: `states`, `systems`); `dataschema` siempre `1.0.0` (2: los dos `major-2`); escapar el no-ASCII (13, entre ellos los 3 ejemplos de la spec con acentos); `causationid` tras `partitionkey` (1: solo `rpc-request-nace-de-otro-evento`, por el orden normativo); el tenant de la respuesta fijo (los 2 controles). Rust: `retryAfterMs: 0` (1), `correlationid` (2), ceros (2), timeout recortado a 25 000 (3), dominio reservado por prefijo (2), tenant fijo (los 2 controles). **12 de las 16 las notan solo vectores añadidos**: ni los 4 ejemplos de la spec ni los 34 del caso las ven |
| A-132 | Los 14 mutantes del runner (`--mutant`): los 7 de estado y los 7 nuevos (`rust-rpc-un-byte`, `rust-rpc-timeout-recortado`, `rust-rpc-dominio-reservado-aceptado`, `rust-rpc-correlationid-de-la-peticion`, `rust-sin-rpc-operation`, `python-declara-rpc`, `rust-no-declara-rpc`) | 12 **fallan con exit 1** y 2 pasan (exit 0) con `N/A: no declara state` y `N/A: no declara rpc`. `rust-rpc-un-byte` falla en los 4 ejemplos de la spec y en todos los vectores de bytes (22); `rust-rpc-timeout-recortado`, en 9 de timeout; `rust-rpc-dominio-reservado-aceptado`, en 10; `rust-rpc-correlationid-de-la-peticion`, en **exactamente 2** (los dos `hereda-correlationid`) y en **ninguno** de los 4 ejemplos, donde `correlationid` e `id` valen lo mismo; `python-declara-rpc`, en los 100 con `UNSUPPORTED_OP` del arnés real; `rust-sin-arnes-registrado`, ahora una vez por capacidad |
| A-133 | 17 estropeos de una copia del caso, de la spec (§3.5), de `vectors.json` y de `protocol.json` → `rpc` (un byte de un sobre en la spec, un SHA-256 o una longitud del caso, un `event` que ya no son sus bytes, una operación o un timeout del caso sin vector, un límite o una operación válida o inválida de `protocol.json` sin vector, un id repetido, un `differsFrom` roto…) | Los 17 hacen **abortar** al runner con exit 2 y la causa (`vectors.json y cases/cross-sdk-rpc-envelope.json ya no coinciden: …`) antes de ejecutar ningún SDK |
| A-134 | Los arneses de Node y de Rust con 146 entradas fuera de los vectores: 42 operaciones, 28 timeouts, 29 peticiones y 47 respuestas y errores | Operaciones y timeouts: **70 de 70 idénticos** (`v10`, `v01`, dígitos árabe-índicos, ancho completo, NUL, U+00A0, CR LF, versiones de 20 dígitos aceptadas por los dos, `RESERVED_DOMAIN` antes que la forma incluso con `rpc` solo). 32 divergen, todas en la construcción y ninguna en un vector: **nuevas** frente a A-95, (a) clasificación inválida **y** `data` que no es un objeto: Node `INVALID_RPC_CALL` (el orden de §4.1) y Rust `INVALID_DATACLASSIFICATION`, porque su **arnés** convierte la clasificación antes de llamar al SDK; (b) `rpc-error` con una operación reservada o mal formada: Node la rechaza, Rust construye el error; (c) `tracestate` en una respuesta: Rust lo escribe, Node lo ignora; (d) `retryAfterMs: null` o una clave de más en el `error`: Node `TypeError`, Rust lo acepta y lo descarta. Ya en A-95: versión mayor > 2^53 en el `type`, `message` de 501 emojis, `id`/`source`/`tenantId` vacíos, `time` no canónico, `TypeError` frente a `INVALID_RPC_CALL` |
| A-135 | Declarar `rpc` para Node y Rust en `protocol.json` → `capabilities` | `check-sdk-codes.mjs`: los seis códigos son literales en el código y en la evidencia de los dos SDKs (45 → 57 códigos comprobados), y su autocomprobación pasa de 83 a 89 mutaciones (la evidencia de `rpc` de cada SDK: que exista, que nombre `RPC_TIMEOUT`, que se cite), todas detectadas. **Una evidencia contradecía la declaración**: `sdk-node/test/rpc.test.ts` afirmaba «este SDK todavía NO la declara» y fallaba al declararla; ahora afirma que la declara con esos dos ficheros (197 de 197 pasan) |
| A-140 | El ciclo de §12.9 con los SDKs REALES de Node y de Rust, cada instancia un proceso que usa solo la API pública, bajo los permisos GENERADOS de `examples/services.json` y tras `flux provision`: dos instancias de crm-api atienden `obtener`, facturacion-api hace 100 peticiones concurrentes, se para cada instancia con `Responder.stop()` y se llama 7 veces | **100 de 100 respondidas**, 0 violaciones en el log del servidor, reparto al azar (Node 52/48 y 55/45; Rust 49/51) y **exactamente 100 ejecuciones del handler entre las dos** (cada petición, UNA instancia); con la instancia 2 sola, todo va a ella. Al parar ambas: **`RPC_UNAVAILABLE` en 7 de 7**, mediana **0,9 ms** (máx 2,2 ms) con Node y **0,5 ms** (máx 0,8 ms) con Rust; la parada ordenada tarda ~26 ms en Node (incluye su margen de 25 ms) y <1 ms en Rust. Con la mediana de 7 y no con una sola medición: una sola se tuerce con la carga. Casos S30 (Node) y S31 (Rust) |
| A-141 | El mismo ciclo quitando CADA permiso concedido (una variante de las de S27 por permiso), con cada SDK | **Sin publicar en la operación**: `PERMISSION_DENIED` con el subject en **4 ms** (Node) y **1,2 ms** (Rust: escucha el `-ERR` de la conexión, porque `async-nats` solo daría un timeout, A-72), un `Publish Violation` en el servidor y 0 ejecuciones en el dueño. **Sin su inbox privado**: con Node falla **`connect()`** (`PERMISSION_DENIED`, la suscripción `_INBOX.facturacion-api.<nuid>.*` denegada: `$JS.API.INFO` abre el buzón único); con Rust `connect()` pasa y falla **la primera llamada** (1,1 ms): dos formas de fallar rápido y con el motivo, ninguna un timeout. **Dueño sin `rpc.clientes.>`**: `respond()` lanza `PERMISSION_DENIED` con el subject exacto de la operación (no arranca mudo). **Dueño sin `allow_responses`**: `respond()` arranca, el handler se ejecuta, quien llama ve `RPC_TIMEOUT` a los 1502 ms, el servidor anota un `Publish Violation` sobre el inbox de quien llama y **el SDK lo registra** (el de Node: «el broker denegó publicar en `_INBOX.facturacion-api.>`…»; el de Rust, con otro texto, también con la pista de `allow_responses`). **Un servicio de solo llamada** (pedidos-api): su ACL generada es solo `_INBOX.pedidos-api.>`, sin `rpc.…` ni `allow_responses`; recibe la respuesta por su inbox y no puede atender una operación de `clientes` (`PERMISSION_DENIED`). Casos S30 y S31 |
| A-142 | A-101 con los SDKs reales: un servicio que consume por **pull** (con 40 eventos de tráfico) y uno que observa **estado** con `watch`, cada uno llamando por la misma conexión a una operación sin dueño (7 llamadas), con Node y con Rust; y las suscripciones de cada conexión **vistas en el broker** (`/connz?subs=detail`) | **`RPC_UNAVAILABLE` en 7 de 7** en las cuatro combinaciones: mediana **1,0–1,2 ms** (máx 4,7 ms) con Node y **0,5–0,7 ms** (máx 1,7 ms) con Rust, también con el tráfico del pull en curso. En el broker, de cada conexión **una sola suscripción casa con el `reply`** de una petición suya: el buzón único de la librería (`_INBOX.<servicio>.<nuid>.*`, que las dos abren en la primera petición); el pull consumer usa `_INBOX.<servicio>.<nuid>` (exacto, un token menos) y no casa. **Con SDKs estropeados a propósito** —una suscripción `_INBOX.<servicio>.>` en `connect()`, en el pull de `subscribe()` o en `state.watch()`— las 7 llamadas dan `RPC_TIMEOUT` (a los 2 s del timeout puesto) y casan dos suscripciones: el caso falla **solo en los pasos que toca** (el mutante del pull no rompe el `watch`, y al revés). El riesgo era real y no se materializa en ninguno de los dos SDKs. Casos S32 (Node) y S33 (Rust); mutantes de `conformance/security/mutantes-sdk.mjs` |
| A-143 | `allow_responses: { max: 1, expires: 30s }` generado con el SDK de Node y un responder cuya conexión publica **dos** veces cada respuesta (parche sobre la librería de NATS que el SDK usa: con la API pública no hay forma de contestar dos veces); 5 peticiones, y el mismo flujo con un dueño normal de control | Quien llama recibe **5 respuestas, una por petición**; el broker deniega **la segunda de cada una** (5 `Publish Violation` sobre `_INBOX.facturacion-api.<nuid>.<token>` en su log, ni una más después) y el SDK del dueño lo **registra** (una vez por subject: «el broker denegó publicar en `_INBOX.facturacion-api.>`», con la pista de `allow_responses`); el servicio sigue sirviendo. Control: 5 de 5 y 0 violaciones. Con `max: 3` o con un permiso de publicación sobre inboxes en el generador, la segunda entra y el caso falla (mutantes `allow-responses-max-3` y `owner-publishes-on-inboxes`). Solo Node: `async-nats` no expone la conexión, y el registro de una respuesta denegada del SDK de Rust lo cubre A-141. Caso S34 |
| A-144 | Interoperabilidad, llamada básica: Node llama a Rust, Rust a Node y las dos de control, bajo los permisos generados; el dueño conecta con el tenant `acme` y quien llama con `globex`; llamadas con `tenantId` explícito `initech` y `acme`, con `aggregateId`, con `campana: "Otoño café ñ ✓"`, y 50 concurrentes | **Las cuatro combinaciones pasan**: el dueño ve el tenant de quien llama (no filtra por el de su `connect()`, §5.6), el `aggregateId` y el UTF-8 literal; la correlación propia (`correlationid` = `id`); 0 violaciones; y quien llama acepta cada respuesta (las cinco comprobaciones de §4.3), también con un `tenantid` distinto por llamada. 50 de 50 contestadas en 32–65 ms. Caso I1 |
| A-145 | Interoperabilidad, errores: el handler del dueño lanza un RETRYABLE (`HTTP_503`, `retryAfterMs: 5000`), un PERMANENT con código, ambos sin código, un 503 y un 404 de una dependencia, un `ECONNRESET`, una excepción desconocida con un secreto y una ruta en su texto, una respuesta de 1,1 MB y algo que no es un objeto | **Clase, `code`, `message` y `retryAfterMs` cruzan intactos** en las cuatro combinaciones: sin código, `RETRYABLE` y `PERMANENT`; los del clasificador (`HTTP_503`, `HTTP_404`, `ECONNRESET`) con mensaje genérico y sin el texto de la excepción; **lo desconocido: `permanent` `UNKNOWN`, «error interno del servicio»**, sin el secreto —que SÍ queda en el log de quien responde con el `id` de la petición—; la respuesta de 1,1 MB: **`RPC_MESSAGE_TOO_LARGE` en ~40 ms** con el límite (1048576), no un timeout de 5 s; lo que no es un objeto: `INVALID_SCHEMA`. **Una divergencia menor, sin efecto en el contrato**: el mensaje genérico de un PERMANENT que reconoce el clasificador es «una dependencia rechazó la operación» en Node y «la operación no se pudo completar» en Rust (la spec solo fija «genérico» y da el ejemplo del retryable). Caso I2 |
| A-146 | Interoperabilidad, firma Ed25519 con claves PEM reales: los dos en `require`; quien llama sin firmar y el dueño en `require`; el dueño sin firmar y quien llama en `require`; el dueño sin la clave pública de quien llama; el dueño con una clave equivocada para quien llama | **`require` en los dos sentidos pasa** en las cuatro combinaciones: los bytes que firma uno los verifica el otro. Los tres rechazos llegan como error `permanent` con SU código —`MISSING_SIGNATURE` (el handler **no** se ejecuta: 0 ejecuciones), `UNKNOWN_SIGNING_KEY`, `INVALID_SIGNATURE`— y una respuesta sin firma la rechaza quien llama con `MISSING_SIGNATURE`. No se probó `STALE_REQUEST` entre SDKs: la API pública no deja fijar el `time` de la petición. Caso I3 |
| A-147 | Interoperabilidad, parada y reintentos: el dueño para con `Responder.stop()` y quien llama del otro SDK llama 7 veces; y una llamada con `timeoutMs: 250, retries: 2` a un dueño que tarda 900 ms | **`RPC_UNAVAILABLE` retryable en 7 de 7**, mediana de pocos ms, en las cuatro combinaciones. Con los reintentos el dueño recibe **tres intentos con el MISMO `id`** (`uniqueRequestIds` = 1) y quien llama acaba con `RPC_TIMEOUT`: el reintento reutiliza el `id` y quien responde puede deduplicar. Casos I4 e I5 |
| A-148 | Mutantes: cada caso nuevo DEBE poder fallar. Del **generador** (`mutantes.mjs --sdk`: los mismos mutantes de siempre, ahora con S30 —el ciclo con el SDK de Node— y S34 como los casos que deben fallar): los 11 que no son de `expires` (esos 2 duran ~1 min cada uno y no los ve S30). De los **SDKs** (`mutantes-sdk.mjs`, copia del SDK con UN cambio de texto): una suscripción `_INBOX.<servicio>.>` en `connect()`, en el pull de `subscribe()` y en `state.watch()` (Node) y en `connect()` y en el pull (Rust); una respuesta que no hereda el tenant (Node y Rust); el texto de una excepción desconocida reenviado (Node y Rust); un reintento con otro `id` (Node); un responder de Node que no verifica la firma | **Todos detectados**: 11/11 del generador y 11/11 de los SDKs, cada uno haciendo fallar **exactamente** los casos que declara (el del pull rompe el paso del pull y no el del `watch`, y al revés; el de la firma, los tres rechazos). Sin mutar, los mismos casos pasan: sin esa comprobación un fallo no probaría nada. Un ancla que ya no aparece en el SDK es un error, no un mutante que «no cambia nada y pasa». Los de Rust se compilan en una copia del `target/` (~30 s cada uno): `mutantes-sdk.mjs` completo, 5 min 26 s |
| A-149 | Coste y robustez: la suite de seguridad completa (S1–S34), la de interoperabilidad (I1–I5 × 4 combinaciones = 20 casos) y los casos con SDKs repetidos con la CPU saturada (seis bucles ocupando los cuatro núcleos) | S1–S29: **113 s**; S1–S34: **121–123 s** (S30–S34 cuestan ~8 s: cada agente es un proceso que arranca en ~0,2 s, y el participante de Rust se compila una vez, 3–15 s). I1–I5: **18 s** (31 s con carga). Por eso la interoperabilidad y los mutantes de SDK van en un job de CI propio, que corre en paralelo y no alarga el de seguridad. **Robustez: 10 iteraciones seguidas de (S30–S34 + los 20 casos de interop) con la CPU saturada, 0 fallos.** Lo que lo hace estable: los tiempos se miden **dentro del agente** (no con el arranque del proceso), la latencia de `RPC_UNAVAILABLE` es la mediana de 7 llamadas, y un paso que cuenta lo que el servidor anotó espera a que su log deje de crecer (llega por otra tubería que la respuesta) |
| A-150 | Un solo proceso Node con tres `connect()` del SDK (`tienda-web`, `catalogo-web`, `pasarela-web`), cada uno con SU nkey, contra la ACL que genera `gen-acl.mjs` (clientes de borde `"via": "gateway"`) y un dueño nativo que atiende `precios.tarifa.v1.calcular`; 100 peticiones concurrentes repartidas entre dos conexiones de la misma identidad; y una conexión de `catalogo-web` que intenta suscribirse al inbox de otro | **Funciona sin permiso especial.** `tienda-web` (con `calls`) obtiene su respuesta; `catalogo-web` (sin `calls`) recibe **`PERMISSION_DENIED` del broker en 1 ms**, sin que el dueño llegue a ejecutar nada (101 ejecuciones = 1 + 100, ninguna de la denegada); las 100 concurrentes reciben **cada una la suya** (`eco` coincide); `pasarela-web` no puede publicar en `pedidos.>` (el SDK ni llega a publicar: `STREAM.INFO.EVT_PEDIDOS` denegado); `_INBOX.tienda-web.>` y `_INBOX.>` desde otra identidad: `Permissions Violation for Subscription`; cerrar una conexión no afecta a las demás. Es lo que hace que el gateway pueda alojar N servicios: cada uno es su propia identidad, y **el broker deniega aunque el gateway se equivoque** |
| A-151 | Servidor `node:http` (Node 22.23.5); el cliente cierra el socket a los 100 ms de una petición cuyo handler tarda 800 ms | **El handler no se entera**: termina, el efecto se aplica **una vez**, `res.on('close')` llegó con `writableFinished: false` y `destroyed: true`, y `res.writeHead/end` después **no lanzan**. Un `rpc` HTTP que el cliente abandona sigue ejecutándose en el dueño: es la ambigüedad de `RPC_TIMEOUT` (11-request-reply.md §13), no un fallo del gateway |
| A-152 | El límite de cuerpo de `node:http`: un `Content-Length` de 50 MiB con respuesta `413` inmediata, con y sin `Connection: close` + `req.destroy()` al terminar de escribirla; un cuerpo *chunked* sin longitud declarada; y un `data` de ~1 MiB publicado con el SDK | **Sin cerrar la conexión, Node lee y descarta los 52 428 800 bytes declarados** aunque ya haya respondido `413` (el cliente llegó a enviar 55 967 744 en 1,5 s); con `Connection: close` y `destroy()` lee **65 481** y la conexión se cierra. *Chunked*: se corta a **9 090 bytes** del límite (granularidad del trozo). El sobre añade ≈ **425 bytes**: `data` de 1 047 673 bytes cabe (evento de 1 048 098), uno de 1 048 473 no (`EnvelopeError`, sin `code`: «supera el límite de 1048576»), aunque el HTTP esté por debajo de 1 MiB |
| A-153 | Clientes lentos contra `node:http` (Node 22.23.5): `headersTimeout = 500`, `requestTimeout = 1000`, con el `connectionsCheckingInterval` por defecto y con 100 ms; una conexión que no envía nada; y `server.timeout = 1000` con un handler de 2500 ms | Los valores por defecto de Node: `headersTimeout` 60 000, `requestTimeout` 300 000, `keepAliveTimeout` 5000, `maxHeaderSize` 16 384. **`headersTimeout` y `requestTimeout` solo se comprueban cada `connectionsCheckingInterval` (30 000 ms por defecto)**: con él, ni cabeceras ni cuerpo a cuentagotas se cortan en 3,7 s; con 100 ms, `408` y cierre a los **597 ms** (cabeceras) y **1103 ms** (cuerpo). **Una conexión muda no la corta ninguno**; `server.timeout = 1000` la cierra a los 1004 ms, **pero también mata a los 1003 ms una petición legítima cuyo handler tarda 2500 ms** (mide inactividad del socket mientras se espera al broker): por eso ha de superar el timeout máximo del `rpc` (25 s) |
| A-154 | `crypto.timingSafeEqual` con buffers de longitud distinta, y `Buffer.from(x, 'hex')` con hexadecimal impar o inválido | `timingSafeEqual` **lanza** `RangeError ERR_CRYPTO_TIMING_SAFE_EQUAL_LENGTH`: comparar el token tal cual filtra su longitud o rompe; se comparan los **SHA-256** (siempre 32 bytes). `Buffer.from('abc', 'hex')` da **1 byte** y `Buffer.from('zz', 'hex')` **0**, sin error: una firma en hexadecimal se valida con `^[0-9a-f]{64}$` **antes** de decodificarla |
| A-155 | HMAC-SHA256 de `t + "." + cuerpo` con Node `crypto`, con `openssl dgst -sha256 -hmac` y con Python `hmac`; y el vector publicado por GitHub («`It's a Secret to Everybody`» sobre «`Hello, World!`») | Las **tres implementaciones coinciden** en los tres vectores de `edge.delivery.signature.vectors` (incluido un cuerpo de 549 bytes con `Málaga`: el HMAC es sobre bytes UTF-8) y Node da `757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17` para GitHub, el valor de su documentación |
| A-156 | El `id` determinista (UUIDv7 con los ms del hecho y los 74 primeros bits del SHA-256 de `<source>`, una barra vertical y la clave) con 100 000 claves, comprobado con la librería `uuid` y, de forma independiente, con Python (`hashlib`, `int.from_bytes`) | **100 000 claves → 100 000 ids distintos, 0 inválidos** (`validate` y `version() === 7`); los 7 vectores coinciden con Python; el instante 0 y 2^48 − 1 dan UUIDv7 válidos; un milisegundo más cambia solo los 48 bits de tiempo y ordena como el instante; la misma entrada da siempre el mismo id |
| A-157 | `publish(…, { externalKey, time })` 3 veces con el mismo hecho contra `EVT_PAGOS` (`duplicate_window` 120 s); después el stream con `duplicate_window` de 1 s, una cuarta publicación a los 1,5 s, y un consumidor que deduplica por `id` | **Dentro de la ventana, UN mensaje** (los tres ids son iguales y JetStream descarta los repetidos). **Fuera, DOS mensajes**: el consumidor recibe **2 entregas y aplica 1 efecto**. Por eso el `id` estable importa más que la ventana: la ventana es una optimización, la deduplicación del consumidor es la garantía |
| A-158 | Un consumidor de `inventario.stock.v1.ajustado` cuyo handler lanza `RetryableError` con `retryAfterMs: 1000` en la primera entrega (lo que hace una entrega HTTP ante un `503` con `Retry-After: 1`) | Segunda entrega a los **1004 ms** (la primera, a los 3 ms): el `nak(delay)` se honra **en el primer reintento**. Sin `Retry-After`, el SDK usa `backoff[0]` = 30 s |
| A-159 | El mismo consumidor, con el handler lanzando `PermanentError` (`HTTP_400`) | **Una sola entrega** (1 ms) y un mensaje en `DLQ_INVENTARIO`: `dlqreason: permanent`, `dlqattempts: 1`, `dlqerror: "HTTP_400: …"`, `data` el último atributo |
| A-160 | El mismo consumidor, con una regla de clasificación (`ConnectOptions.classifier.rules`) que devuelve `{ class: RETRYABLE, code: "HTTP_500", maxAttempts: 2, retryAfterMs: 1000 }` para un 500 | **Dos entregas** (a 1 ms y a 1003 ms) y a la DLQ: `dlqreason: retryable`, **`dlqattempts: 2`**, `dlqerror: "HTTP_500: …"`. El presupuesto acotado de lo desconocido (04-errors.md §2.1) se puede expresar con una regla de la aplicación, sin tocar el SDK ni `max_deliver` |
| A-161 | El cliente HTTP de salida con `node:http`/`node:https` (sin seguir redirecciones, plazo total con un temporizador) contra un servidor que redirige, uno que no contesta, uno que manda cabeceras y un cuerpo que no termina, un `503` con `Retry-After: 7`, un puerto cerrado, un nombre que no existe y servidores TLS con certificado autofirmado, con otro nombre y un puerto que no habla TLS | `302`: **estado y `Location` sin seguirla** (9 ms). Sin respuesta: error propio `PLAZO` a los **501 ms** de un plazo de 500. Cabeceras y cuerpo eterno: **el estado llega a los 2 ms** y se puede descartar el cuerpo. `503`: `retry-after: '7'`. Puerto cerrado: `ECONNREFUSED` en 0 ms. Nombre inexistente: `ENOTFOUND`. TLS: `DEPTH_ZERO_SELF_SIGNED_CERT` (autofirmado sin CA), `ERR_TLS_CERT_ALTNAME_INVALID` (SAN que no es) y `EPROTO` (TLS a un puerto HTTP); con la CA, `200` |
| A-162 | Parada de un servidor `node:http` con una petición de 800 ms en vuelo y una conexión `keep-alive` ociosa: `server.close()` solo, y `server.close()` + `Connection: close` en las respuestas durante la parada + `closeIdleConnections()` | Con `close()` solo: deja de escuchar (`ECONNREFUSED` en 1 ms), la petición en vuelo **termina con `200` pero con `connection: keep-alive`**, y `close()` **no termina hasta los 6701 ms** (800 ms + el `keepAliveTimeout` de 5 s). Con `Connection: close` y `closeIdleConnections()`: la respuesta sale con `connection: close` y `close()` termina a los **703 ms**, en cuanto acaba la petición |
| A-163 | El gateway arrancado de verdad, con un canario en el `data` de un evento `confidential`, de un `put` de estado, de una llamada `rpc` y de un webhook, más errores que podrían citarlo (JSON roto, clave inválida) | **El canario no aparece en NINGUNA línea del registro** (el del gateway y el `logger` del SDK, que se le conecta) **ni en el cuerpo de un error**; tampoco el token, la firma ni los secretos. Lo que sí queda: cliente, ruta, estado, duración, `id` del evento y `tokenId`. Lo garantiza una **lista blanca** de campos, no una lista negra: lo que no está en ella no sale. Caso: `e2e-entrada` «`data` no se registra NUNCA» |
| A-164 | Qué ve el servidor NATS cuando el gateway pide algo que el cliente no tiene concedido (un `request` a una operación sin `calls`, un `put` ajeno, un `DIRECT.GET` de otro tenant, publicar en un dominio ajeno) | Cada denegación queda en el log del **propio nats-server** como `[ERR] … "v3.4.0:nats.js:<servicio>@<entorno>" … Publish Violation - Subject "…"`: **dice QUIÉN** (el nombre de conexión lo pone el SDK con el servicio) y qué subject. El gateway devuelve `403 PERMISSION_DENIED` en milisegundos y **el dueño no llega a ejecutar nada**. Es lo que permite afirmar que lo deniega **el broker y no solo el gateway**: las pruebas cuentan las líneas del servidor |
| A-165 | `tienda-web` con `tenants: [acme, globex]` en `gateway.json` (el gateway lo admite) pero confinada a `acme` por su `watches` en el manifiesto; `GET /v1/state/…` con `Flux-Tenant: globex`; y `catalogo-web` con `Flux-Tenant: initech`, que no tiene declarado | `initech`: **`403 EDGE_TENANT_NOT_ALLOWED` del gateway** (nombra los tenants del cliente). `globex`: el gateway **lo deja pasar** y **el broker lo deniega**: `403 PERMISSION_DENIED` con una violación en el log del servidor (el confinamiento por tenant del estado es del broker: A-14, A-38). El gateway **no puede ser más permisivo que el broker** aunque su configuración lo sea |
| A-166 | `iniciarGateway` con dos clientes en paralelo (`Promise.all`), uno con credenciales que el broker no acepta | **Con `Promise.all` se fuga la conexión del cliente bueno**: el primer fallo abandona el arranque mientras la otra conexión sigue en vuelo, y al terminar **nadie la cierra** (la prueba `abiertos.length >= 1` fallaba una de cada pocas ejecuciones). Con `Promise.allSettled` y cerrando las que sí conectaron, ninguna queda abierta y el error es `CONNECTION_REJECTED` (`reason: auth`). Hallazgo del propio gateway, no del broker |
| A-170 | **Coste por llamada del SDK de Node** (`bench/`, escenario C): `bus.request`/`respond` frente a `node:http` con keep-alive y frente a core NATS sin SDK, mismo broker y permisos. Un perfil de CPU (`node --cpu-prof`) de quien llama y de quien responde, y un microbenchmark de `activeTraceparent()` (`sdk-node/src/context.ts`), que `publish`, `state.put`/`delete`, `request` y `respond` invocan en cada llamada | **`activeTraceparent()` hace `await import("@opentelemetry/api")` en cada llamada**: sin el paquete instalado cada una recorre la resolución de módulos de Node (`internalModuleStat`, `getPackageScopeConfig`, `readPackageJSON`, un `NodeError` que se descarta) — **85 µs por llamada** (87.6 µs de CPU) frente a **2.6 µs** con el módulo resuelto (microbenchmark de 20 000 llamadas), y en un perfil de C a concurrencia 16 esas funciones son ~35–40 % del tiempo de los dos procesos. Con el import resuelto (un gancho de resolución que no toca el SDK: `bench/lib/otel-stub-hook.mjs`) la **CPU por llamada baja de 497 a 169 µs y el rendimiento sube de 2 399 a 6 924 llamadas/s** a concurrencia 16 (corrida completa, máquina cargada; en una sonda con la máquina en calma: de 448 a 164 µs y de ~4 800 a 13 500 llamadas/s). Referencias a la misma concurrencia: core NATS sin SDK 64.6 µs y 18 113 llamadas/s; HTTP keep-alive 51.6 µs y 19 859 llamadas/s. Afecta a todo servicio **sin** `@opentelemetry/api` instalado, que es el de por defecto (dependencia opcional: AGENTS.md §9); un publicador a 10 000 eventos/s gastaría ~0.85 núcleos solo en esto. **No se ha parcheado el SDK**: se anota. Arreglo evidente: resolver el import una vez y cachear el resultado |
| A-171 | `gen()` de `scripts/lib/nats-harness.mjs` (lo usa `dev-secure.mjs`) con manifiestos grandes: 100, 300 y 1 000 servicios | La salida de `gen-acl.mjs` pesa **~1.06 KB por servicio** (110 KB, 323 KB y **1 059 738 B** truncados) y `spawnSync` corta en su `maxBuffer` por defecto (1 MiB): con 1 000 servicios `gen()` devuelve `codigo: null` y la salida cortada, y `dev-secure.mjs` falla con «gen-acl.mjs falló» sin motivo. El límite práctico es ~990 servicios. El banco usa su propio `execFile` con `maxBuffer` de 1 GiB (`bench/lib/entorno.mjs`); `gen-acl.mjs` en sí funciona con 1 001 servicios y `flux provision` crea sus 1 001 durables en 1.9 s |
| A-172 | Perfil de CPU de `nats-server` (`prof_port` y `go tool pprof`, 12 s) durante el escenario B con N = 100 consumidores durables y 10 hechos/s | **El 69 % de la CPU del servidor es `consumerFileStore.flushLoop → writeState → writeAtomically`**: por cada consumidor, abrir un fichero temporal (41.5 %), escribirlo y renombrarlo (21 %) para persistir su estado (confirmaciones y entregas); la red (`readLoop`, `writeLoop`, `flushOutbound`) es ~10 %. 2.53 s de CPU en 12 s para ~12 000 entregas: ~0.2 ms por entrega. Un perfil anterior (plano) daba el 67 % en `Syscall6`. El coste es **por consumidor y por cambio**, no por byte: crece con N × (tasa de eventos) y es lo que hace que fan-out por durables cueste 1.5–2.8× la CPU de N webhooks (A-175) |
| A-173 | El mismo escenario con los durables recreados con **`mem_storage: true`** (estado del consumidor en memoria; 3 repeticiones intercaladas de cada variante, máquina cargada, 0 entregas perdidas): `node bench/diagnostico/consumidores-en-memoria.mjs [a\|b]` | **B** (N = 100, 600 hechos/min): `nats-server` de **35.6 a 8.2 ms de CPU por hecho (0.23×)** y total de 42.8 a 15.4 (**0.36×**). **A** (N = 100, 60 cambios/min, `state.watch`): de 40.3 a 11.7 (**0.29×**) y de 56.6 a 28.9 (**0.51×**). **No es una recomendación**: `mem_storage` pierde el estado del consumidor si el servidor reinicia (reentregaría desde el principio del stream, o, con `last_per_subject`, la foto completa). Para `state.watch` (foto + cambios, handler idempotente por diseño) podría ser aceptable; para eventos, no sin pensarlo. Es una decisión del dueño del protocolo y está medido lo que cuesta no tomarla |
| A-174 | `connect()` del SDK de Node cuando el broker cierra con `-ERR 'Authentication Timeout'` (no recibió el `CONNECT` en `auth_timeout`, 2 s por defecto). Visto una vez con la máquina a 19 de carga en 4 núcleos (B, N = 1 000); reproducido sin carga con un proxy que retrasa 400 ms el `CONNECT` y `auth_timeout: 0.1` (`node bench/diagnostico/auth-timeout.mjs`) | **Lanza `ConnectionRejectedError` (motivo `auth`, PERMANENT) con «el broker rechazó las credenciales (Authentication Timeout). Reintentar no lo arregla: revisa `credentials`» a los 215 ms**, aunque la credencial es correcta y con un `auth_timeout` mayor el mismo retraso conecta (1.6 s). `permanentConnectError` (`sdk-node/src/security.ts`) clasifica **todo** `AuthorizationError` de la librería como permanente, y un timeout de autenticación es **transitorio** (CPU o red saturadas). Un servicio que arranca con el broker saturado —o 1 000 que reconectan a la vez— no reintenta: se cae. Sin parchear; arreglo: distinguir el mensaje `Authentication Timeout` del `Authorization Violation` y tratarlo como reintentable |
| A-175 | **Resultados del banco** (`bench/RESULTS.md`, corrida completa: 250 repeticiones, 83 min, **con la máquina cargada**: mediana de 1.9 núcleos ajenos de 4 y carga media de 7.6, hasta 30; una repetición falló por A-174). Se fía lo robusto a la carga (CPU por proceso, bytes, mensajes) y se cita lo demás como orden de magnitud | **A** (N = 100, T = 5 s): el sondeo cuesta ~3.2 % de un núcleo **sea cual sea C** (con o sin ETag: con un recurso de 120 B el 304 no ahorra CPU ni bytes) y flux 0.50 % a 1 cambio/min, 1.7 % a 12, 6.2 % a 60 y 36 % a 600: **el cruce está entre 12 y 60 cambios/min**; tiempo hasta enterarse de 2.5 s (T/2) a 3–176 ms (N = 1 … 1 000); a N = 1 flux cuesta 1.2× el sondeo, a N = 10 0.9×, a 100 0.52×, a 1 000 0.79×; bytes 2.2× (12/min) y 8.8× (60/min) los del sondeo; memoria ~900 MB frente a ~320 MB con N = 1 000. **B**: CPU total por hecho de flux 1.5× (N ≤ 10), 2.5× (100) y 2.8× (1 000) la de N webhooks keep-alive, pero la del **productor** baja de 72 a 1.4 ms por hecho con N = 1 000; entrega más lenta (176 frente a 59 ms). **C**: frente a HTTP keep-alive, flux hace 5.6–19× menos llamadas/s y gasta 6–21× más CPU por llamada, mueve 5.5× más bytes (2 172 frente a 395 B); core NATS sin SDK, 0.65–1.3× (3.5× a concurrencia 1); flux con OpenTelemetry presente, 1.7–3.3× (A-170). Con TLS los cocientes se mantienen (C: 5.9×). **Validación del propio banco:** `bench/autoprueba.mjs` estropea el banco a propósito —sondeadores sin keep-alive, un servidor que ignora `If-None-Match`, un cliente saturado, un receptor que falla una de cada tres, un consumidor que se traga los eventos, un «keep-alive» que no lo es— y los **6 sabotajes se detectan** (y los 3 controles pasan); con las comprobaciones de keep-alive anuladas a propósito la autoprueba falla; y `comprobar-resultados.mjs` detecta sus 4 mutantes (sección que falta, versión rota, `NaN` en una tabla, tabla sin filas) |
| A-190 | **Go (`nats.go` v1.37.0), Fase 6 (a): la primera conexión con `RetryOnFailedConnect(true)`** ante una credencial rechazada, una CA que no firmó el certificado, un host fuera de los SAN (`127.0.0.2` con un certificado de `localhost` y `127.0.0.1`), TLS exigido sin TLS en el broker y un mTLS sin certificado de cliente | **`Connect()` vuelve en 0–2 ms SIN error y con la conexión en `RECONNECTING`, en los cinco.** Solo la credencial rechazada acaba `CLOSED` (a los ~0,3 s, tras dos intentos con el mismo error, y sin llamar a ningún *handler*: es el *abort* de `processAuthError`); las otras cuatro reintentan **para siempre** y la causa solo está en `nc.LastError()` (`x509: certificate signed by unknown authority`, `certificate is valid for 127.0.0.1, not 127.0.0.2`, `nats: secure connection not available`, `remote error: tls: certificate required`). Ni `ErrorHandler` ni `DisconnectErrHandler` se invocan. Es el patrón de A-24 y A-30: un servicio arrancado y mudo. El SDK de Go **no usa** la opción: su propio bucle (`connectWhenAvailable`). `sdk-go/security_connect_test.go` (`TestH_*`; mutante `retry-on-failed-connect`) |
| A-191 | **Go: la misma primera conexión con `RetryOnFailedConnect(false)`**, y con el broker caído | Los cinco fallos son un **error en 1–3 ms con su causa tipada**: `nats.ErrAuthorization`, `*tls.CertificateVerificationError` (envuelve `x509.UnknownAuthorityError` / `x509.HostnameError`), `nats.ErrSecureConnWanted` y un `*net.OpError` `remote error: tls: certificate required`. Con el broker caído, `nats.ErrNoServers` (distinguible de los cinco). Con un servidor que exige TLS y un cliente **sin** `Secure`, `nats.go` sube a TLS solo con las CA del sistema y da el error de verificación (no texto plano). El bucle del SDK: transitorio = `ErrNoServers`, `ErrTimeout`, `net.Error`, EOF; **lo desconocido no se reintenta** (un bucle sobre un error que no cambia es el servicio mudo otra vez). Un `.creds` real (operador/JWT montado a mano) conecta; con la semilla de otra clave, `CONNECTION_REJECTED`/`auth` |
| A-192 | **Go: cómo entrega `nats.go` una publicación denegada.** `nc.Request` a un subject sin permiso de publicación; y una petición de la API de JetStream (`STREAM.INFO`) sin permiso | `nc.Request` → **`nats: timeout`** a los 1 500 ms; el `-ERR` llega al `ErrorHandler` (`sub == nil`) **~1 ms** después de publicar, como `nats: Permissions Violation for Publish to "rpc.denegado.v1.x.y"`. La de JetStream: `context deadline exceeded` a los 2 000 ms y el mismo aviso asíncrono. **Nunca llega a la operación**: como `async-nats` (A-28), no como `@nats-io/*` (A-21). El SDK compite la petición con el aviso (`guard`): `PERMISSION_DENIED` en ms (< 4 s con el contexto de 20 s; ~0,4 s medidos). Sin el `guard`, mutante `publish-sin-guard` / `stream-info-sin-guard`, la prueba falla |
| A-193 | **Go: una suscripción denegada** (`QueueSubscribe` sobre `rpc.…` con `using queue "svc"`, y `_INBOX.otro.>`) y cómo detectarla sin esperar «un poco» | `QueueSubscribe` **devuelve nil**. El `-ERR` (`Permissions Violation for Subscription to "…" using queue "svc"`) llega al `ErrorHandler` y se escribe **sincrónicamente** en `nc.LastError()` en el lector de la conexión, **antes** de procesar el PONG de un `Flush()`: tras `Flush`, `LastError()` ya la tenía **2 000 de 2 000**; el `ErrorHandler` —una goroutine aparte— **aún no se había ejecutado en 180 de 2 000** (9 %). Un temporizador fijo, o mirar solo el `ErrorHandler`, es una carrera. `Respond` hace `Flush` y mira `LastError` |
| A-194 | **Go: el prefijo de inbox por defecto contra una ACL que solo concede `_INBOX.<servicio>.>`** | `nc.Request` espera su timeout (1 500 ms) **sin error de la petición**: la suscripción del buzón (`_INBOX.<nuid>.*`) es la denegada y solo se entera el `ErrorHandler`. La petición **ya salió** (A-107). `nats.CustomInboxPrefix("_INBOX.<servicio>")` rige el buzón de `Request`, las respuestas de la API de JetStream y las entregas del pull (`jetstream.Consume` usa `nc.NewInbox()`): con él, el ciclo completo bajo la ACL generada deja **0 violaciones** en el log del servidor |
| A-195 | **Go: la sonda del pull** (`$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>` con cuerpo `{`) | El servidor contesta **`400 Bad Request - unexpected end of JSON input` en ~0,3 ms**, sin apuntar la petición como pendiente (`NumWaiting` 0) y sin sacar ningún mensaje del consumidor (`NumAckPending` 0, `NumPending` intacto). Sin el permiso: ninguna respuesta y el aviso `Permissions Violation for Publish to "$JS.API.CONSUMER.MSG.NEXT.…"`. En `nats.go` el primer pull de `Consume()` **sí** se publica sincrónicamente (a diferencia de `async-nats`, A-20), pero su denegación llega por la goroutine del `ErrorHandler`: la sonda propia es la detección determinista. `Subscribe` con el pull quitado falla antes de arrancar nada |
| A-196 | **Go: lo que usa `state` de `nats.go`.** `PublishMsg` con `WithExpectLastSequencePerSubject(n)` y 8 escritores sobre una clave; `DIRECT.GET` por subject de una clave ausente y de un stream que no existe | El conflicto es un `*jetstream.APIError` con **`ErrorCode` 10071** (`wrong last sequence: 1`), **239 de 239 rechazos** con un nodo; el 10164 se reconoce por el código, no por el texto. `DIRECT.GET` de una clave ausente contesta un mensaje con cabecera **`Status: 404`** (226 µs) y sin error; de un stream inexistente, **`ErrNoResponders` en 0 ms** (el `allow_direct` ausente se ve igual: A-32). La presente trae `Nats-Sequence`, `Nats-Msg-Id` y `Nats-Expected-Last-Subject-Sequence`. `CONSUMER.INFO` distingue `10059` (`ErrStreamNotFound`) de `10014` (`ErrConsumerNotFound`): A-48 en Go. Reproducen `TestEstadoEscritoresConcurrentesNoPisanUnValorNuevo` y `TestEstadoSinAprovisionarEsNotProvisionedConLasDosCausas` (`sdk-go/state_integration_test.go`) |
| A-197 | **Go: un durable borrado bajo un `Consume` vivo** (`flux state resync`) | La librería entrega `jetstream.ErrConsumerDeleted` al `ErrHandler` y **para el consumo ella misma, en ~1 ms** (Node, A-36/§5.2: **43 s**). No vuelve a pedir: el SDK **reabre** al recibirlo (`CONSUMER.INFO` y `Consume`, con backoff 100 ms – 5 s y la comprobación de configuración). Reproduce `TestEstadoElWatchReabreElConsumoSiSeBorraElDurable` (`sdk-go/state_integration_test.go`) |
| A-198 | **Go: la parada de quien responde.** 3 peticiones en vuelo (handlers de 300 ms) y dos formas de parar: `sub.Drain()` de la suscripción, y `nc.Drain()` de la conexión | `sub.Drain()`: la suscripción se cierra en 0 ms, una petición nueva da **`no responders` en 0 ms**, y **3 de 3 respuestas llegan**. `nc.Drain()`: la conexión se cierra a los 20 ms, los tres handlers fallan con `nats: connection closed` y quien llamó ve **3 de 3 `timeout`** (A-62, A-83 en `nats.go`). `Bus.Close()` para primero cada `Respond` (`Drain` por suscripción + esperar a los handlers) y solo entonces drena la conexión. Reproduce `TestRPCPararEnOrdenNoPierdeLoQueEstaEnVuelo` y `TestRPCPararConPeticionesEnLaColaLasAtiendeTodas` (`sdk-go/rpc_integration_test.go`) |
| A-199 | **Go: el ciclo de §12.9** de la petición/respuesta bajo los permisos de `gen-acl.mjs` (`pedidos-api` llama, `crm-api` responde; nats-server 2.14.5 con TLS; 4 ejecuciones de cada prueba) | Dos instancias de quien responde **reparten** las 40 peticiones (grupo de cola = el servicio); al parar **ambas**, `RPC_UNAVAILABLE` en **0,36 – 0,44 ms** (también con un `Subscribe` de eventos vivo en la misma conexión: el SDK no abre una segunda suscripción a su inbox, A-101). Sin permiso de publicar la operación, **`PERMISSION_DENIED` en 0,26 – 0,55 ms** (el subject exacto, sin llegar al dueño); sin permiso sobre su inbox, **0,31 – 0,54 ms**; `Respond` sin la suscripción del dueño falla al arrancar en **0,27 – 3,9 ms**. Sin `allow_responses` el handler se ejecuta, quien llama ve `RPC_TIMEOUT` y el dueño lo registra **una vez** (3 respuestas denegadas, 1 línea). Una operación que el servicio no atiende (con permiso `rpc.clientes.>`) da `RPC_UNAVAILABLE` en < 200 ms: la suscripción es exacta (A-64). Reproducen `TestRPCCicloDosInstanciasRepartenYAlPararAmbasRPCUnavailable`, `TestRPCSinPermisoQuienLlamaVePermissionDenied` y `TestRPCUnDuenoSinSuscripcionFallaAlArrancarYSinAllowResponsesLoRegistra` (`sdk-go/rpc_integration_test.go`) |
| A-220 | `basis-company/nats` 1.2.9 con el inbox privado: la ACL de `gen-acl.mjs` concede a un servicio solo `_INBOX.<servicio>.>` (`pedidos-api`, nkey, TLS) y se hace `request()` —`$JS.API.INFO`, un publish por JetStream, una petición a `rpc.…`— con `inboxPrefix: _INBOX.pedidos-api` en la configuración | **Toda petición falla**: `LogicException: Permissions Violation for Subscription to "_REQS.<hex>.*"`. La librería se suscribe a un inbox **escrito a fuego** (`_REQS.` + 32 hex) y la opción `inboxPrefix` no lo toca. `request()` es lo que usan también la confirmación de un `publish` por JetStream y cada llamada a `$JS.API.*`, así que el adaptador `BasisNatsTransport` no puede cumplir `security` — `sdk-php/tests/Integration/BasisCompanyNatsMeasurementsTest.php` |
| A-221 | `basis-company/nats` 1.2.9, TLS contra el broker con TLS de la suite: (a) CA correcta y un certificado que **no cubre** el host (SAN `otro.example`, conectando a `127.0.0.1`); (b) sin `tlsCaFile`, contra una CA desconocida; (c) `tlsCaFile` indicada y un broker **sin TLS** | **Conecta en los tres casos.** (a) `verify_peer_name` está fijo a `false`: no verifica el host. (b) Sin CA, `verify_peer` es `false`: acepta el certificado de cualquiera, y `tls: {}` (las CA del sistema) no existe. (c) **Baja a texto plano**: no hay forma de EXIGIR TLS. Con una CA ajena sí falla (`Failed to connect: Error enabling TLS`). Es lo que `04-errors.md §5.3` pide impedir (`CONNECTION_REJECTED`, `tls`), y no se arregla desde fuera: la verificación está en el `Connection` de la librería — `BasisCompanyNatsMeasurementsTest::testA221…A223` |
| A-222 | `basis-company/nats` 1.2.9, la primera conexión (`03-delivery.md §6.1`) con el reintento por defecto (`reconnect: true`) ante una credencial rechazada y ante una CA que no firmó el certificado | **Falla rápido, no se cuelga y no se queda muda** —lo contrario que `waitOnFirstConnect` (A-24) y `retry_on_initial_connect` (A-30)—: credencial rechazada → `LogicException: Authorization Violation` en **3–11 ms** (el `-ERR` llega al leer la respuesta al `CONNECT`, antes de `processException`, que es lo que reintenta); CA ajena → `Exception: Failed to connect: Error enabling TLS` en **2–5 ms**, más un warning de PHP por stderr. Pero **sin código ni motivo**: son un `LogicException` con el texto del broker y una `Exception` genérica, y `CONNECTION_REJECTED` con su `reason` exige interpretar texto (única justificación de hacerlo: `06-security.md §3.7`). No hace falta bucle de espera propio por esto, sí para distinguir «aún no está» — `BasisCompanyNatsMeasurementsTest::testA224…` |
| A-223 | El cliente propio del SDK (`Flux\Nats\Connection`, TLS + nkey) contra el broker seguro, once situaciones de `connect()` con `waitForBrokerMs: 1500` | Control con la CA correcta: **conecta en ~95 ms**. Credencial bien formada pero desconocida: `CONNECTION_REJECTED` `auth`, **~48 ms**. Sin CA (`tls: []`, CA del sistema): `tls`, **~24 ms**. CA ajena: `tls`, **~3 ms**. Host fuera de los SAN con la CA correcta: `tls`, **~3 ms**. `tls` pedido y broker sin TLS (ni baja a texto plano): `tls`, **~1 ms**. mTLS exigido sin certificado de cliente: `tls`, **~3 ms** (A-227); con certificado, conecta en ~47 ms. Opciones mal formadas: `INVALID_CREDENTIALS` / `INVALID_TLS_OPTIONS` en **< 1 ms**, **sin abrir ningún socket** (con un puerto en el que no escucha nadie y una espera corta). Broker que no ha arrancado: **espera** con jitter y lanza un error sin ninguno de los tres códigos al agotar `waitForBrokerMs`; si arranca a los 1,3 s, conecta — `SecurityIntegrationTest` |
| A-224 | `basis-company/nats` 1.2.9: el `CONNECT` que anuncia y cómo llega una denegación de publicación | El `CONNECT` lleva `headers: true` pero **no `no_responders`** (`Configuration::getOptions()` no lo incluye y no hay opción): una petición a un subject sin nadie daría silencio, y `RPC_UNAVAILABLE` sería un timeout (A-57). Un `publish` que la ACL deniega **no falla**: el `-ERR 'Permissions Violation for Publish to "…"'` sale como `LogicException` en **la siguiente lectura** (un `ping()`, la respuesta de otra petición), sin decir de qué operación — la regla de `06-security.md §3.7` («escuchar los `-ERR` y competirlos con la respuesta») no se puede cumplir con la librería tal cual — `testA225`, `testA226` |
| A-225 | `basis-company/nats` 1.2.9 contra un `nats-server` **abierto** (sin ACL ni TLS): cabeceras en `HPUB`, `DIRECT.GET` de una clave que no existe y el chequeo de secuencia de un `put` | **Lo hace todo**: `Payload` con cabeceras (`Nats-Expected-Last-Subject-Sequence`, `Nats-Msg-Id`) se envía como `HPUB`; el `404` de `DIRECT.GET` llega como `Status-Code` de las cabeceras de la respuesta; y repetir un publish con `Expected-Last-Subject-Sequence: 0` devuelve el error **10071** en el cuerpo del acuse (`seq: 1` la primera vez). Es decir: el estado se habría podido construir sobre la librería **si** el inbox privado no lo impidiese (A-220). La decisión de escribir el cliente es por la seguridad, no por falta de funciones — `testA227` |
| A-226 | PHP 8.3, `stream_socket_client()` sin contexto y `stream_context_set_option($socket, 'ssl', 'cafile', …)` para dos conexiones seguidas de un mismo proceso: la primera con `tls: {caFile}` y la segunda con `tls: {}` (las CA del sistema) | **La segunda conectaba**: sin un contexto propio, PHP usa el **contexto por defecto, global al proceso**, y `stream_context_set_option` sobre el socket escribe ahí; la `cafile` (y el certificado de cliente) de una conexión se **heredan en las siguientes**. Lo destapó la prueba «`tls: []` falla» al ejecutarse después de otra: sola pasaba y en la suite no. Se arregla creando un `stream_context_create()` por conexión, y está cubierto por el orden de `SecurityIntegrationTest`. Es una trampa del lenguaje, no de NATS: cualquier cliente de PHP que fije opciones TLS con `stream_context_set_option` sobre un socket sin contexto la tiene |
| A-227 | PHP 8.3 + OpenSSL, TLS 1.3 contra el broker con `verify: true` (mTLS): (a) sin certificado de cliente; (b) con él; y el comportamiento de `stream_select`/`fread` tras el handshake | (a) `stream_socket_enable_crypto` **devuelve `true`**: en TLS 1.3 el handshake «termina» en el cliente **antes** de que el servidor compruebe el certificado de cliente, y el fallo solo se ve como **una conexión cerrada tras el `CONNECT`**, sin `-ERR` (el caso que `03-delivery.md §6.1` dice que no todos los clientes distinguen de un timeout). Como el `INFO` trae `tls_verify: true` y no se presentó certificado, el SDK lo sabe y falla al instante con `CONNECTION_REJECTED` `tls`, en vez de reintentar para siempre. (b) Con certificado conecta; pero **`stream_select` dice «legible» y `fread` devuelve vacío** (los registros de tickets de sesión de TLS 1.3 los consume OpenSSL sin entregar datos): tratarlo como «cerrado» hacía fallar cada intento y la conexión tardaba 1,1 s (el reintento); esperar hasta el plazo la deja en 47 ms. Con TLS se sondea en rodajas de 100 ms porque `stream_select` tampoco ve los bytes ya descifrados por OpenSSL |
| A-228 | `nats-server` 2.14.5, un pull consumer: el subject con el que llegan los mensajes a la suscripción de la respuesta de `CONSUMER.MSG.NEXT` | Llegan con **su subject original** (`pedidos.pedido.v1.creado`), **no** con el del inbox que se dio de respuesta: un buzón único `_INBOX.<servicio>.<nuid>.*` que reparta por el último token del subject (como hace con las respuestas de las peticiones) **no puede encaminarlos**, y el primer `run()` se quedaba sin recibir nada. Los `404`/`408` de estado sí llevan el subject del inbox. Solución: un inbox propio por pull, `_INBOX.<servicio>.<nuid>.pull.<n>` (cinco tokens), que **no casa** con el buzón único (cuatro) —sigue habiendo una sola suscripción que case con el `reply` de una petición (A-101)— y se reparte por suscripción (`sid`). `fetch` pide con `expires` por debajo de su espera, para que el que termine el pull sea el servidor (`408`) y no quede una petición viva entregando a un buzón que ya nadie lee |
| A-229 | `nats-server` 2.14.5 y el cliente propio del SDK de PHP (TLS, nkey, ACLs de `gen-acl.mjs`), de extremo a extremo: **estado** (consumidor borrado y recreado, conflictos de secuencia en un R3) y **petición/respuesta** (latencias, reparto, parada) | **(a) Un pull a un durable que no existe contesta `503` (`no responders`)**, no `404`/`408`; con el pull en vuelo, `409 Consumer Deleted`. Tratarlo como «no hay mensajes» deja el `watch` **parado y aparentemente sano**, con la conexión viva: el SDK lo distingue (`ConsumerGoneException`), avisa y reabre cuando el durable vuelve. **(b) Al recrear un durable, la secuencia de CONSUMIDOR (`cseq`, el séptimo token de `$JS.ACK.<stream>.<durable>.<entregas>.<sseq>.<cseq>.<tm>.<pending>`) vuelve a 1** (`…1.2.2.<tm>.1` antes, `…1.1.1.<tm>.2` después): es lo único que delata, sin preguntar al broker, que el durable de un `watch` ya no es el que se comprobó al abrir —un `flux state resync` más rápido que un pull no da ningún error, y un durable recreado con **otro filtro** entregaría las claves de otro tenant—. El SDK lo comprueba al ver que `cseq` no crece, y no entrega nada de un durable con otra configuración. **(c) Un R3 de tres nodos, 8 escritores con la MISMA `S`, 40 rondas (320 intentos)**: 40 aceptados, **178 × `10164` y 102 × `10071`**: bajo carrera el `10164` es el conflicto MÁS frecuente (el 64 % de los 280 rechazos), así que un SDK que solo reconozca el `10071` deja de reintentar la mayoría de los conflictos y pasa todo contra un nodo suelto (A-49). Con tres procesos PHP escribiendo la misma clave (FPM, workers) y `pauseMs: 0`, el caso `cluster-three-owner-instances-converge` de `state-semantics.json` converge a la versión 120 con `other: 0`; sin reconocer el `10164` no. **(d) Latencias** (mismo host, TLS, conexión abierta): `RPC_UNAVAILABLE` **mediana 0,13 ms** (p95 0,29; máx 2,0; 50 llamadas); `PERMISSION_DENIED` de una petición denegada **mediana 0,3 ms** (p95 1,05; máx 3,1; 30), no un timeout; `request` + `respond` con un worker en otro proceso **mediana 0,55 ms** (p95 0,92; máx 4,1; 200). **(e) Dos instancias** (dos procesos del mismo servicio) con 100 peticiones: se reparten al azar y **cada petición se atiende una sola vez** (la suma es 100, sin duplicados); al parar ambas, `RPC_UNAVAILABLE` en menos de 100 ms (§12.9). **(f) La parada ordenada en un modelo SÍNCRONO**: un SIGTERM solo levanta la bandera que `run(shouldStop:)` mira entre dos peticiones; un worker ocioso sale a los **235 ms** con `idleTimeoutMs: 200` (la rodaja de espera del bucle) y uno con un handler en curso lo termina. A diferencia de Node, **no se puede dejar de escuchar «en medio» de un handler**: una petición que llega con la señal ya dada, pero con el handler aún trabajando, espera en la cola local de la suscripción y **se atiende al cerrar**; no se pierde. **(g) `usleep` de PHP no se reanuda tras una señal** (vuelve antes): un handler que espera con `usleep` y recibe SIGTERM acorta su trabajo; un handler que simula latencia debe esperar en trozos hasta un instante. **(h)** El dueño sin `allow_responses` registra UNA vez la denegación, y el subject que nombra es **el inbox de quien llamó** (`_INBOX.pedidos-api.>`), no el suyo |
| A-200 | **La primera conexión de `jnats`** 2.20.5 contra nats-server 2.14.5 con TLS: `Nats.connectReconnectOnConnect` (la forma «esperar al broker» de la librería) con (a) una CA que no firmó el certificado del servidor, (b) una credencial rechazada, (c) un certificado cuyos SAN no cubren el host; y `Nats.connect` (un intento) con las tres, más un servidor sin TLS ante un `tls` pedido, un TLS exigido sin configurarlo y mTLS sin certificado de cliente | (a) **No termina**: sin retorno a los 4 s, reintentando cada 200 ms sin avisar (la prueba lo ejecuta en otra JVM y la mata: deja hilos de reconexión no-daemon). (b) **Devuelve una conexión ya `CLOSED`, sin excepción**: un servicio la usaría sin saberlo. (c) **Conecta**: la librería sola no verifica el host (hay que pedir `setEndpointIdentificationAlgorithm("HTTPS")` al `SSLParameters`). `Nats.connect` falla con un `IOException` genérico y la causa **solo llega al `ErrorListener`** (`SSLHandshakeException`, `AuthenticationException`), antes del cierre del intento; con mTLS sin certificado de cliente el único rastro es un `TimeoutException`, indistinguible de un broker mudo (se distingue con un handshake de sonda: alerta `certificate_required`). De ahí el bucle propio del SDK (`03-delivery.md` §6.1): espera a un broker que no ha arrancado y falla de inmediato ante lo que esperar no arregla. Casos: `TlsIntegrationTest` (`laLibreriaSolaNoFallaRapido`, `caQueNoFirmo`, `hostFueraDeLosSan`, `tlsMutuoSinCertificadoDeCliente`) |
| A-201 | Cómo entrega `jnats` las **denegaciones de permisos** con una ACL generada por `gen-acl.mjs`: una petición a la API de JetStream, un `request` core, una suscripción, un `publish` y un `ack`/WIP/pull denegados | **Ninguna falla en la propia llamada.** Una petición a la API de JetStream espera su timeout (2 s) y lanza un `IOException` genérico; un `request` core devuelve un futuro que se cancela con la limpieza de la librería (5 s); una suscripción denegada **no lanza** y `isActive()` sigue en `true`; un `publishAsync` espera el acuse; un `ack`, un WIP o un pull denegados son silencio. Lo único que avisa es el `-ERR 'Permissions Violation for …'` por `ErrorListener.errorOccurred`, **~3 ms** después, en un hilo propio. El SDK compite ese aviso con la respuesta (`Denials.race`, registrándolo **antes** de lanzar la operación: registrado después, un `put` denegado esperó sus 5 s) y falla en milisegundos con `PERMISSION_DENIED`. Casos: `SecurityIntegrationTest` (`publicarEnUnDominioAjeno`, `publishDenegado`, `pullDenegadoHaceFallarSubscribe`), `StateIntegrationTest.putSinPermiso`, `RpcIntegrationTest.llamadaDenegada`, `SecurityUnitTest.laDenegacionQueLlegaAntesDeEsperarNoSePierde` |
| A-202 | El `-ERR` de una denegación tras un `flush()` (PING/PONG), 2000 veces con la máquina cargada | El protocolo es ordenado —el `-ERR` se lee **antes** del PONG— pero **su callback va por detrás del hilo lector**: en **816 de 2000** ejecuciones el `-ERR` ya estaba leído y su callback `errorOccurred` aún no se había ejecutado, así que mirar «justo después del `flush()`» dejaba pasar una suscripción denegada. `Statistics.getErrs()` **sí** se actualiza en el hilo lector, antes del PONG: esperar a que los callbacks alcancen esa cuenta (`Denials.fence`) es una espera a un hecho, sin temporizador fijo. Es lo que hace que `respond()` sin permiso de suscripción falle al arrancar con `PERMISSION_DENIED` y no arranque mudo. **La cuenta de callbacks se anota DESPUÉS de registrar la denegación**: anotada antes, la espera pasaba en el hueco entre contar y registrar y **7 de 40** `respond()` sin permiso arrancaron mudos (con el orden corregido, 0 de 40 y 25 de 25 en la prueba). Casos: `RpcIntegrationTest` (`respondSinPermiso`, `respondSinPermisoNoEsUnaCarrera`) |
| A-203 | Un `request` core de `jnats` a una operación **sin nadie suscrito** (cabeceras y `no_responders` en el CONNECT, que la librería pone sola) y a una con un handler que tarda 8 s, con `timeoutMs` 300 y 7000 | El `no responders` (503) cancela el futuro con `CancellationException` en milisegundos; **la limpieza de peticiones de la librería lo cancela con la MISMA excepción** a los 5 s (`requestCleanupInterval` por defecto). Con `timeoutMs: 7000` una llamada daría `RPC_UNAVAILABLE` a los 5 s: un timeout que parece que nadie escucha. Con `requestCleanupInterval(60 s)` (más que los 25 s máximos de una llamada) la única cancelación por tiempo es la del SDK y `RPC_TIMEOUT` sale a los 7000 ms. Casos: `RpcIntegrationTest` (`dosInstancias`: `RPC_UNAVAILABLE` en < 100 ms; `timeoutMayorQueLaLimpiezaDeLaLibreria`) |
| A-204 | La sonda del permiso de pull: una petición a `$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>` con el cuerpo `{` (un JSON truncado) | El servidor contesta **`400 Bad Request - unexpected end of JSON input` en ~7 ms**, sin apuntar la petición como pendiente y **sin sacar ningún mensaje** del consumidor (un pull válido podría llevarse uno, que quedaría sin ack hasta `ack_wait`). Sin el permiso de publicación, el `-ERR` llega y la sonda falla con `PERMISSION_DENIED` nombrando el subject completo: un pull denegado no da error y el consumidor quedaría inerte y aparentemente sano. Casos: `SecurityIntegrationTest` (`pullDenegadoHaceFallarSubscribe`, `conPermisoDePullSeSuscribeYLaSondaEsInocua`) |
| A-205 | Un durable de estado **borrado** bajo el `consume()` de `jnats` y recreado 300 ms después (`flux state resync`), con 1 clave | El broker contesta al pull pendiente `409 Consumer Deleted` (**13 ms** tras el borrado, `pullStatusError`) y la librería **no vuelve a pedir** hasta su alarma de latidos (`heartbeatAlarm`, a los **90 s**): la primera entrada de la foto nueva llega a los **89 169 ms** de recrearlo. Node, con `nats.js`, tarda 43 s. Por eso el `watch` de Java no usa el consumo simplificado: ver A-206 |
| A-206 | El `watch` de estado bajo los permisos de **producción** (un observador sin `STREAM.INFO.STATE_<DOM>`, A-39): `jetStream.getConsumerContext(stream, durable)` y una suscripción de pull ligada, `PullSubscribeOptions.fastBind(stream, durable)` | `getConsumerContext` **construye un `StreamContext` que pide `STREAM.INFO.<stream>`** (lista todas las claves y todos los tenants): denegado, el `watch` falla con «Timeout or no response waiting for NATS JetStream server» (un `IOException` genérico tras el timeout de la librería). `fastBind`: **0 viajes** (3 ms), `iterate(100, 10 s)` entrega con sus metadatos (`pending` 2, 1, 0), un lote sin mensajes termina a su expiración (4034 ms para 4 s), un mensaje que llega durante la espera se entrega a los **705 ms** (cuando se publicó). **Si el durable se borra con un pull pendiente**: `JetStreamStatusException 409 Consumer Deleted` a los **26 ms**, `503 No Responders` mientras no exista, y **la misma suscripción vuelve a entregar la foto** (4 entradas en 3 s) cuando se recrea. El bucle propio lo reabre al recibir la excepción y comprueba la configuración del durable recreado. Casos: `StateIntegrationTest` (`cicloDe100Claves`, `resync`, `durableConOtroFiltro`) |
| A-207 | La escritura condicional de estado con `jnats`: `PublishOptions.expectedLastSubjectSequence(0)` y `(n)` con `publishAsync`, contra una clave nueva y una con mensaje | `jnats` **sí envía la cabecera con valor 0** (`mergeNum` la omite solo si el valor es ≤ −1): «la clave no existe» se expresa con 0 y falla si ya hay un mensaje. El conflicto llega por el futuro, dentro de una `ExecutionException`, como `JetStreamApiException` con **código de API 10071** en un nodo (`wrong last sequence: N`); el SDK reconoce **10071 y 10164** (A-33, A-49) mirando la cadena de causas. Casos: `StateIntegrationTest` (`elCodigoDelBroker`, `conflictoDeterminista`, `escritoresConcurrentes`: tres instancias × 30 claves × 6 versiones convergen en la más alta) |
| A-208 | La parada ordenada del que responde con `jnats`: `Dispatcher.drain(timeout)` por operación frente a `Connection.drain`, con un handler de 1 s en vuelo | Un `Dispatcher` entrega los mensajes en **un solo hilo**, así que los handlers corren en un pool propio (tope por operación, 256); `Dispatcher.drain` hace UNSUB, espera a lo que ya viaja y despacha lo que quedaba en la cola, y **no espera a los handlers que ya salieron del hilo del dispatcher**: hay que contarlos aparte. Con esa espera, `stop()` tarda lo que falta del handler (≥ 1300 ms con un handler de 1500 ms a los 300 ms), las peticiones nuevas durante la parada dan `RPC_UNAVAILABLE` en < 500 ms y la que estaba en vuelo **recibe su respuesta**; `bus.close()` hace lo mismo. Casos: `RpcIntegrationTest` (`paradaOrdenada`, `cerrarElBusEsperaLoEnVuelo`, `topeDeConcurrencia`) |
| A-210 | .NET (`NATS.Net` 2.5.16 contra nats-server 2.14.5): ¿cómo se entera la aplicación de una denegación de permisos? | **No se entera.** Una petición de la API de JetStream denegada espera su timeout (**5011 ms**) y lanza `NatsJSApiNoResponseException` («No API response received»), sin una palabra de permisos; `js.PublishAsync` a un subject denegado espera **10,5 s** (dos intentos) y lanza `NatsJSPublishNoResponseException`; un `PublishAsync` o `SubscribeCoreAsync` de core denegados no lanzan nada. El `-ERR` no llega a ningún evento de la conexión (`ConnectionOpened`, `ConnectionDisconnected`, `ReconnectFailed`, `MessageDropped`, `LameDuckModeActivated`): **solo se escribe en su `ILogger`**, nivel `Error`, `EventId` 1005 (`Protocol`), plantilla `Server error {Error}` con el valor **sin comillas** (`Permissions Violation for Publish to "$JS.API.STREAM.INFO.EVT_OTRO"`; con grupo de cola, ` using queue "…"` al final); la librería llama a `Log` también con niveles menores aunque `IsEnabled` diga que no. Es la situación de `async-nats` (A-28), no la de `@nats-io/*` (A-21): el SDK le da un `ILoggerFactory` propio, escucha los `-ERR` y los compite con la respuesta. **`PingAsync()` es un PING/PONG y el protocolo es ordenado**: tras él, el `-ERR` de una publicación o suscripción anteriores ya está en el logger (medido: 1 error registrado cuando `PingAsync` devolvió a los 3,2 ms), a diferencia de `async-nats` (A-28): no hace falta temporizador. Evidencia ejecutable: `sdk-dotnet/tests/Flux.Tests/Integration/SecurityIntegrationTests.cs` (`A_*`, `B_*`, `C_*`) |
| A-211 | .NET (`NATS.Net` 2.5.16): primera conexión (`NatsConnection.ConnectAsync`) con el broker sin arrancar, credencial rechazada, sin credenciales contra un broker que las exige, CA ausente, CA equivocada, host fuera de los SAN, TLS exigido sin TLS y mTLS sin certificado de cliente | **Ninguna se cuelga ni se queda muda: `ConnectAsync` no reintenta nada por su cuenta y falla en 1–86 ms** (la librería no tiene `waitOnFirstConnect` ni `retry_on_initial_connect`). Con la causa dentro: sin broker, `NatsException("can not connect uris: …")` **sin causa** (el `SocketException` solo se escribe en el logger); credencial rechazada (y «sin credenciales»), `NatsException ← NatsServerException{IsAuthError}` («Authorization Violation»); CA ausente (`PartialChain`), CA equivocada y host fuera de los SAN, `NatsException("TLS authentication failed") ← AuthenticationException` (los dos últimos, «rejected by the provided RemoteCertificateValidationCallback»); TLS exigido sin TLS, `NatsException("Server … does not support TLS but TlsMode is set to Require")`; mTLS sin certificado (TLS 1.3, Linux, 13 ms), `NatsException ← SocketClosedException ← IOException ← SslException ← OpenSslCryptographicException("tlsv13 alert certificate required")`. **Trampas**: `TlsMode.Auto` sin `CaFile` es `Prefer` y **baja a texto plano** si el servidor no ofrece TLS (medido: conecta) → el SDK usa `Require` siempre que se le pasa `Tls`; un `CaFile` inexistente llega envuelto en el mismo «can not start to connect nats server» que un fallo transitorio (esperaría para siempre) y un `CredsFile` inexistente lanza un `FileNotFoundException` suelto fuera de él; un `CaFile` que no es PEM no da error y el handshake falla como «rejected by the callback» → el SDK valida las opciones **antes de abrir ningún socket** (`INVALID_*`). Por lectura del código (no medido): con `TlsMode.Implicit` la excepción del handshake se pierde dentro de `ConnectSocketAsync` y llega como «can not connect uris», indistinguible de un broker caído; no se usa. Cada fila tiene su caso en `SecurityIntegrationTests.cs` (`F_*`, `G_*`, `H_*`) |
| A-212 | .NET (`NATS.Net` 2.5.16): pull denegado (`$JS.API.CONSUMER.MSG.NEXT.<S>.<D>`) | `consumer.ConsumeAsync` sin permiso **no lanza ni entrega nada** (0 mensajes en 3 s) y el `-ERR` solo llega al logger: el consumidor queda inerte y parece sano (A-20). El primer pull lo publica una tarea de fondo de la librería sin orden respecto a quien llama, así que mirar «un poco después» es una carrera: el SDK compite una **petición propia al mismo subject con el cuerpo `{`** contra la denegación. Con permiso, el servidor contesta `400 Bad Request - unexpected end of JSON input` en **11 ms** (`Headers.Code == 400`) sin entregar nada; sin él, no contesta y el `-ERR` llega al logger. Un pull **válido** en la sonda (`{"batch":1}`) se lleva un mensaje que nadie confirma: el caso `D_ConElPermisoDePullSubscribeFuncionaYLaSondaNoSeLlevaNingunMensaje` lo detecta (mutante `sonda-que-se-lleva-un-mensaje`) |
| A-213 | .NET (`NATS.Net` 2.5.16) contra un broker con nkeys **estáticas**: qué credenciales autentican | `NatsAuthOpts { CredsFile }` → `Authorization Violation`; `{ Jwt, Seed }` sin `NKey` → `Authorization Violation`; `AuthCredCallback` con `NatsAuthCred.FromCredsFile` → `Authorization Violation`. Autentican `{ Seed, NKey }`, `{ Jwt, Seed, NKey }` y `FromNkey(seed)`. La librería **no deriva ni envía la clave pública** de un `.creds`: un servidor con nkeys estáticas la exige y uno en modo operador/JWT la ignora (A-8e, A-23). El SDK lee el `.creds` él mismo y manda `{ Jwt, Seed, NKey = PublicKeyFromSeed(seed) }`; lo que no puede es releerlo en cada reconexión (`CredsFile` se lee una vez, al primer connect). **No medido**: `.creds` contra un broker en modo operador/JWT |
| A-214 | .NET (`NATS.Net` 2.5.16 contra nats-server 2.14.5): `js.PublishAsync` con `ExpectedLastSubjectSequence` y `MsgId`: ¿lanza o devuelve el error? | **No lanza: devuelve el `PubAck` con `Error.ErrCode`** (`wrong last sequence`, **10071**, en 1–7 ms; `S = 0` sobre una clave que ya existe da lo mismo). Un `MsgId` ya visto con la `S` **correcta** da `Duplicate = true` y `Seq` = el del original, sin error; con una `S` **equivocada** gana el 10071 (la comprobación de secuencia va antes que la deduplicación: por eso el paso 1b de `put` reconoce la propia escritura por el `id` leído y no confía en el reenvío). Es `ack.EnsureSuccess()` quien lo convierte en excepción —`NatsJSApiException` con el mismo `ErrCode`, y **`NatsJSDuplicateMessageException` («Duplicate of N») para un duplicado**—, a diferencia de `@nats-io/jetstream` y `async-nats`, que devuelven `duplicate: true`. Consecuencia que ya mordió al SDK: la publicación a la DLQ con `EnsureSuccess()` tomaba por fallo la reentrega de una entrada ya guardada (`term()` perdido) y no terminaba el mensaje nunca; ahora un duplicado de DLQ es éxito. El 10164 (R3 bajo carrera) **no se produce con un solo nodo**: el SDK lo trata como el 10071 (`StateProtocol.ConflictCodes`) y el caso `Un_conflicto_10164_…` lo FABRICA (gancho `FailPublish`/`LoseAckErrCode`); el clúster de tres nodos (`cluster-three-owner-instances-converge`) no se ejecuta aquí. Evidencia: `StateIntegrationTests.cs`, `StateSemanticsTests.cs` |
| A-215 | .NET (`NATS.Net` 2.5.16): lectura puntual con `nc.RequestAsync` a `$JS.API.DIRECT.GET.<stream>.<subject>` | Clave que existe: el cuerpo es el mensaje y las cabeceras traen **`Nats-Msg-Id`**, `Nats-Expected-Last-Subject-Sequence` (la del publish original), `Nats-Stream`, `Nats-Subject`, **`Nats-Sequence`** y `Nats-Time-Stamp`, con `Headers.Code == 0` (15–18 ms la primera vez). Clave que no existe: `Headers.Code == 404`, **no lanza** (2–4 ms). Stream que no existe **o** con `allow_direct: false`: **`NatsNoRespondersException`** en 1–2 ms y **sin** 404 — las dos causas son indistinguibles desde el cliente (A-32), así que `NOT_PROVISIONED` las nombra las dos. Con permisos exactos, una petición a un tenant ajeno **no** da no-responders sino la denegación del broker (la ve el logger, A-210), y el SDK la convierte en `PERMISSION_DENIED` nombrando el subject. Evidencia: `StateIntegrationTests.cs` (`Sin_aprovisionar_…`, `Sin_permiso_de_lectura_directa_…`, `Un_observador_confinado_…`) |
| A-216 | .NET: un `watch` de estado vivo cuyo durable se borra y se recrea (`flux state resync`) | `ConsumeAsync` **lanza `NatsJSProtocolException` («JetStream server error: 409 Consumer Deleted») a los 15 ms del borrado** (medido con un consumidor suelto; sin que `NotificationHandler` reciba nada antes); el SDK lo trata como «el durable se borró», avisa por el logger, espera con backoff (100 ms … 5 s) a que el durable exista de nuevo, **comprueba su configuración como al abrir** (un durable recreado con otro filtro entregaría un tenant ajeno sin error) y vuelve a consumir, entregando la foto otra vez. Medido: **0,1 s** entre recrear el durable y la primera entrega (tres ejecuciones; el borrado y la recreación son consecutivos), y un `put` en vivo posterior llega. Un durable con otro `filter_subject` o con `deliver_policy: all` **no se consume** (`ConsumerConfigMismatchException` con el campo). Evidencia: `StateIntegrationTests.cs` (`Un_watch_vivo_reabre_…`, `Un_durable_aprovisionado_con_otro_filtro_…`) |
| A-217 | .NET (`NATS.Net` 2.5.16 contra nats-server 2.14.5): `nc.RequestAsync<byte[], byte[]>` con `NatsSubOpts.Timeout`: nadie escucha, responder más lento que el timeout, cancelación, mensaje demasiado grande y petición denegada | La conexión anuncia `headers` y `no_responders` sin que el SDK lo pida. **Nadie escucha**: `NatsNoRespondersException` en **1,6 ms** (32 ms la primera, que abre el buzón). **Más lento que el timeout**: `NatsNoReplyException` al cumplirse (302 ms con 300; 3,5 ms con 1) —no un `TimeoutException`—. **Cancelación**: `OperationCanceledException` (202 ms con 200). **`max_payload` 1 048 576**: la propia librería lanza `NatsPayloadTooLargeException` en quien envía (4 ms), sin cerrar la conexión. **Denegada**: no lanza nada (el `-ERR` solo va al logger, A-210) y la petición espera su timeout; el SDK la compite con la respuesta: **PERMISSION_DENIED en 2–4 ms** con un timeout de 5000 y `DeniedSubject` = `rpc.clientes.cliente.v1.obtener`. El modo directo de la librería usa **un único buzón** `_INBOX.<servicio>.…` y el SDK no se suscribe a su propio inbox (A-101): con las dos instancias paradas, 21 peticiones seguidas dieron `RPC_UNAVAILABLE` en **8–11 ms** la primera y todas por debajo de 100 ms. Evidencia: `sdk-dotnet/tests/Flux.Tests/Integration/RpcIntegrationTests.cs` |
| A-218 | .NET (`NATS.Net` 2.5.16): el lado de quien responde — `SubscribeCoreAsync` con grupo de cola a `rpc.<operación>`, su denegación, su baja y `allow_responses` | **Suscripción denegada**: no lanza; el `-ERR` (con ` using queue "crm-api"` al final) solo va al logger y `PingAsync` hace de barrera: `RespondAsync` falla con `PERMISSION_DENIED` en **2 ms** nombrando el subject exacto, y sin la barrera el aviso aún no ha llegado y el responder arrancaría mudo (mutante `sin-barrera-ping-al-suscribir`). **Reparto**: dos instancias con el mismo grupo se reparten al azar (99 y 101, 92 y 108 de 200: cada petición la atiende una) y al parar ambas, `no responders`. **Una operación que el dueño no atiende** (atiende otra del mismo dominio) da `RPC_UNAVAILABLE` en 0 ms: la suscripción es exacta (A-64). **Baja ordenada de UNA operación**: `UnsubscribeAsync()` + `PingAsync()` + vaciar el canal + esperar a los handlers; 6 rondas de 40 llamantes en bucle contra un responder de 30 ms que se para a los 500 ms: 600–640 atendidas, **todas respondidas**, ~1 550 `no responders` después y **0 timeouts**, y lo mismo con `DisposeAsync()` de la suscripción. Con un handler de 400 ms en vuelo a los 100 ms, `StopAsync` vuelve a los **327 ms**, la petición en vuelo termina, la siguiente da `RPC_UNAVAILABLE` y la conexión sigue abierta. **Sin latencia de red** (0 ms por sentido): lo de A-91 (pérdidas con 5–30 ms) no se midió con .NET. **`allow_responses` ausente**: el handler SE EJECUTA, la respuesta se deniega y quien llama solo ve `RPC_TIMEOUT`; el dueño lo registra (`denegó publicar en "_INBOX.facturacion-api.…"`). La cola de una suscripción tiene un límite y, llena, la librería descarta sin error (`MessageDropped`): el SDK la sube a 65 536 y avisa del primer descarte; el descarte bajo carga **no** se midió. Evidencia: `RpcIntegrationTests.cs` |
| A-219 | nats-server 2.14.5: ¿qué escribe en su propio log una violación de permisos? | `[ERR] … - Publish Violation - Subject "rpc.clientes.cliente.v1.obtener"` (y `Subscription Violation - Subject "…"`): **no** contiene `Permissions Violation`, que es la frase del `-ERR` que recibe el cliente. Un test que busque esa frase en el log del servidor para afirmar «ninguna violación» **pasa siempre y no prueba nada**: así estuvieron las aserciones de seguridad y estado de este SDK hasta medirlo. Ahora filtran por ` Violation - `, siguen pasando con los permisos exactos de `gen-acl` (todos los casos de integración de seguridad, estado y rpc) y el de la petición denegada comprueba que el broker anotó la suya. Los otros SDKs que afirmen «ninguna violación» con esa frase deberían revisarlo |
| A-180 | `scripts/dev-secure.mjs` con el manifiesto del ecosistema de ejemplo (`crm`, `tienda-web`, `facturacion`, `web-php`), ANTES de arreglarlo (la versión de `fase-4-gateway`) | Creó las nkeys de los **siete** servicios de `examples/services.json` (`crm-api`, `facturacion-api`, `pedidos-api`…) y no las de los cuatro del manifiesto dado; `--bundle` era «opción desconocida»; y `gen-acl.mjs` fallaba después con 6 problemas (p. ej. `crm: serves: la operación "clientes.cliente.v1.sumar-puntos" no existe en el bundle`, porque usaba el del repo). **Solo servía para el ecosistema del propio repositorio**. Ahora usa el `services.json` y el `--bundle` que se le den (la llamada a `permisosJson()`, que fijaba `examples/services.json`, se sustituye por `gen-acl.mjs --json` sobre el manifiesto dado) y lo ejecuta cada prueba de extremo a extremo del ejemplo |
| A-181 | `scripts/bundle-schemas.mjs` ejecutado desde el directorio de un proyecto con su propio `schemas/` (sin `bundle.json`), ANTES de arreglarlo; y `bundle-schemas.mjs --schemas` sobre un árbol con un contrato de estado sin `schemas/system/state/eliminado/1.0.0.json` | El script calcula `schemas/` desde `import.meta.url`: lee y reescribe el `schemas/bundle.json` **del repositorio** (idéntico esa vez) y el `bundle.json` del proyecto **no se crea**; `check-compat.mjs` igual. Ahora `--schemas <dir>` (sin la opción, byte a byte lo de siempre). Sin la lápida: `falta el esquema de la lápida` (y con una operación, sin `system/rpc/error/1.0.0.json`, el del error de rpc): **un proyecto nuevo no puede generar su bundle con estado u operaciones sin copiar a mano esos dos ficheros de plataforma**. `flux new state` y `flux new rpc` los copian del repositorio si faltan |
| A-182 | El ecosistema de ejemplo (`examples/ecosistema/`) bajo la configuración segura —`dev-secure.mjs`, TLS, una nkey por servicio, las ACLs generadas, `flux provision`, el gateway, `php -S` y tres servicios como procesos con solo su semilla— recorrido por `test/ecosistema.test.mjs` (25 pruebas: 3 de la réplica local y 2 de los ficheros de PHP, sin broker, y 20 de extremo a extremo), y repetido | **25 de 25**, en 5,0 a 5,9 s cada una, **12 ejecuciones seguidas sin un fallo** (levantarlo todo —`dev-secure`, nats-server con TLS, `provision`, el gateway y `php -S`— cuesta ~1,5 s). Cubre: la foto inicial **sin llamar a nadie** (0 mensajes `rpc.>` vistos desde el broker con el usuario de operación), un cambio y una baja que llegan solos (la lápida no lleva el dato), pedido → factura con el descuento del CRM (plan `oro`: 1000 de 10 000) y el `correlationid` que une el pedido y la factura, la entrega repetida, la orden repetida, el webhook ×3 (un mensaje en `EVT_PAGOS`, un cobro), PHP (`ficha.php`, `ficha-curl.sh`, `recibir.php`) y las negativas. Ni un dato personal en ningún stream salvo `STATE_CLIENTES`, y las DLQ vacías. `node examples/ecosistema/run.mjs --una-vez` recorre el mismo guion |
| A-183 | La misma entrega dos veces: un mensaje de `EVT_PEDIDOS` republicado con otro `Nats-Msg-Id` (mismos bytes, mismo `id` de CloudEvent: lo que ve un consumidor tras un replay de la DLQ o un productor que reintenta fuera de `duplicate_window`, A-157), con y sin la marca de «procesado» de `facturacion`, y tras un `kill -9` | Sin la marca: **dos facturas** (nº 1 y nº 2) para el mismo pedido, y una segunda llamada al CRM. Con la marca guardada **en la misma transacción** que la factura: **una**, sin llamar al CRM ni consumir un número, también tras `kill -9` y reinicio. Con la marca **solo en memoria** (un `Set`): una factura de más tras el `kill -9` (mutante `facturacion-marca-solo-en-memoria`). El cobro repetido, naturalmente idempotente (`pagoId` como clave), también da un efecto. La orden `sumar-puntos` repetida como una petición **nueva** (otro `id`, la misma `referencia`) devuelve **la misma respuesta** (90 puntos, no 180); sin la clave de negocio (mutante `crm-sin-clave-de-negocio`), suma otra vez |
| A-184 | Un aviso publicado FUERA de un handler (una bandeja de salida que se vacía al arrancar, o desde el handler de OTRO evento), con el SDK de Node | `correlationid` = el propio `id` del aviso (nace como **raíz** de una cadena nueva) y **sin `causationid`**: se pierde el vínculo con el pedido que lo provocó. Dentro del handler del pedido (el camino normal: la bandeja de salida se vacía en él) hereda el `correlationid` del pedido y su `causationid` es el `id` del pedido (paso 3 de la prueba). El SDK **no exporta** `runWithContext` ni `contextFromEvent` (solo `currentContext`), así que una bandeja de salida no puede restaurar el contexto del evento que la originó, y una vaciada desde el handler de otro evento le atribuiría la causa a ese otro. Fricción de la API; propuesta: `publish(…, { causedBy: evento })`, o exportar esas dos funciones |
| A-185 | El cuerpo de un webhook de tercero que no cumple el esquema L3 del gateway (`validation: strict`): un `pedidoId` `ped-sh` (el patrón pide 3 a 32 caracteres) en `web-php/webhook-pasarela.sh` | `422`, `error.code: "INVALID_SCHEMA"`, `class: "permanent"`, y el mensaje **nombra la ruta, no el valor** (`/pedidoId must match pattern "^ped-[0-9a-z]{3,32}$"`); no se publica nada. Con `validation: strict` el gateway es una puerta de L3 también para lo que entra por HTTP. Con el mutante `gateway-webhook-sin-pick` (el cuerpo entero, con el correo del pagador, bajo `wrapAs`) la prueba falla porque el estado deja de ser `202` |
| A-186 | Recuperar una réplica perdida: la tienda para, se borra su base de datos y se ejecuta `flux state resync tienda-web clientes.cliente.v1 --tenant acme --confirm --yes` con las credenciales de operación, tras 7 cambios de estado y una baja | `flux state resync` sale con 0 y el `watch` reabierto recibe **la foto del estado ACTUAL** (`cli-1`, con 185 puntos; sin `cli-2`, que está de baja); la tienda reconstruye su copia y **no hace ni una petición** (0 mensajes `rpc.>`). El paso entero (parar, borrar la base de datos, `resync`, arrancar y esperar la foto) cuesta 0,46 s. Tras tres altas de puntos, un cambio de plan y una baja |
| A-187 | Las negativas de seguridad del ecosistema, con las credenciales de cada servicio bajo las ACLs generadas: 17 acciones que el manifiesto no concede (`subscribe` a un dominio no consumido, `request` sin `calls`, `put`/`delete` de un estado ajeno, `get` de otro tenant, `publish` en un dominio ajeno, suscripción cruda a `_INBOX.>`, `_INBOX.crm.>`, `rpc.>`, `state.>` y `pedidos.>`) y 4 por el gateway con un token válido | **11** acciones por el SDK, **5** suscripciones crudas y **3** por el gateway con un token válido (19 en total) se deniegan, cada una con su control positivo (lo concedido funciona). Por el SDK: `PERMISSION_DENIED` que **nombra el subject y el servicio**, en **0 a 9 ms**, sin timeout; un `subscribe` a un dominio no consumido se deniega ya en `$JS.API.STREAM.INFO.EVT_<DOM>` (el SDK consulta el stream antes que el durable): esa es la primera barrera. Las suscripciones crudas no lanzan: la conexión recibe `Permissions Violation for Subscription to "…"`. Por el gateway: `403 PERMISSION_DENIED` (lo deniega el broker, no el gateway). Más 4 casos de `401` (sin token, token falso, firma de webhook mala y fuera de la tolerancia de 300 s: no se publica nada). Conceder de más en el manifiesto (4 mutantes `manifiesto-*`) hace fallar la negativa que corresponde |
| A-188 | El mapa del plan (§2) fila a fila con código HTTP real: el «antes» de `examples/ecosistema/antes-http/` (nueve integraciones en `node:http` y una en PHP) ejecutado contra servidores de verdad | Las diez funcionan (nueve en `node:http` contra servidores de verdad y una en PHP), con 14 pruebas. Escribirlas destapó un fallo mío que la prueba detectó (3 peticiones donde debía haber 1): el bucle de reintentos de la fila 9 **reintentaba un `400`**, porque el `throw` del rechazo permanente quedaba dentro del `try` que reintenta. Es la clase de fallo que cada integración casera tiene que acertar sola —qué se reintenta y qué no—, y que la taxonomía RETRYABLE/PERMANENT del SDK da hecha. El webhook entrante (fila 8) necesita firma, tolerancia, tiempo constante y deduplicación en el código de cada receptor |
| A-189 | Mutantes: 13 del ecosistema (`examples/ecosistema/test/mutantes.mjs`, una copia del ejemplo con UN cambio y la prueba de extremo a extremo sobre ella) y 16 de `flux new` (`cli/test/mutantes-new.mjs`) | **13 de 13** y **16 de 16** detectados, cada uno por la prueba que debía (se comprueba el nombre de la que falla). Ecosistema: quitar la idempotencia de `facturacion`, dejar su marca en memoria, quitar la clave de negocio de la orden, ignorar la lápida o la versión en la réplica, **conceder de más a un servicio en el manifiesto** (4 variantes), un receptor PHP sin firma o sin deduplicar, un webhook sin `id` determinista o sin `data.pick`. `flux new`: el primer intento detectó 13 de 16 y **tres pruebas no los veían** (un directorio vacío que quedaba tras deshacer —el helper solo listaba ficheros—, un nombre de ejemplo que coincidía por casualidad con el de `protocol.json`, y un mutante que solo tocaba `v1`): corregidas las tres |
| A-260 | `Nats-TTL` por mensaje (nats-server 2.14.5): en un stream sin `allow_msg_ttl`, al activarlo en uno que ya existe, y pasado el plazo | Sin activarlo, el broker rechaza la publicación: `10166 per-message TTL is disabled`. Se activa con un `STREAM.UPDATE` sin tocar los mensajes. Con `Nats-TTL: 2`, a los 3,5 s el mensaje ya no está y su vecino sin TTL sí |
| A-261 | Dos copias de `facturacion-api` con el SDK de Node, una con `tenantId: acme` y otra con `globex`, sobre el mismo subject y 50 eventos de cada tenant | Se procesan **38 y 38**; los otros **24 se confirman y se descartan** en la copia equivocada, sin error ni log. Es A-47 visto desde los eventos |
| A-262 | Dos `subscribe()` con el mismo `durable` explícito y distinto subject (Node y Rust) | El segundo devuelve bien, recibe eventos del **primer** subject y los suyos no llegan a nadie (0 de 10): la comprobación de configuración no miraba `filter_subject` |
| A-263 | 40 claves de estado y dos copias del mismo servicio con `watch` | **20 y 20**: se reparten las claves. Con la réplica en memoria, cada copia responde bien la mitad de las veces |
| A-264 | Handler lento que nunca falla: 60 eventos de 0,8 s (Node) y 200 de 0,4 s (Rust), con el lote por defecto de cada librería | **83** ejecuciones para 60 eventos y **314** para 200. Lo que espera en el cliente agota `ack_wait`. Un error desconocido lanzado una vez llega con `attempt = 2` y va a la DLQ sin reintento |
| A-265 | Coste de pedir por lotes (20 000 mensajes, handler vacío, `nats.js` 3.4.0): `consume()` frente a `fetch(n)` | `consume()` 80 000 msg/s; `fetch(100)` 78 000; `fetch(10)` 40 000; `fetch(1)` 5 900. Borrar el durable con un `fetch` abierto lo hace fallar en ~1 ms (`consumer deleted`); con `consume()`, 43 s de silencio (A-78) |
| A-266 | El broker muere 5 s con el SDK de Node conectado | `bus.connected` sigue `true`, `flux_connection_state` sigue en 1 y no hay ningún log. En Rust y Java la propiedad es correcta y la métrica no; Go comparte los dos fallos |
| A-267 | `publish()` y su reintento con el broker caído, y después el broker vuelve | **Rust**: los dos devuelven error y los dos se publican al reconectar, con `id` **distintos**. **Node**: 0 copias, el error es cierto |
| A-268 | La DLQ no está disponible en la última entrega (Node, `max_deliver` y `backoff` acortados); y un evento de casi 1 MiB que muere (Rust) | El evento no está en la DLQ ni pendiente en el consumidor (`num_ack_pending: 0`), y el log dice «se reentregará». El de 1 MiB no cabe con las extensiones `dlq*` |
| A-269 | `flux dlq replay --confirm` de un PERMANENT a menos de 2 minutos de publicarse | «1 evento(s) republicados», y el stream sigue con el mismo número de mensajes: el broker lo descarta por duplicado y el acuse lo dice (`duplicate: true`). Nadie lo miraba. `replay_from_dlq` de Rust, igual |
| A-270 | Un consumidor que nunca responde, con `max_deliver` agotado | `num_pending: 0`, `num_ack_pending: 0` y nada en la DLQ. Se publica `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.<stream>.<consumidor>` con `stream_seq` y `deliveries`; un stream sobre `…MAX_DELIVERIES.>` lo guarda |
| A-271 | Un productor en 1.99.0 (un campo opcional nuevo, `check-compat` lo aprueba) y un consumidor con el bundle 1.0.0 que valida al leer | 0 procesados: `SCHEMA_NOT_FOUND`, PERMANENT, a la DLQ en la primera entrega |
| A-272 | Un `watch` que se abre mientras otra copia tiene las 3 entradas pendientes en vuelo (Rust) | `num_pending: 0`, `num_ack_pending: 3` al abrir; la otra copia termina y esta no recibe nada: `on_synced` no se dispara en 60 s |
| A-273 | `gen-acl.mjs --check` con `environment: "prod: { jetstream: enabled, users: [ { user: … } ] }, otra"` | Sale con 0 y el `.conf` generado, que nats-server acepta, contiene un usuario sin bloque `permissions` |
| A-274 | `close()` con 10 mensajes ya enviados por el broker y aún en camino (400 ms de retardo) | **Node y Rust**: otra copia recibe 0 de 10 en 5 s; llegan al vencer `ack_wait` (30 s). `messages.stop()` (Node), soltar un `Batch` y `Subscriber::drain()` (`async-nats` 0.50, no espera al `PONG`) dejan de escuchar en el acto |
| A-275 | `close()` con el broker caído, Node | `nc.drain()` falla con `connection disconnected` **sin cerrar**: la librería sigue reconectando y el proceso no termina |
| A-276 | Un servicio con su propia clave, registrada y válida, firma un evento con `source: /produccion/pagos-api`, y quien consume está en `require` | Los siete SDKs lo aceptaban y entregaban al handler: la firma decía que lo firmó **alguien** del ecosistema, no quién. Con [07-signing.md §5.2](../../specification/07-signing.md), POISON `SIGNING_KEY_MISMATCH` en los siete |
| A-277 | Go, Java, PHP y .NET contra un broker: dos copias de `facturacion-api`, `acme` y `globex`, y 50 eventos de cada tenant; después, un segundo `subscribe()` con el mismo `durable` y otro subject | Con un durable compartido, **50 de 100** procesados en los cuatro; con uno por tenant, **100 de 100**. El segundo `subscribe()` le **cambiaba el filtro** al durable y el primero recibía 0 de 10; mirando antes de crear, se rechaza y el primero recibe 10 de 10 |
| A-278 | Un evento de otro productor cuya copia de la DLQ mide 1 MiB justo, con el SDK de Node y con `flux dlq rescue` | El broker cuenta **las cabeceras** dentro de `max_payload`: la copia no entra **nunca** y ese consumo queda parado en la última entrega. En Rust y Go el margen fijo (256 y 512) se quedaba corto con un `id` o un durable largos. Se descuenta el `Nats-Msg-Id` más 128 bytes: entra sin `data` |
| A-279 | Crear, borrar y recrear un stream con el mismo nombre, sin pausa, en `nats-server` 2.14.5 (12 322 vueltas) | El 5 % de las veces el stream «nuevo» **trae los mensajes del borrado**: el broker contesta antes de terminar de borrar. Con un solo borrado, 0 de 600. Ninguna herramienta de flux recrea un stream; un script que lo haga debe dejar pasar un segundo o usar otro nombre. Con la máquina saturada: 49 de 18 012 sin pausa, 0 de 8 111 con 50 ms; las pruebas esperan 100 |
| A-280 | **Go (`nats.go` v1.37.0, nats-server 2.14.5):** `Consume()` por defecto con `ack_wait` de 1 s, un handler de 0,3 s y 20 eventos | A los 300 ms hay **19** en `num_ack_pending` y salen **31** ejecuciones (11 reentregas). El SDK pide con su propio bucle (`sdk-go/pull.go`; `TestD_*`) |
| A-281 | Go: `Publish` y `Request` de `nats.go` v1.37.0 mientras reconecta | Con los valores por defecto `Publish` devuelve **nil** y el mensaje queda en el búfer de reconexión. Con `ReconnectBufSize(-1)`, `outbound buffer limit exceeded` en los dos. El SDK usa -1 (`TestE_SinConexion…`) |
| A-282 | Go: parar un `Consume()` con 20 mensajes pedidos y un handler de 0,3 s | `Stop()` vuelve a los ~100 ms con 1 ejecutado y **20 sin confirmar ni `nak`**; `Drain()` tarda 3,9 s y **ejecuta los 20**. Ninguno de los dos cumple `03-delivery.md §2.5` |
| A-283 | Go: durable borrado bajo un `Consume()` vivo, y un pull a un durable que no existe | `ErrHandler` recibe `consumer deleted` (~1 ms) y el `Consume` **se cierra solo** (~2 ms). El pull contesta 503 `no responders` (`TestD_UnDurableBorrado…`, en reposo y con el handler ocupado) |
| A-284 | Go: las métricas de estado y de rpc detrás del envoltorio de etiquetas por tenant | El envoltorio no implementaba `StateMetricsSink` ni `RPCMetricsSink`, que se descubren por aserción de tipo: **todas** se perdían sin error. Se desenvuelve antes de preguntar (`bareSink`) |
| A-285 | Borrar un durable justo mientras el SDK de Node vuelve a pedir (5 786 borrados) | En 24 la petición se pierde **sin respuesta**: más de 20 s sin aviso, y el durable recreado sigue 8 s más sin consumirse. Con un latido de 4 s se nota en 12 s: 0 de 8 661 sin reanudar. Rust (`expires` de 5 s) y Go ya lo notaban |
| A-286 | Conectar el SDK de Go sin certificado a un broker que lo exige (mTLS), con la CPU ocupada (600 conexiones) | 147 veces el corte (`broken pipe`) llegó **antes** que la alerta TLS que lo explica, y el SDK esperó 1 s o más antes de decir `CONNECTION_REJECTED`. Con reintento inmediato tras un corte, 0 de 3 640 pasan de 1 s |
| A-287 | El handler termina bien y falla lo de después: el sink de métricas del usuario lanza (Node) o la conexión se corta al confirmar (PHP, en la última entrega) | El evento **ya procesado** acababa en la DLQ, y en Node también la entrada de estado. En Java y .NET, por lectura, le pasaba al estado y no a los eventos; en Python, a los eventos. Go y Rust no lo tenían |
| A-288 | Node, con `max_deliver` 3 y plazos de 1 s, y código del usuario que lanza: (a) `onPoison` con un evento ilegible; (b) una regla del clasificador que mira `e.code` en un error sin `code`; (c) `onDlq` con un PERMANENT | (a) 3 entregas y **0** en la DLQ: perdido. (b) 3 ejecuciones del handler y **0** en la DLQ: perdido. (c) guardado, pero el handler se ejecuta **3** veces en vez de una. Además, una métrica que lanza hacía fallar a `connect()`, y a `publish()` con el evento ya guardado. Con ese código aislado: 1 en la DLQ en los tres casos, y 1, 2 (el reintento de un error desconocido) y 1 entregas |
| A-289 | Una petición y una respuesta que incumplen su esquema, con la validación en `warn` en los dos lados | `flux_rpc_*_requests_total` sumaba **2** por petición en Node, Java y PHP (`invalid_schema` y `ok`), **1** en Rust y **ninguna** `invalid_schema` en Go ni .NET; .NET, además, contaba 2 en `strict` cuando no cumplía la respuesta. Ahora, 1 en los seis: `invalid_schema` en el sitio del `ok` |
| A-290 | `consume()` de jnats 2.20.5 (lote por defecto): 20 eventos, handler de 0,5 s y `ack_wait` de 3 s; `stop()` con 10 pedidos; el durable borrado bajo el consumo | 20 en `num_ack_pending` con 1 en el handler y **29 ejecuciones para 20 eventos** (9 con intento > 1). 1,5 s después de `stop()`, 9 pendientes sin `nak`. Borrado: solo `pullStatusError 409`, `isStopped=false`, y recreado el durable **0 recibidos en 40 s** | SDK de Java: bucle de pull propio |
| A-291 | Pull propio en jnats 2.20.5 (`CONSUMER.MSG.NEXT` + `Dispatcher`) y `dispatcher.drain()` recién hecho el pull | Llegan como mensajes `408`, `100`, `409 Consumer Deleted` y `503`. `drain()` entrega al handler todo lo que el broker ya había marcado como entregado (100 de 100, seis veces, con 0-5 ms de retardo) | SDK de Java: al parar, `drain` y después `nak` |
| A-292 | `publishAsync` con `Nats-TTL` sobre un stream sin `allow_msg_ttl`, y sobre un subject que ningún stream captura | `JetStreamApiException` 10166; `IOException` «503 No Responders Available For Request». `StreamConfiguration` de 2.20.5 no tiene `allow_msg_ttl` | SDK de Java: en desarrollo lo añade al JSON de `STREAM.CREATE` |
| A-293 | jnats 2.20.5 puro a través de un proxy que corta la conexión en los primeros ms tras reconectar (`maxReconnects(-1)`) | `getStatus()` sigue en `CONNECTED`: **100 s sin enterarse** con el `pingInterval` por defecto (2 min); con 2 s lo ve a los 3,8 s y con 10 s a los 9 s. Cortando 500 ms después de reconectar, 0 fallos en 40 ciclos | SDK de Java: `pingInterval` de 10 s |
| A-294 | Un handler de Java que deja su hilo interrumpido, o que lanza `InterruptedException`; después, dos eventos más | El consumidor **moría en silencio**: el hilo que pide mensajes era el mismo, el siguiente `await` lanzaba y nadie lo decía; `isConnected()` seguía en `true`. Ahora la interrupción se consume al volver del código del usuario, y el bucle solo termina si se le pide |
| A-295 | Publicar en un stream lleno (`max_msgs: 1`, `discard: new`) con cada SDK; tiempo hasta que lo dice | El broker contesta 503 con `err_code` 10077. Node, Rust, Java, PHP y Python, ~1 ms. **Go y .NET lo tomaban por «ahora no puedo» y lo repetían 60 s**, para acabar en `PUBLISH_UNKNOWN`: «puede haberse publicado», cuando se sabía que no. Ahora, en el acto en los siete |
| A-296 | Un evento con `2.0`, `1E5`, un entero de 20 cifras o `{"b":1,"10":2}` en `data`, firmado con cada uno de los 7 SDKs y verificado en los 7 | **Legítimo y rechazado con `INVALID_SIGNATURE`**: el `2.0` de Java, Go, Rust, .NET o Python en Node y PHP; las claves numéricas, en Node; los exponentes, además en Python y Java. Reescribían `data` antes de comprobar, y lo guardaban reescrito en la DLQ; `flux dlq replay` también | Se verifica y se guarda el texto de `data` que llegó (01 §2.5, 07 §5.1). Vectores `verify-texto-*` |
| A-297 | Relevar la nkey de un servicio en un nats-server vivo (`SIGHUP`): con las dos claves, y después sin la vieja | Con las dos, entra la nueva y la conexión de la vieja sigue abierta; al retirarla, su conexión se corta y no vuelve a entrar. Los demás servicios no notan nada | `--nkeys` admite dos claves por servicio (06 §2) |
| A-300 | SDK de PHP: 3 000 eventos con handler vacío, un pull de uno en uno, sin y con `tcp_nodelay` en el socket (PHP 8.3, nats-server 2.14.5 local) | **22 msg/s** y **5 945 msg/s**. Sin la opción, el algoritmo de Nagle y el ACK retardado cuestan ~40 ms por pull, también a todo lo que publica. El SDK la pone siempre |
| A-301 | SDK de PHP: un mensaje llega 700 ms después de pedirlo, con el pull ya vencido a los 550 ms | El código que lo devuelve nombraba una clase que no existe: PHP lo dice **al ejecutarlo**, no antes. El error se tragaba como «consumo interrumpido» y el mensaje quedaba retenido 30 s. `sdk-php/tests/ReferenciasTest.php` recorre ahora todo `src/` buscando nombres rotos |
| A-302 | SDK de PHP: `subscribe()` sobre un durable creado con dos `filter_subjects`, o sin ninguno | Se aceptaba: el broker no escribe `filter_subject` en ninguno de los dos casos, y un campo ausente contaba como «no lo informa». El handler recibía eventos de otros subjects. Ahora falla al suscribirse, como en los demás |
| A-310 | `ConsumeAsync` de NATS.Net 2.5.16 con un handler lento y `max_ack_pending` 256; cancelarlo después | Pide los **256** de golpe con uno en el handler, y al cancelar siguen **256** sin confirmar: no devuelve ninguno. Por eso el SDK de .NET tiene su propio bucle de pull |
| A-311 | Pull crudo de 500, `UnsubscribeAsync` tras el primer mensaje, `PING` y leer lo que quede en el canal (4 veces) | Se entregaron 500/500, 500/500, 500/**358** y 408/**371**: la baja de NATS.Net tira lo que aún viaja. Al parar hay que esperar a que la petición en curso termine |
| A-312 | `NatsJSContext.PublishAsync` sin stream y con el broker congelado (`SIGSTOP`) | Las dos fallan con `NatsJSPublishNoResponseException` (a los 0,5 s y 10,5 s): no distingue «no hay stream» de «el acuse se perdió». .NET publica con una petición de core y lee la respuesta |
| A-313 | Un pull cuyo subject de respuesta está bajo el `InboxPrefix` de la conexión de NATS.Net | El multiplexor de la librería reparte por subject y el mensaje de JetStream llega con el del stream: **no se entrega nunca**. Fuera del multiplexor (`_INBOX.<servicio>.flux-pull.<guid>`), sí |
| A-314 | Publicar justo después de `kill -STOP` a nats-server, con la máquina cargada (batería completa) | En 2 de ~20 la publicación **se confirmó**: la parada no había llegado a todos los hilos. Las pruebas esperan a que `/proc/<pid>/task/*/status` diga `T` |
| A-315 | Cerrar un bus de .NET con un responder de rpc y el broker caído | `PingAsync` sin plazo espera a la reconexión: el cierre no terminaba. Ahora solo se hace conectado y con plazo de 2 s |
| A-316 | Broker parado 45 s con un consumidor de cada SDK conectado; tiempo hasta recibir el primer evento nuevo tras levantarlo | Node, Go, Java, PHP y Python, ~1 s; Rust, 8 s; .NET, **19 s** (su espera entre reintentos subía hasta 30 s). Con el tope en 5 s, 1,7 s |
| A-320 | `nats-py` 2.17 por defecto: `js.publish()` con la conexión caída | `TimeoutError`, **y el mensaje se guarda al reconectar** (1 mensaje en el stream): el búfer de 2 MB lo envía después de haber dicho que falló. Con `pending_size=0` falla en el acto (`OutboundBufferLimitError`) y no se guarda. Una publicación denegada por la ACL es el mismo `TimeoutError`; solo el `error_cb` dice `permissions violation` |
| A-321 | `nats-py` 2.17: `drain()` de una suscripción para dejar de pedir sin perder lo que viaja | **Pierde mensajes**: escribe el `PING` por delante de lo que aún tiene en el búfer, así que el `PONG` puede llegar antes de que el broker vea la baja. 2 fallos de 8 con un lote en vuelo. Con la baja, dos `flush()` y luego `drain()`: 0 de 16. Exige `_send_unsubscribe`, que es privado |
| A-322 | `nats-py` 2.17: `nc.drain()` con el broker caído; stream lleno con `discard: new` | `drain()` lanza `ConnectionReconnectingError` y la conexión sigue reconectando. El «lleno» llega como error **503** con `err_code` 10077: tratar todo 503 como «ahora no puedo» lo repetía 60 s (Node lo dice en el acto) |
| A-323 | Handler **síncrono** de Python (`time.sleep(10)`) con `ack_wait` 4 s y dos copias | No sale ningún `WIP`: **la otra copia recibe el mismo evento** (entrega 2) mientras la primera sigue. Con `await asyncio.to_thread(...)` en un handler `async`: una sola entrega. El SDK no lo manda a un hilo (rompería recursos atados al hilo) y el README lo dice |
| A-324 | Versión mínima de `nats-py` para este SDK (suite entera) | 2.11.0: 47 fallos (`StreamConfig` sin `allow_msg_ttl`; además no tiene `BadHeaderError`). 2.12.0, 2.14.0, 2.16.0 y 2.17.0: 295 de 295. `pyproject` decía `>=2.6`; ahora `>=2.12` |
| A-325 | Borrar el ÚLTIMO stream y crear otro sin pausa, en `nats-server` 2.14.5 (87 444 vueltas, tres brokers) | **120 creaciones fallan** con el código 10049 («error creating store for stream»). El motivo solo sale en el log del servidor: `mkdir …/$G/streams: no such file or directory`: sigue quitando los directorios vacíos después de contestar al borrado. No deja nada hecho y repetir basta. Solo les pasa a las pruebas de la CLI, que vacían el broker entre una y otra: `creaStream` repite ese código y ningún otro |
| A-326 | `flux tail` de un stream de estado y dos escrituras seguidas de la misma clave en cuanto dice «Ctrl+C para salir» (240 veces cada versión) | Avisaba **antes** de pedir mensajes: 6 veces no se vio la primera revisión, porque la segunda la sustituye (`max_msgs_per_subject: 1`). Avisando cuando ya lee: 1 de 240, que ninguna herramienta puede evitar. La última revisión se ve siempre |
A-180 a A-189 los reproducen `examples/ecosistema/test/ecosistema.test.mjs` (A-182 a A-187; `NATS_SERVER=… FLUX_REQUIRE_BROKER=1 FLUX_REQUIRE_PHP=1 npm test` en `examples/ecosistema`), `examples/ecosistema/test/guia.test.mjs` (A-188), `examples/ecosistema/test/mutantes.mjs` y `cli/test/mutantes-new.mjs` (A-189); A-180 y A-181 se midieron ejecutando la versión de `fase-4-gateway` de `scripts/dev-secure.mjs` y `scripts/bundle-schemas.mjs` sobre una copia, y A-184 con un `publish` del SDK de Node fuera de un handler (ni uno ni otro tienen prueba propia: lo medido es el estado «antes», y el «después» lo cubren las pruebas de arriba).
| A-327 | Escenario C de `bench/` (modo rápido, tres corridas alternas de cada versión, máquina tranquila) con el SDK de Node antes y después de corregir A-170 (`import()` una vez por proceso) | A concurrencia 1, 16 y 256, HTTP con keep-alive hacía **10–12×, 4.1–5.8× y 2.9–3.7×** más llamadas por segundo que `request`/`respond`; ahora **3.2–4.0×, 1.6–2.1× y ~1×**. La CPU por llamada pasa de 11–13×, 5.8–8.1× y 4.5–5.5× la de HTTP a **3.7–4.7×, 2.2–2.8× y 1.4–1.6×**. `bench/RESULTS.md` (A-175) es anterior a la corrección: su escenario C describe el SDK viejo |
| A-328 | Vaciar un stream, borrar un durable y recrearlo seguido, en `nats-server` 2.14.5 (19 764 vueltas; visto una vez en CI) | **2 creaciones fallan** con el código 10012 («rename …/o.dat.tmp …/o.dat: no such file or directory») y **el durable no queda creado**. El borrado no espera a la escritura de estado que el durable viejo tenga a medias (`filestore.go`, `writeState` sin candado), y la del nuevo usa el mismo fichero temporal. Repetir una vez bastó. `flux state resync` ya reintenta la creación tres veces y, si no puede, lo dice; un script propio que borre y recree un durable debe hacer lo mismo |
| A-329 | Perfil de CPU de quien llama con `bus.request` (Node 22, concurrencia 16) y la opción `noAsyncTraces` de la librería de NATS | **El 31 % de su CPU era construir errores con su traza que no llegan a lanzarse**: `RequestError` y `TimeoutError`, uno de cada por petición, y también en cada `js.publish`. Con la opción, quien llama pasa de 68 a 54 µs por petición y `publish()` de 65–73 a **51 µs por evento** (de 14–16 000 a 19 300 eventos/s con 32 en vuelo). El error que recibe la aplicación —`RPC_UNAVAILABLE`, `RPC_TIMEOUT`, `NOT_PROVISIONED`— **sigue señalando la línea de quien llamó**; solo la pierde la causa interna. Queda un `RequestError("cancelled")` por petición, dentro de la librería |
| A-330 | Las respuestas de `respond()`: una escritura de red cada una, o agrupadas por vuelta del bucle de eventos con un tope de 4, de 8 o sin tope (µs de CPU por petición sumando los tres procesos) | La librería solo agrupa lo que se publica en la misma microtarea. Concurrencia 16: suelto **156** µs y 15 900 peticiones/s; tope 4, 143 y 15 100; **tope 8, 125 y 16 000**; sin tope, 129 pero **9 900/s** y p50 de 0.97 a 1.70 ms, porque quien llama espera a la última. Llegadas a ritmo fijo de 8 000/s: suelto 185–191, tope 8, 162; a 500/s no hay diferencia. Se eligió **8**. Agrupar igual los `ack` no se hizo: los eventos se atienden de uno en uno y un handler que espera a su base de datos no deja nada que agrupar |
| A-331 | Dar a `subscribe()` de Node el handler y las opciones cambiados de sitio (desde JavaScript, sin el compilador de TypeScript) | **No fallaba**: creaba el durable, cada evento daba `RETRYABLE UNKNOWN` dos veces y **la historia entera iba a la DLQ**. El aviso no decía el motivo («handler is not a function») en ninguno de los siete SDKs. Ahora `subscribe()` y `state.watch()` (y `subscribe()` de Python) lo rechazan antes de crear nada, y el aviso de un reintento lleva el motivo, salvo en un evento `confidential` o `restricted`, donde solo va el tipo de error |
| A-332 | El escenario C de `bench/` con A-329 y A-330 aplicadas: la versión anterior y la nueva intercaladas (3–5 repeticiones), y la malla oficial del escenario (`--escenario c --reps 3`), con la máquina tranquila | **CPU por petición** (los tres procesos): concurrencia 16, de 181 a **148 µs (−18 %)** con el mismo ritmo; 256, de 122 a **89 µs (−27 %)** y de 20 700 a **29 000 peticiones/s (+40 %)**; con una sola petición en vuelo, sin diferencia apreciable (487 y 475). **Contra HTTP con keep-alive** (malla oficial, concurrencia 1, 16 y 256): la CPU por llamada de flux es **3.6×, 2.2× y 1.2×** la de HTTP, y HTTP hace **3.0× y 2.0×** más llamadas por segundo con 1 y 16; **con 256 las hace flux (1.28×)**. Lo que queda es sobre todo `nats-server` y el salto de más: NATS sin el SDK ya cuesta 2.4×, 1.2× y 0.65× |
| A-333 | Un subject o un nombre de servicio con un **salto de línea al final** (`pedidos.pedido.v1.creado\n`), y un dominio reservado (`rpc.pedidos.v1.creado`), en los siete SDKs | **Python, PHP y .NET aceptaban el salto de línea**: su `$` casa también antes de un `\n` final. Python aceptaba además los cuatro dominios reservados en `publish()` y `subscribe()`. Corregido con coincidencia completa (`fullmatch`, `/D` y `\z`); el caso está en `protocol.json` → `naming.subject.invalid`, que leen los siete |
| A-334 | `nats-py` 2.12 y 2.17: la **primera** conexión con `max_reconnect_attempts=-1` ante una credencial rechazada, una CA ajena, un host fuera de los SAN, TLS contra un broker sin TLS (2.17) y mTLS sin certificado | **No falla nunca**: reintenta sin fin (cortado a los 4 s). Con `allow_reconnect=False` es un error en 0.6–10 ms, y a un broker caído lo sigue esperando. El SDK conecta así la primera vez y activa la reconexión después |
| A-335 | `nats-py` 2.12 con `tls=` contra un broker **sin TLS**; y qué hace cuando caduca el JWT del usuario | **Conecta en texto plano** y manda ahí las credenciales, sin avisar (2.17 da error). El SDK lo corta antes de enviar el `CONNECT`. Al caducar el JWT, 2.12 **cierra la conexión para siempre**; 2.17 reconecta. El SDK reconecta con las dos |
| A-336 | Saber si una suscripción se ha denegado en `nats-py` 2.17: 1 500 suscripciones sin permiso y, tras cada una, uno o dos `flush()` | Con **un** `flush()`, **346 de 1 500 denegaciones pasan sin verse**; con dos, 0. La librería escribe el `PING` directo al socket y puede adelantar al `SUB` que sigue en su búfer. Además pasa a minúsculas el texto entero del aviso, así que el subject denegado se compara sin distinguirlas |
| A-337 | El SDK de Python en la suite de interoperabilidad (I1 a I5, dieciséis combinaciones de Node, Rust, Go y Python) y en los vectores cruzados de los siete SDKs | **80 de 80** casos; 33 vectores básicos, 87 de estado, 100 de petición/respuesta y 93 de ajustes, idénticos. Los cuatro mutantes de Python (`mutantes-sdk.mjs`) se detectan |
| A-338 | Coste de `bus.request` en Python (3.13, `nats-py` 2.17, concurrencia 16, dos procesos, broker local sin TLS, 20 000 peticiones, tres pasadas alternas) frente a `nats-py` a pelo con un cuerpo de 600 bytes | flux: **4 700–5 300 peticiones/s y 219–305 µs de CPU** por petición (quien llama, quien responde y el broker); a pelo, 14 700–16 300 y 68–74 µs. La diferencia es construir, serializar y validar los dos sobres en Python. Medido con un guion aparte, no con `bench/`; sin TLS, firma ni L3 |
A-19 a A-27 los reproduce `sdk-node/test/integration/` (`acl.test.ts`, `auth.test.ts`,
`tls.test.ts`), contra nats-server 2.14.5 y `@nats-io/*` 3.4.0. A-28 a A-30 los reproduce
`sdk-rust/tests/security.rs`, contra nats-server 2.14.5 y `async-nats` 0.50. A-77 y A-78 los reproducen
`sdk-rust/tests/state.rs` (`varios_servidores_*`, `watch_vivo_sobrevive_a_un_resync`) y
`sdk-node/test/integration/state.test.ts` (`un watch VIVO sobrevive a …`), contra los mismos.
A-130 a A-135 los reproduce `node conformance/cross-sdk.mjs --only node,rust --exigir state,rpc` (y cada `--mutant`; A-131 y A-133 se hicieron a mano sobre **copias** del código y de los ficheros, sin tocar el repo, y no tienen script propio), contra los arneses de Node y de Rust: sin broker.
A-120 a A-129 los reproducen `sdk-node/test/ajustes.test.ts`, los tests unitarios de `sdk-rust/src/{envelope,canonical,rpc}.rs`, la prueba de broker «la excepción única de la comprobación 4» de `sdk-node/test/integration/rpc.test.ts`, `sdk-rust/tests/rpc.rs` y `cli/test/rpc.test.mjs`, y los 93 vectores de `conformance/ajustes.mjs` (`node conformance/ajustes.mjs`; la exploración, `node conformance/harness/explorar-divergencias.mjs`).
A-110 a A-116 los reproducen `cli/test/rpc.test.mjs` (con un `nats-server` propio, la CLI como proceso y responders escritos a mano sobre NATS
crudo) y `cli/test/rpc-modelo.test.mjs` (sin broker), contra nats-server 2.14.5 y `@nats-io/*` 3.4.0.
A-150 a A-166 los reproducen `gateway/test/` (A-150 a A-154, A-161 y A-162: `medidas.test.mjs`; A-155: `firma.test.mjs`; A-157 a A-160: `e2e-hooks.test.mjs` y `e2e-salida.test.mjs`; A-163 a A-166: `e2e-entrada.test.mjs`, `e2e-ciclo.test.mjs`) y, para el `id` determinista, `sdk-node/test/external-id.test.ts` y `sdk-node/test/integration/external-id.test.ts` (A-156 y A-157), contra nats-server 2.14.5, `@nats-io/*` 3.4.0 y Node 22.23.5; los vectores del `id` están en `conformance/cases/cross-sdk-external-id.json`.
A-200 a A-208 los reproduce `sdk-java/` contra nats-server 2.14.5 y `jnats` 2.20.5 (`NATS_SERVER=… FLUX_REQUIRE_BROKER=1 mvn -f sdk-java/pom.xml test`, con los permisos de
`gen-acl.mjs` y los streams de `flux provision`): A-200 y A-201 en `TlsIntegrationTest` y `SecurityIntegrationTest` (A-200 ejecuta la librería sola en otra JVM y la mata), A-202 en
`RpcIntegrationTest` (`respondSinPermiso`, `respondSinPermisoNoEsUnaCarrera`) y `SecurityUnitTest`, A-203 y A-208 en `RpcIntegrationTest`, A-204 en `SecurityIntegrationTest`, A-206 y A-207 en
`StateIntegrationTest`. **Sin test propio**, medidos a mano con una sonda de `jnats` sola: la recuperación del `consume()` tras borrar el durable (A-205: 13 ms hasta el `409`, 89 169 ms hasta la
primera entrada) y los tiempos de `iterate` de A-206. Los **mutantes** (`node sdk-java/mutantes.mjs`): cada garantía de estas capacidades se estropea en una copia y alguna prueba debe fallar.
A-79 a A-89 los reproducen `sdk-node/test/rpc.test.ts` (A-79: la guarda de CONNECT; el resto, contra una red en memoria que hace solo lo que se
midió) y `sdk-node/test/integration/rpc.test.ts` (A-80 a A-89, contra nats-server 2.14.5 y `@nats-io/*` 3.4.0 con los permisos exactos de `rpc.acl`; A-82, A-83 y A-85 son
también de la propia librería, y A-80 se prueba por su consecuencia: `respond()` falla al arrancar). **Sin test propio**, medidos a mano con una sonda: que `nc.request` con
`timeout: Infinity` vale 1 ms (A-85), el p50/p99 de la llamada (A-86) y el tiempo del `drain` de la conexión (A-83).
A-31 a A-50 los ejecuta [`conformance/state-broker.mjs`](../../conformance/state-broker.mjs) contra
nats-server 2.14.5 y `@nats-io/*` 3.4.0 (`NATS_SERVER=… node conformance/state-broker.mjs`: 35 casos más 5 comprobaciones de los
ejemplos byte a byte; un nodo, una ACL escrita a mano y un cluster de tres nodos).
A-56 a A-76 los ejecuta [`conformance/rpc-broker.mjs`](../../conformance/rpc-broker.mjs) contra nats-server 2.14.5 y
`@nats-io/*` 3.4.0, y contra `async-nats` 0.50 por una sonda de Rust (`NATS_SERVER=… node conformance/rpc-broker.mjs`: 27 casos más 7
comprobaciones de los ejemplos byte a byte y de los vectores; un nodo, una ACL escrita a mano y un cluster de tres nodos; con cuatro
mutantes, `--mutant`, que deben hacer fallar el runner).

A-140 a A-149 los ejecutan [`conformance/security.mjs`](../../conformance/security.mjs) (casos S30 a S34, con la operación `sdk_script`: cada instancia es un proceso con el
SDK de Node, `conformance/security/participante-node.mjs`, o con el de Rust, `sdk-rust/examples/rpc_participant.rs`, bajo los permisos que genera
`gen-acl.mjs` y tras `flux provision`) y [`conformance/interop-rpc.mjs`](../../conformance/interop-rpc.mjs) (I1 a I5, cada uno en cuatro combinaciones de
quien llama y quien responde), contra nats-server 2.14.5, `@nats-io/*` 3.4.0 y `async-nats` 0.50; los mutantes, `conformance/security/mutantes.mjs` y
`mutantes-sdk.mjs`.

**Qué caso cubre cada una.** Las de la **petición/respuesta** (A-15 … A-18 y A-56 … A-76) son casos de
[`conformance/cases/rpc-semantics.json`](../../conformance/cases/rpc-semantics.json): cada caso lleva su lista `covers` (A-15 → A-56, A-16 → A-68,
A-17 → A-66, A-18 → A-67). **Sin caso**, medido a mano en una exploración: la latencia p50/p99 de un responder en otro nodo (A-75), el recuento
de la carrera del acuse con 400 peticiones (A-67) y que `unsubscribe` y `drain` no pierden nada con 400 peticiones seguidas contra un nodo local
(no concluyente: no se pudo reproducir la ventana de red).
Las observaciones **del broker** ya son casos de
[`conformance/cases/security-acl.json`](../../conformance/cases/security-acl.json) (el mapa
completo es su bloque `brokerObservations`): A-1 → S9 · A-2 → S6, S9 · A-3 → S1 · A-4 → S2 ·
A-5 → S3 · A-6 → S4 · A-7 → S6 · A-8 → S5 · A-8a → S1, S2 · A-8c → S10 · A-8f → S6, S13 ·
A-19, A-20 → S12 · A-21 → S13 · A-22 → S6 · A-24 → S8 (la parte del broker) · A-25 → S14 ·
A-27 → S10, S11 · A-29 → S11 · A-14 → S15, S17 · A-32, A-33 → S15 · A-38 → S15, S17, S18 · A-39 → S18 ·
A-40 → S17 · A-44 → S19 · A-45 → S16.
Las del **estado** (A-9 … A-14 y A-31 … A-50; las que dependen de la ACL —A-14, A-32, A-33, A-38 a A-40, A-44, A-45— se repiten bajo los permisos generados en S15 a S19) son casos de
[`conformance/cases/state-broker.json`](../../conformance/cases/state-broker.json) y
[`state-semantics.json`](../../conformance/cases/state-semantics.json): cada caso lleva su lista `covers`.
**No tienen caso** porque son del SDK o de la librería (A-8b, A-26, A-28, A-30; los cubren
`verify-acl.mjs` y los tests de los SDKs) o
necesitan otra forma de arrancar el servidor (A-8d, la misma nkey en dos accounts: no arranca;
A-23, el modo operador/JWT; A-8e y A-24, la parte de `connect()` que se cuelga: son de la
librería y de la CLI).
