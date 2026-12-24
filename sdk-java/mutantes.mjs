#!/usr/bin/env node
/**
 * Mutantes del SDK de Java: una prueba que solo se ha visto en verde no demuestra que detecte nada.
 *
 *   node sdk-java/mutantes.mjs                  # todos
 *   node sdk-java/mutantes.mjs --only pull,host # los que contengan esas palabras
 *   node sdk-java/mutantes.mjs --list
 *
 * Cada mutante ESTROPEA A PROPÓSITO una garantía importante en una COPIA del SDK (`sdk-java/target/mutantes/<id>/`; el código del
 * repo no se toca) y ejecuta las pruebas que deben vigilarla: DEBEN fallar. Antes de mutar se ejecutan SIN mutar: si no pasan, no
 * demuestran nada. Un mutante que no rompe ninguna prueba, o que ni siquiera compila, hace fallar el script.
 *
 * Necesita lo mismo que las pruebas con broker (NATS_SERVER, node, openssl, `npm install` en cli/) y, sin red, `MVN_OFFLINE=1`.
 * Sale con 0 si todos fueron detectados, 1 si alguno no, 2 si el entorno está mal montado.
 */
import { spawnSync } from "node:child_process";
import { cpSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const SDK = dirname(fileURLToPath(import.meta.url));
const COPIAS = join(SDK, "target", "mutantes");
const F = "src/main/java/com/flux/";

/** { id, que, archivo, de, a, pruebas }: `de` debe aparecer EXACTAMENTE una vez en `archivo`. */
const MUTANTES = [
  // ── seguridad ──
  { id: "primera-conexion-de-la-libreria", que: "esperar al broker con `connectReconnectOnConnect` en vez del bucle propio (A-200): se cuelga ante lo que esperar no arregla",
    archivo: "FluxBus.java", de: "return Nats.connect(built);", a: "return Nats.connectReconnectOnConnect(built);", pruebas: ["TlsIntegrationTest#caQueNoFirmo"], cuelga: true },
  { id: "auth-como-transitorio", que: "una credencial rechazada se reintenta en vez de fallar con CONNECTION_REJECTED",
    archivo: "Security.java", de: "if (thrown instanceof AuthenticationException) {", a: "if (false && thrown instanceof AuthenticationException) {", pruebas: ["TlsIntegrationTest#usuarioYContrasena"], cuelga: true },
  { id: "host-sin-verificar", que: "no exigir que el certificado cubra el host (la libreria sola no lo hace)",
    archivo: "Security.java", de: '                p.setEndpointIdentificationAlgorithm("HTTPS");\n                ssl.setSSLParameters(p);', a: "                ssl.setSSLParameters(p);", pruebas: ["TlsIntegrationTest#hostFueraDeLosSan"] },
  { id: "mtls-sin-diagnostico", que: "no distinguir un broker que exige certificado de cliente de uno mudo: espera para siempre",
    archivo: "FluxBus.java", de: "if (permanent == null && tls != null && attempt.exceptions().stream()", a: "if (false && permanent == null && tls != null && attempt.exceptions().stream()", pruebas: ["TlsIntegrationTest#tlsMutuoSinCertificadoDeCliente"] },
  { id: "credenciales-vacias", que: "una credencial vacía (variable de entorno sin definir) degrada a «sin credenciales»",
    archivo: "Security.java", de: "if (value == null || value.trim().isEmpty()) {\n            throw new InvalidCredentialsException", a: "if (value == null) {\n            throw new InvalidCredentialsException", pruebas: ["SecurityUnitTest#valoresVacios"] },
  { id: "inbox-comun", que: "no fijar el inbox privado `_INBOX.<servicio>`: el broker deniega la suscripcion a su propio inbox",
    archivo: "FluxBus.java", de: "                .inboxPrefix(inboxPrefix)\n", a: "", pruebas: ["SecurityIntegrationTest#cicloDeExtremoAExtremo"] },
  { id: "crear-antes-de-preguntar", que: "crear el consumidor sin preguntar antes (CONSUMER.CREATE no se concede en produccion)",
    archivo: "FluxBus.java", de: "ConsumerInfo found = ensureConsumer(stream, durable, subject, requested,", a: "ConsumerInfo found = true ? jsm.addOrUpdateConsumer(stream, requested) : ensureConsumer(stream, durable, subject, requested,", pruebas: ["SecurityIntegrationTest#cicloDeExtremoAExtremo"] },
  { id: "peticiones-sin-vigilar", que: "las peticiones a la API de JetStream no compiten con la denegacion: timeout de la libreria en vez de PERMISSION_DENIED",
    archivo: "FluxBus.java", de: "return listener.denials.guard(options.service, subjects, hint, call::call);", a: "return true ? call.call() : listener.denials.guard(options.service, subjects, hint, call::call);", pruebas: ["SecurityIntegrationTest#publicarEnUnDominioAjeno"] },
  { id: "publish-sin-vigilar", que: "un publish denegado espera el timeout en vez de fallar con PERMISSION_DENIED",
    archivo: "FluxBus.java", de: "Publishing.untilKnown(timeout -> listener.denials.race(options.service, subject, null,\n                            () -> jetStream.publishAsync(subject, ttl, body,\n                                    io.nats.client.PublishOptions.builder().messageId(messageId).build()), timeout),", a: "Publishing.untilKnown(timeout -> jetStream.publishAsync(subject, ttl, body,\n                            io.nats.client.PublishOptions.builder().messageId(messageId).build())\n                            .get(timeout, java.util.concurrent.TimeUnit.MILLISECONDS),", pruebas: ["SecurityIntegrationTest#publishDenegado"] },
  { id: "aviso-despues-de-la-operacion", que: "registrar el aviso de denegacion DESPUES de lanzar la operacion: un -ERR que llega entre medias se pierde y quien llama espera su timeout",
    archivo: "Denials.java", de: "        CompletableFuture<Denial> denial = watch(subject);\n        CompletableFuture<Denial> inbox = null;", a: "        CompletableFuture<T> adelantada = start.get();\n        start = () -> adelantada;\n        CompletableFuture<Denial> denial = watch(subject);\n        CompletableFuture<Denial> inbox = null;", pruebas: ["SecurityUnitTest#laDenegacionQueLlegaAntesDeEsperarNoSePierde"] },
  { id: "sonda-de-pull", que: "no comprobar el permiso de pull al suscribirse: el consumidor queda inerte y parece sano (A-20)",
    archivo: "FluxBus.java", de: "            ensurePullAllowed(stream, durable);\n", a: "            if (stream == null) ensurePullAllowed(stream, durable);\n", pruebas: ["SecurityIntegrationTest#pullDenegadoHaceFallarSubscribe"] },
  { id: "not-provisioned-como-denegacion", que: "«falta y no puedo crearlo» se da como PERMISSION_DENIED",
    archivo: "FluxBus.java", de: "throw new NotProvisionedException(ResourceKind.STREAM, name, null, options.service, denied.subject(), null,\n                    denied);", a: "throw denied;", pruebas: ["SecurityIntegrationTest#streamSinAprovisionar"] },
  { id: "aviso-en-cada-ack", que: "avisar del ack denegado en cada mensaje en vez de una vez por subject",
    archivo: "Denials.java", de: "return seen.putIfAbsent(normalize(d.subject()), d.operation()) == null ? d : null;", a: "return d;", pruebas: ["SecurityIntegrationTest#ackDenegadoSoloTieneElLog"] },

  // ── estado ──
  { id: "estado-sin-cabecera-de-secuencia", que: "publicar sin `Nats-Expected-Last-Subject-Sequence`: dos instancias del dueño se pisan y una versión vieja sobrescribe a una nueva",
    archivo: "FluxState.java", de: ".messageId(id).expectedLastSubjectSequence(expected).build())", a: ".messageId(id).build())", pruebas: ["StateIntegrationTest#conflictoDeterminista", "StateIntegrationTest#escritoresConcurrentes"] },
  { id: "estado-version-que-no-avanza", que: "escribir una versión que no avanza (el `stale` no se decide)",
    archivo: "FluxState.java", de: "if (actual != null && actual.version != null && version <= actual.version) {", a: "if (false && actual != null && actual.version != null && version <= actual.version) {", pruebas: ["StateIntegrationTest#stale"] },
  { id: "estado-sin-reconocer-el-propio-mensaje", que: "no reconocer el propio mensaje (paso 1b): un acuse perdido se convierte en `stale` con su propio dato",
    archivo: "FluxState.java", de: "if (actual != null && actual.ids.contains(id)) {", a: "if (false && actual != null && actual.ids.contains(id)) {", pruebas: ["StateIntegrationTest#elPropioMensajeSeReconoce"] },
  { id: "estado-conflicto-solo-10071", que: "reconocer solo el código 10071 del conflicto: bajo carrera en un cluster el broker da el 10164 y el SDK no reintenta",
    archivo: "FluxState.java", de: "static final List<Integer> CONFLICT_CODES = List.of(10071, 10164);", a: "static final List<Integer> CONFLICT_CODES = List.of(10071);", pruebas: ["StateUnitTest#losDosCodigosDelConflicto"] },
  { id: "estado-el-watch-pide-stream-info", que: "abrir el watch pidiendo `STREAM.INFO` del stream de estado (lista todas las claves y tenants: ningún observador lo tiene concedido, A-39)",
    archivo: "FluxState.java", de: "            w.start();\n", a: "            bus.jsm.getStreamInfo(stream);\n            w.start();\n", pruebas: ["StateIntegrationTest#cicloDe100Claves"] },
  { id: "estado-onsynced-no-inmediato", que: "esperar a una entrada para dar `onSynced` aunque el contrato esté vacío: el servicio queda «sincronizando» para siempre",
    archivo: "FluxState.java", de: "if (found.getNumPending() == 0 && found.getNumAckPending() == 0) {", a: "if (false && found.getNumPending() == 0 && found.getNumAckPending() == 0) {", pruebas: ["StateIntegrationTest#onSyncedConContratoVacio"] },
  { id: "estado-no-reabre-un-durable-borrado", que: "no avisar ni reabrir cuando el durable se borra (`flux state resync`)",
    archivo: "PullLoop.java", de: "if (code == 404 || code == 503 || code == 409 && text.contains(\"Deleted\")) {", a: "if (code == -1) {", pruebas: ["StateIntegrationTest#resync", "EntregaIntegrationTest#unDurableBorradoSeReabreYSeAvisa"] },
  { id: "estado-filtro-sin-comprobar", que: "no comprobar el filtro del durable aprovisionado: entregaría las claves de otro tenant sin ningún error",
    archivo: "FluxState.java", de: "if (!java.util.Objects.equals(requested.getFilterSubject(), eff) || (filters != null && filters.size() > 1)) {", a: "if (false) {", pruebas: ["EntregaIntegrationTest#unDurableDeEstadoRecreadoConElFiltroDeOtroTenantNoSeConsume"] },
  { id: "estado-identidad-del-sobre", que: "fiarse del sobre y no del subject: un mensaje de otro tenant llega al handler",
    archivo: "FluxState.java", de: "if (!tenant.equals(event.tenantid())) {", a: "if (false) {", pruebas: ["StateIntegrationTest#sobreQueMiente"] },
  { id: "estado-clasificacion-de-la-conexion", que: "usar `internal` y no `confidential` como clasificación por defecto de un estado (retención de 30 días en vez de 7 para un dato personal)",
    archivo: "FluxState.java", de: "StateEnvelope.assertClassification(po.classification == null ? null : po.classification.wire());", a: "StateEnvelope.assertClassification(po.classification == null ? \"internal\" : po.classification.wire());", pruebas: ["StateIntegrationTest#elSobreEnElBroker"] },

  // ── petición/respuesta ──
  { id: "fence-cuenta-antes-de-registrar", que: "contar el callback ANTES de registrar la denegacion: la espera de `respond()` puede pasar entre medias y el dueño arranca mudo",
    archivo: "Denials.java", de: "        try {\n            Denial d = parse(text);", a: "        delivered.incrementAndGet();\n        try {\n            Denial d = parse(text);", pruebas: ["RpcIntegrationTest#respondSinPermisoNoEsUnaCarrera"] },
  { id: "rpc-suscripcion-con-comodin", que: "suscribirse a `rpc.<dominio>.>` en vez de al subject exacto: una operación que nadie atiende recibe interés y quien llama espera su timeout (A-64)",
    archivo: "FluxRpc.java", de: "dispatcher.subscribe(state.subject, o.service, state::accept);", a: "dispatcher.subscribe(\"rpc.\" + p.domain() + \".>\", o.service, state::accept);", pruebas: ["RpcIntegrationTest#soloElInboxPropio"] },
  { id: "rpc-sin-grupo-de-cola", que: "suscribirse sin el grupo de cola: dos instancias del dueño atienden CADA petición",
    archivo: "FluxRpc.java", de: "dispatcher.subscribe(state.subject, o.service, state::accept);", a: "dispatcher.subscribe(state.subject, state::accept);", pruebas: ["RpcIntegrationTest#dosInstancias"] },
  { id: "rpc-denegacion-sin-competir", que: "esperar la respuesta sin competirla con el aviso de denegación: un permiso que falta se ve como un RPC_TIMEOUT",
    archivo: "FluxRpc.java", de: "reply = bus.listener.denials.race(options().service, p.subject, hintCaller(p.subject), \"_INBOX.\" + options().service + \".\",\n                    hintInbox(), () -> bus.connection.request(p.subject, p.bytes), p.timeoutMs);", a: "reply = bus.connection.request(p.subject, p.bytes).get(p.timeoutMs, TimeUnit.MILLISECONDS);", pruebas: ["RpcIntegrationTest#llamadaDenegada"] },
  { id: "rpc-no-vigila-el-inbox", que: "no vigilar la suscripción al inbox privado: sin permiso las respuestas no llegan y quien llama solo ve un timeout",
    archivo: "FluxRpc.java", de: "hintCaller(p.subject), \"_INBOX.\" + options().service + \".\",\n                    hintInbox(), () ->", a: "hintCaller(p.subject), null,\n                    null, () ->", pruebas: ["RpcIntegrationTest#sinPermisoDeInbox"] },
  { id: "rpc-respond-arranca-mudo", que: "no esperar el aviso de denegación de la suscripción: un dueño sin permiso arranca mudo y parece un servicio caído",
    archivo: "FluxRpc.java", de: "Operation denied = bus.listener.denials.deniedOperation(state.subject);", a: "Operation denied = null;", pruebas: ["RpcIntegrationTest#respondSinPermiso"] },
  { id: "rpc-id-nuevo-por-reintento", que: "reconstruir la petición en cada reintento: el dueño no puede reconocer la orden repetida (RPC_TIMEOUT no dice que no se ejecutó)",
    archivo: "FluxRpc.java", de: "sleep((long) RETRY_PAUSE_MS * attempt);\n                    }\n                    continue;", a: "sleep((long) RETRY_PAUSE_MS * attempt);\n                    }\n                    prep = prepare(parent != null ? parent : EventContext.ROOT, operation, data, options != null ? options : new RequestOptions());\n                    continue;", pruebas: ["RpcIntegrationTest#reintentosConElMismoId"] },
  { id: "rpc-causationid-sin-comprobar", que: "no comprobar que la respuesta es a ESTA petición (causationid): una respuesta ajena se acepta",
    archivo: "FluxRpc.java", de: "if (!p.event.id().equals(event.causationid())) {", a: "if (false) {", pruebas: ["RpcIntegrationTest#cincoComprobaciones"] },
  { id: "rpc-excepcion-ancha", que: "aceptar como «petición ilegible» cualquier error con tenantid system: una respuesta hostil escapa de la comprobación 4",
    archivo: "FluxRpc.java", de: "return isError && \"system\".equals(event.tenantid()) && event.id() != null && event.id().equals(event.correlationid());", a: "return isError && \"system\".equals(event.tenantid());", pruebas: ["StateUnitTest#errorDeUnaPeticionIlegible", "RpcIntegrationTest#laExcepcionEsEstrecha"] },
  { id: "rpc-parada-sin-esperar", que: "no esperar a los handlers en vuelo al parar: se pierde lo que se atiende",
    archivo: "FluxRpc.java", de: "while (inFlight.get() > 0) {", a: "while (inFlight.get() < 0) {", pruebas: ["RpcIntegrationTest#paradaOrdenada"] },
  { id: "rpc-ventana-sin-require", que: "aplicar la ventana de 300 s aunque la firma no esté en `require`: rechaza peticiones legítimas de un reloj desajustado",
    archivo: "FluxRpc.java", de: "if (o.signing != null && o.signing.verifyMode() == Signing.VerificationMode.REQUIRE) {", a: "if (true) {", pruebas: ["RpcIntegrationTest#sinRequireNoHayVentana"] },
  { id: "rpc-limpieza-de-la-libreria", que: "dejar la limpieza de peticiones de la librería en 5 s: una llamada de más de 5 s da RPC_UNAVAILABLE (la misma CancellationException que un `no responders`, A-203)",
    archivo: "FluxBus.java", de: "                .requestCleanupInterval(Duration.ofSeconds(60))\n", a: "", pruebas: ["RpcIntegrationTest#timeoutMayorQueLaLimpiezaDeLaLibreria"] },
  { id: "rpc-error-desconocido-con-su-texto", que: "responder con el texto de una excepción desconocida: puede llevar datos personales (la fila de un driver)",
    archivo: "FluxRpc.java", de: "return new RpcEnvelope.ErrorData(retryable ? \"retryable\" : \"permanent\", \"UNKNOWN\", \"error interno del servicio\", null);", a: "return new RpcEnvelope.ErrorData(retryable ? \"retryable\" : \"permanent\", \"UNKNOWN\", String.valueOf(e.getMessage()), null);", pruebas: ["RpcIntegrationTest#erroresDesconocidos"] },
  { id: "rpc-peticion-sin-reply-se-ejecuta", que: "atender una petición sin subject de respuesta: una orden que nadie espera se ejecuta a ciegas",
    archivo: "FluxRpc.java", de: "if (reply == null || reply.isEmpty()) {", a: "if (false) {", pruebas: ["RpcIntegrationTest#peticionesQueNoSePuedenAtender"] },
  // ── correcciones 1.1 ──
  { id: "dlq-sin-contar-cabeceras", que: "decidir si la copia cabe sin contar las cabeceras: una de 1 MiB justo no entra nunca (A-278)",
    archivo: "Dlq.java", de: "return max - HEADERS_BYTES - msgId.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;", a: "return max;", pruebas: ["DlqIntegrationTest#laCopiaQueMideUnMiBJustoNoCabePorLasCabeceras"] },
  { id: "pull-latido-al-limite", que: "un latido de 5 s: una peticion perdida se nota a los 15 s justos, fuera de plazo (A-285)",
    archivo: "PullLoop.java", de: "HEARTBEAT_MILLIS = 4_000;", a: "HEARTBEAT_MILLIS = 5_000;", pruebas: ["EntregaIntegrationTest#cadaPeticionLlevaLatidoYUnaPerdidaSeNotaEn15s"] },
  { id: "dlq-plazo-en-la-ultima", que: "aplicar el plazo de 15 s tambien en la ultima entrega: despues de ella nadie mas guarda el evento",
    archivo: "Dlq.java", de: "|| (!last && (System.nanoTime()", a: "|| ((System.nanoTime()", pruebas: ["DlqIntegrationTest#soloLaUltimaEntregaInsisteSinPlazo"] },
  { id: "durable-con-dos-filtros", que: "dar por bueno un durable con dos `filter_subjects` o sin filtro",
    archivo: "FluxBus.java", de: "if (!filter.equals(eff)) {", a: "if (eff != null && !filter.equals(eff)) {", pruebas: ["EntregaIntegrationTest#subscribeRechazaUnDurableConDosFiltrosOSinNinguno"] },
  { id: "usuario-metricas-sin-aislar", que: "un sumidero que lanza decide que pasa con el evento (A-288)",
    archivo: "FluxBus.java", de: "user.metrics(options.metrics)", a: "options.metrics", pruebas: ["CodigoUsuarioIntegrationTest#metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento"] },
  { id: "usuario-onpoison-sin-aislar", que: "un onPoison que lanza pierde el evento ilegible",
    archivo: "FluxBus.java", de: "user.onPoison(options.onPoison)", a: "options.onPoison", pruebas: ["CodigoUsuarioIntegrationTest#metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento"] },
  { id: "usuario-ondlq-sin-aislar", que: "un onDlq que lanza re-ejecuta el handler",
    archivo: "FluxBus.java", de: "user.onDlq(options.onDlq)", a: "options.onDlq", pruebas: ["CodigoUsuarioIntegrationTest#metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento"] },
  { id: "usuario-regla-sin-aislar", que: "una regla que lanza pierde el evento",
    archivo: "FluxBus.java", de: "wrapRules(user::rule)", a: "wrapRules((n, r) -> r)", pruebas: ["CodigoUsuarioIntegrationTest#metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento"] },
  { id: "usuario-firma-sin-aislar", que: "un aviso de la firma que lanza cambia el destino del evento",
    archivo: "FluxBus.java", de: "warn -> user.consumer(\"el aviso de la firma\", warn)", a: "warn -> warn", pruebas: ["CodigoUsuarioIntegrationTest#metricasAvisosYReglasQueLanzanNoCambianQuePasaConUnEvento"] },
  { id: "metricas-de-estado-tragadas", que: "el envoltorio por tenant no reenvia una metrica al sumidero del usuario",
    archivo: "TenantLabels.java", de: "        sink.stateWrite(contract, outcome);", a: "        ;", pruebas: ["MetricasBusIntegrationTest#lasSeriesDeEstadoYDeRpcLleganAlSumideroDelUsuario"] },
  { id: "firma-de-otro-servicio", que: "aceptar la firma de una clave que no es del servicio de `source`",
    archivo: "Signing.java", de: "if (!keyOwnsSource(keyId, event.source())) {", a: "if (false) {", pruebas: ["FirmaTenantIntegrationTest#enEstadoLaClaveDeOtroServicioEsPoisonYCuentaComoFirma"] },
  { id: "durable-de-otro-subject", que: "usar un durable cuyo filtro es otro subject",
    archivo: "FluxBus.java", de: "if (!filter.equals(eff)) {", a: "if (false) {", pruebas: ["FirmaTenantIntegrationTest#unDurableDeOtroSubjectSeRechazaSinTocarlo"] },
  { id: "tenant-sin-durable-propio", que: "un durable compartido por todos los tenants: se reparten los eventos",
    archivo: "FluxBus.java", de: ": Protocol.durableName(options.service, subject, tenantFilter);", a: ": Protocol.durableName(options.service, subject);", pruebas: ["FirmaTenantIntegrationTest#cadaTenantTieneSuDurableYNoPierdeNada"] },
  { id: "sin-ttl", que: "publicar `confidential`/`restricted` sin `Nats-TTL`",
    archivo: "FluxBus.java", de: "return seconds == 0 ? null : new Headers()", a: "return true ? null : new Headers()", pruebas: ["RetencionIntegrationTest"] },
  { id: "dlq-sin-secuencia", que: "un `Nats-Msg-Id` de DLQ sin la secuencia: el segundo fallo se descarta por duplicado",
    archivo: "Dlq.java", de: "return \"dlq-\" + id + \"-\" + consumer + \"-\" + streamSequence;", a: "return \"dlq-\" + id + \"-\" + consumer;", pruebas: ["DlqIntegrationTest#msgIdConLaSecuencia"] },
  { id: "pull-wip-solo-activo", que: "`WIP` solo al mensaje en curso: lo retenido se reentrega a otra copia",
    archivo: "PullLoop.java", de: "List<Message> held = new ArrayList<>(queue);", a: "List<Message> held = new ArrayList<>();", pruebas: ["EntregaIntegrationTest#elWipCubreTodoLoQueSeTieneEnLaMano"] },
  { id: "pull-lote-grande", que: "pedir 500 de golpe",
    archivo: "PullLoop.java", de: "return 1;\n        }", a: "return 500;\n        }", pruebas: ["EntregaIntegrationTest#alArrancarPideUnoYNoRetieneLoQueNoEstaProcesando"] },
  { id: "pull-reabre-sin-comprobar", que: "reabrir sin mirar la config: un durable recreado con otro filtro se consume",
    archivo: "PullLoop.java", de: "                verify.verify();\n", a: "", pruebas: ["EntregaIntegrationTest#unDurableRecreadoConOtroFiltroNoSeConsume"] },
  { id: "publish-sin-esperar-conexion", que: "entregar a jnats un mensaje sin conexión: lo envía al volver",
    archivo: "FluxBus.java", de: "subject, this::isConnected, () -> closing,", a: "subject, () -> true, () -> closing,", pruebas: ["PublicarIntegrationTest#sinConexionFallaYNoSePublicaDespues"] },
  { id: "publish-repite-con-otro-id", que: "repetir con otro `Nats-Msg-Id`: dos copias",
    archivo: "FluxBus.java", de: "PublishOptions.builder().messageId(messageId).build()), timeout),", a: "PublishOptions.builder().messageId(messageId + System.nanoTime()).build()), timeout),", pruebas: ["PublicarIntegrationTest#unAcusePerdidoSeResuelveRepitiendoElMismoId"] },
  { id: "close-sin-nak", que: "no devolver al parar lo pedido y sin empezar",
    archivo: "PullLoop.java", de: "                    m.nak();", a: "                    m.isJetStream();", pruebas: ["PararIntegrationTest#closeEsperaAlHandlerYDevuelveLoNoEmpezado"] },
  { id: "close-sin-drain", que: "cerrar la suscripción sin recoger lo que aún viajaba",
    archivo: "PullLoop.java", de: "dispatcher.drain(Duration.ofMillis(IN_FLIGHT_WAIT_MILLIS))", a: "java.util.concurrent.CompletableFuture.completedFuture(dispatcher.unsubscribe(inbox + \".*\"))", pruebas: ["PararIntegrationTest#loQueAunViajabaTambienSeDevuelve"] },
  { id: "estado-de-conexion-fijo", que: "`flux_connection_state` no cambia con la caída",
    archivo: "FluxListener.java", de: "onState.accept(MetricsSink.ConnectionState.RECONNECTING);", a: ";", pruebas: ["PararIntegrationTest#laCaidaYLaVueltaSeVenYCloseTerminaSinBroker"] },
  { id: "replica-sin-sufijo", que: "dos copias con réplica comparten durable",
    archivo: "StateEnvelope.java", de: "String copy = replica == null ? \"\" : \"__R\" + replica;", a: "String copy = \"\";", pruebas: ["ReplicaIntegrationTest#cadaCopiaRecibeTodasLasClaves"] },
  { id: "onsynced-sin-sondeo", que: "`onSynced` no llega si lo pendiente lo tenía otra copia",
    archivo: "FluxState.java", de: "w.sync.nothingPending();", a: ";", pruebas: ["ReplicaIntegrationTest#onSyncedLlegaAunqueLoPendienteLoTuvieraOtraCopia"] },
  { id: "lector-desactivado", que: "al leer, exigir el esquema exacto",
    archivo: "NetworkntValidator.java", de: "return failure(exact != null ? exact : reader(event.dataschema()), event, subject);", a: "return failure(exact, event, subject);", pruebas: ["ModoLectorIntegrationTest"] },
];

// ── ejecución ───────────────────────────────────────────────────────────────

const args = process.argv.slice(2);
if (args.includes("--list")) {
  for (const m of MUTANTES) console.log(`${m.id.padEnd(34)} ${m.que}`);
  process.exit(0);
}
const solo = args.includes("--only") ? args[args.indexOf("--only") + 1].split(",") : null;
const elegidos = MUTANTES.filter((m) => !solo || solo.some((s) => m.id.includes(s)));
if (elegidos.length === 0) {
  console.error("ningún mutante coincide con --only");
  process.exit(2);
}

function mvn(dir, pruebas, limite = LIMITE_S) {
  const a = ["-B", "-q", ...(process.env.MVN_OFFLINE ? ["-o"] : []), "test", `-Dtest=${pruebas.join(",")}`,
    "-Djunit.jupiter.execution.timeout.default=60s", "-DfailIfNoTests=true"];
  // `timeout` mata el GRUPO de procesos (mvn y el JVM de surefire): una librería que se cuelga no se deja interrumpir (jnats ignora
  // la interrupción del hilo de la prueba), y sin esto el script esperaría para siempre.
  const win = process.platform === "win32";
  const r = win
    ? spawnSync("mvn", a, { cwd: dir, encoding: "utf8", shell: true })
    : spawnSync("timeout", ["-k", "5", String(limite), "mvn", ...a], { cwd: dir, encoding: "utf8" });
  r.colgado = !win && r.status === 124;
  return r;
}

// Segundos por ejecución: lo que tarda una prueba de integración con carga, y el límite de una librería que se cuelga (`cuelga: true`).
const LIMITE_S = 600;
const LIMITE_CUELGUE_S = 150;

// Foto del código al ARRANCAR: cada mutante parte de ella y no de `src/` en vivo, así que se puede seguir editando mientras corre.
const BASE = join(COPIAS, "_base");
rmSync(COPIAS, { recursive: true, force: true });
mkdirSync(BASE, { recursive: true });
cpSync(join(SDK, "pom.xml"), join(BASE, "pom.xml"));
cpSync(join(SDK, "src"), join(BASE, "src"), { recursive: true });

function copia(id) {
  const dir = join(COPIAS, id);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  cpSync(join(BASE, "pom.xml"), join(dir, "pom.xml"));
  cpSync(join(BASE, "src"), join(dir, "src"), { recursive: true });
  return dir;
}

// Las pruebas se ejecutan SIN mutar primero: si no pasan, un «detectado» no demostraría nada.
const todas = [...new Set(elegidos.flatMap((m) => m.pruebas))];
console.log(`· control: ${todas.length} prueba(s) SIN mutar deben pasar`);
const dc = copia("_control");
const rc = mvn(dc, todas, 1500);
if (rc.status !== 0) {
  console.error(`✗ las pruebas fallan sin mutar; no demuestran nada:\n${(rc.stdout + rc.stderr).split("\n").filter((l) => !/Picked up|SLF4J/.test(l)).slice(0, 40).join("\n")}`);
  process.exit(2);
}
console.log("  ✓ pasan sin mutar\n");

let fallos = 0;
for (const m of elegidos) {
  const dir = copia(m.id);
  const ruta = join(dir, F, m.archivo);
  const texto = readFileSync(ruta, "utf8");
  const veces = texto.split(m.de).length - 1;
  if (veces !== 1) {
    console.error(`✗ ${m.id}: «${m.de.slice(0, 60)}…» aparece ${veces} veces en ${m.archivo} (debe ser 1): el mutante no se puede aplicar`);
    fallos++;
    continue;
  }
  writeFileSync(ruta, texto.replace(m.de, () => m.a));
  const r = mvn(dir, m.pruebas, m.cuelga ? LIMITE_CUELGUE_S : LIMITE_S);
  const salida = r.stdout + r.stderr;
  if (/COMPILATION ERROR/.test(salida)) {
    console.error(`✗ ${m.id}: el mutante no compila (no demuestra nada)`);
    fallos++;
  } else if (r.status !== 0 && /Tests run:.*(Failures: [1-9]|Errors: [1-9])/.test(salida)) {
    console.log(`✓ ${m.id.padEnd(34)} detectado por ${m.pruebas.join(", ")}`);
  } else if (m.cuelga && r.colgado) {
    // Una librería que se cuelga ante lo que esperar no arregla no falla una aserción: no termina. El síntoma ES el cuelgue
    // (JUnit interrumpe el hilo y jnats lo ignora), y `timeout` lo mata.
    console.log(`✓ ${m.id.padEnd(34)} detectado por ${m.pruebas.join(", ")} (no termina: se mata a los ${LIMITE_CUELGUE_S} s)`);
  } else if (r.status === 0) {
    console.error(`✗ ${m.id}: NO DETECTADO — ${m.que}. Las pruebas ${m.pruebas.join(", ")} pasan con el SDK estropeado`);
    fallos++;
  } else {
    console.error(`✗ ${m.id}: falló pero no por las pruebas (¿entorno?):\n${salida.split("\n").filter((l) => !/Picked up|SLF4J/.test(l)).slice(0, 15).join("\n")}`);
    fallos++;
  }
  rmSync(dir, { recursive: true, force: true });
}
rmSync(dc, { recursive: true, force: true });
console.log(fallos ? `\n✗ ${fallos} mutante(s) sin detectar` : `\n✓ ${elegidos.length} mutante(s) detectados`);
process.exit(fallos ? 1 : 0);
