<?php

declare(strict_types=1);

namespace Flux\Rpc;

use Flux\Classifier;
use Flux\ConnectOptions;
use Flux\Envelope;
use Flux\EnvelopeException;
use Flux\ErrorClass;
use Flux\EventContext;
use Flux\FluxError;
use Flux\FluxEvent;
use Flux\InvalidRpcCallException;
use Flux\Metrics\MetricsSink;
use Flux\Metrics\StateRpcMetrics;
use Flux\Nats\ConnectionException;
use Flux\Nats\NoRespondersException;
use Flux\Nats\RequestTimeoutException;
use Flux\PermanentError;
use Flux\PermissionDeniedException;
use Flux\PoisonError;
use Flux\Protocol;
use Flux\RetryableError;
use Flux\RpcInvalidReplyException;
use Flux\RpcMessageTooLargeException;
use Flux\RpcPermanentException;
use Flux\RpcRetryableException;
use Flux\RpcTimeoutException;
use Flux\RpcUnavailableException;
use Flux\Signing\Signer;
use Flux\Signing\VerificationMode;
use Flux\Signing\Verifier;
use Flux\StaleRequestException;
use Flux\Text;
use Flux\Time;
use Flux\Transport\SocketTransport;
use Flux\Validation\SchemaNotFoundError;
use Flux\Validation\SchemaValidationError;
use Flux\Validation\ValidationMode;
use Flux\Validation\Validator;

/**
 * Petición/respuesta — la capacidad `rpc` (specification/11-request-reply.md): `request` y `respond`.
 *
 *     $r = $bus->request('clientes.cliente.v1.calcular-descuento', ['clienteId' => 'cli-1', 'totalCents' => 9990], timeoutMs: 2000);
 *     $bus->respond('clientes.cliente.v1.calcular-descuento', fn (array $req, RpcContext $ctx): array => ['descuentoCents' => 500]);
 *     $bus->run();   // el worker atiende
 *
 * ## Qué sirve en un script PHP corriente y qué pide un worker
 *
 * - **`request` es una llamada síncrona puntual**: sirve en cualquier petición web o script. Abre (o reutiliza) la conexión, publica por core
 *   NATS con el inbox privado y espera lo primero que ocurra. Sin nadie escuchando, falla en milisegundos con `RPC_UNAVAILABLE`.
 * - **`respond` pide un proceso de larga vida** (un worker CLI, Swoole/RoadRunner…): PHP no tiene bucle de eventos que atienda en segundo
 *   plano. `respond()` REGISTRA la operación —se suscribe al subject exacto y comprueba que el broker lo permite— y la atiende
 *   `FluxBus::run()`. En hosting compartido, sin worker, el camino es el gateway (`gateway/`, 12-edge.md).
 *
 * ## Concurrencia y parada, adaptadas al modelo
 *
 * - **Un handler a la vez** (el límite de concurrencia es 1): el bucle de `run()` es serie. Lo que llega mientras un handler trabaja **espera
 *   en la cola local de la suscripción** (hasta `maxQueued`, 65 536; lo que no cabe se descarta y se dice: core NATS no tiene acuse y un
 *   responder sobrecargado no puede decir «ahora no», 11-request-reply.md §5.6 y §13). Para más paralelismo, más procesos: el grupo de cola
 *   es el servicio y NATS reparte entre ellos.
 * - **Parada ordenada** (§5.5): `run(shouldStop: …)` termina entre dos peticiones —la que está en curso se acaba—; después `close()` deja de
 *   escuchar cada operación con un drenaje (`UNSUB` + PING/PONG: las peticiones nuevas dan `no responders` al instante), atiende lo que ya
 *   había llegado a la cola local y cierra.
 */
final class RpcClient
{
    private const RETRY_PAUSE_MS = 50;
    /** Un margen breve tras dejar de escuchar: en un cluster el interés se propaga de forma asíncrona (A-70, 11-request-reply.md §5.5). */
    private const STOP_MARGIN_MS = 25;
    private const SOLO_BLANCOS_MAX = 1000;

    /** @var array<string,RpcResponderState> */
    private array $responders = [];
    private int $cursor = 0;

    public function __construct(
        private readonly ?SocketTransport $transport,
        private readonly ConnectOptions $options,
        private readonly string $source,
        private readonly MetricsSink $metrics,
        private readonly Classifier $classifier,
        private readonly ?Validator $validator,
        private readonly ?Signer $signer,
        private readonly ?Verifier $verifier,
    ) {
    }

    private function t(): SocketTransport
    {
        return $this->transport ?? throw new \LogicException(
            'petición/respuesta necesita el transporte por defecto (`SocketTransport`): `FluxBus::connect($opciones)` sin segundo argumento. '
            . 'Con `BasisNatsTransport` o `InMemoryTransport` no hay el buzón único ni el aviso de denegaciones por la conexión (A-220).'
        );
    }

    // ═════════════════════════════════════════════════════════════════════════════════════════════
    // Llamar
    // ═════════════════════════════════════════════════════════════════════════════════════════════

    /**
     * El algoritmo de 11-request-reply.md §4.1. Devuelve el `data` de la respuesta. Hace UN intento, salvo `$retries`.
     *
     * Todo lo que se puede comprobar sin red se comprueba ANTES, en este orden y el primero que falla gana: `RESERVED_DOMAIN` →
     * `INVALID_RPC_CALL` → `INVALID_DATACLASSIFICATION` → L3 (`INVALID_SCHEMA`) → construir el sobre UNA vez → tamaño
     * (`RPC_MESSAGE_TOO_LARGE`).
     *
     * @param array<string,mixed>|\stdClass $data Un objeto JSON. En PHP `[]` es el objeto vacío; una lista (`[1, 2]`) no es un objeto.
     * @param mixed $timeoutMs Un entero entre 1 y 25 000 (5 000 si es `null`). Cualquier otra cosa es `INVALID_RPC_CALL`: no se recorta.
     * @param string|null $tenantId Si no, el del evento en curso, el de `connect()` y, si no hay, `system`.
     * @param string|null $aggregateId La identidad del agregado (`cli-1`): va al atributo `subject` del sobre. **No** es el subject de NATS.
     * @param mixed $retries Reintentos ante `RPC_UNAVAILABLE` y `RPC_TIMEOUT` —solo esos—, 0 por defecto. Cada reintento reutiliza el MISMO `id`
     *        y los mismos bytes (`time` incluido).
     *
     * @return array<string,mixed>
     */
    public function request(
        string $operation,
        array|\stdClass $data,
        mixed $timeoutMs = null,
        ?string $tenantId = null,
        ?string $aggregateId = null,
        ?string $classification = null,
        mixed $retries = 0,
    ): array {
        $prep = $this->prepare($operation, $data, $timeoutMs, $tenantId, $aggregateId, $classification, $retries);
        $start = microtime(true);
        $attempt = 0;
        while (true) {
            $attempt++;
            try {
                $schemaWarned = $prep->schemaWarned;
                $out = $this->attempt($prep, $schemaWarned);
                $this->clientRequest($prep->operation, $schemaWarned ? 'invalid_schema' : 'ok');
                $this->duration($prep->operation, 'client', microtime(true) - $start);

                return $out;
            } catch (\Throwable $e) {
                // Solo `RPC_UNAVAILABLE` y `RPC_TIMEOUT` se reintentan, con el MISMO `id` y los mismos bytes.
                if ($attempt <= $prep->retries && ($e instanceof RpcUnavailableException || $e instanceof RpcTimeoutException)) {
                    if ($e instanceof RpcUnavailableException) {
                        usleep(self::RETRY_PAUSE_MS * $attempt * 1000);
                    }

                    continue;
                }
                $outcome = $this->clientOutcome($e);
                if ($outcome !== null) {
                    $this->clientRequest($prep->operation, $outcome);
                }
                $this->duration($prep->operation, 'client', microtime(true) - $start);

                throw $e;
            }
        }
    }

    /** Paso 0 de §4.1: validar y construir SIN red. */
    private function prepare(
        string $operation,
        array|\stdClass $data,
        mixed $timeoutMs,
        ?string $tenantId,
        ?string $aggregateId,
        ?string $classification,
        mixed $retries,
    ): RpcPrepared {
        // RESERVED_DOMAIN → INVALID_RPC_CALL (operación, timeoutMs, data objeto, y las opciones propias)
        $p = RpcEnvelope::parseOperation($operation);
        $timeout = RpcEnvelope::resolveTimeout($timeoutMs, $timeoutMs !== null);
        RpcEnvelope::assertObject($data, '`data`');
        if (!is_int($retries) || $retries < 0) {
            throw new InvalidRpcCallException('`retries` debe ser un entero ≥ 0 (0 por defecto: `request` hace UN intento).');
        }
        if ($aggregateId === '') {
            throw new InvalidRpcCallException('`aggregateId` debe ser un texto no vacío: la identidad del agregado (`cli-1`).');
        }
        if ($tenantId === '') {
            throw new InvalidRpcCallException('`tenantId` debe ser un texto no vacío.');
        }
        // INVALID_DATACLASSIFICATION
        $classification = RpcEnvelope::assertClassification($classification ?? $this->options->classification);

        $id = Protocol::uuid7();
        $inherited = EventContext::current();
        $event = RpcEnvelope::buildRequest(
            operation: $p->operation,
            // El contexto heredado gana sobre el default de conexión (09-multitenancy.md §5): una llamada hecha dentro de un handler
            // continúa la cadena. Un estado exige un tenant explícito; la petición, no: como los eventos, cae en `system`.
            tenantId: $tenantId ?? $inherited?->tenantid ?? $this->options->tenantId ?? 'system',
            id: $id,
            source: $this->source,
            time: Envelope::now(),
            correlationid: $inherited?->correlationid ?? $id,
            producerversion: $this->options->version,
            classification: $classification,
            data: $data,
            aggregateId: $aggregateId,
            causationid: $inherited?->causationid,
            dataschema: $this->schemaFor($p->operation, 'request'),
            traceparent: $inherited?->traceparent ?? EventContext::activeTraceparent(),
            tracestate: $inherited?->tracestate,
        );

        // L3: la petición contra su esquema, ANTES de abrir nada: reporta TODAS las rutas y ningún valor.
        $schemaWarned = false;
        if ($this->validator !== null) {
            $fallo = $this->validator->check($event, $p->operation);
            if ($fallo !== null) {
                if ($this->validator->isStrict()) {
                    $this->clientRequest($p->operation, 'invalid_schema');

                    throw $this->asRpcSchemaError($fallo, 'petición', $p->operation);
                }
                $this->validator->validate($event, $p->operation); // `warn`: lo registra la propia validación, y se sigue
                $schemaWarned = true;
            }
        }

        // El sobre se construye UNA vez: `id`, `time` y bytes son los mismos en todos los intentos.
        try {
            $bytes = $this->encode($event, 'petición', $p->operation);
        } catch (RpcMessageTooLargeException $e) {
            $this->clientRequest($p->operation, 'permanent');

            throw $e;
        }

        return new RpcPrepared($p->operation, 'rpc.' . $p->operation, $bytes, $event, $this->schemaFor($p->operation, 'reply'), $timeout, $retries, $schemaWarned);
    }

    /**
     * Un intento: publica por core NATS con el inbox privado y espera, lo primero que ocurra: `no responders` → `RPC_UNAVAILABLE`; un
     * `-ERR Permissions Violation` → `PERMISSION_DENIED`; una respuesta → se comprueba; el timeout → `RPC_TIMEOUT`.
     *
     * @return array<string,mixed>
     */
    private function attempt(RpcPrepared $p, bool &$schemaWarned): array
    {
        // La conexión compite el `-ERR` con la respuesta (`Connection::awaitReply`): una denegación llega en milisegundos y no se ve como un
        // `RPC_TIMEOUT` (RETRYABLE) que el handler que llama reintentaría 51 minutos para algo que nunca va a funcionar (§7.1).
        try {
            $reply = $this->t()->connection()->request($p->subject, $p->bytes, $p->timeoutMs);
        } catch (NoRespondersException $e) {
            throw new RpcUnavailableException($p->operation, $e);
        } catch (RequestTimeoutException $e) {
            throw new RpcTimeoutException($p->operation, $p->timeoutMs, $e);
        } catch (PermissionDeniedException $e) {
            throw new PermissionDeniedException($e->service, $e->operation, $e->subject, $this->callerHint($e->operation, $p->subject), $e);
        }

        // 3. ¿Es la respuesta a ESTA petición? (§4.3) Si no, `RPC_INVALID_REPLY`.
        ['event' => $event, 'isError' => $isError] = $this->checkReply($p, $reply->payload);

        // Con la firma en `require`: verificar. Es un fallo PERMANENT: reintentar da lo mismo.
        try {
            $this->verifier?->check($event); // `warn` registra el fallo y sigue (la propia verificación lo escribe); `require` lanza
        } catch (PoisonError|EnvelopeException $e) {
            $code = $e instanceof PoisonError ? ($e->errorCode ?? 'INVALID_SIGNATURE') : 'INVALID_SIGNATURE';

            throw new RpcPermanentException(
                $p->operation,
                $code,
                "la respuesta a \"{$p->operation}\" no pasó la verificación de su firma ({$code}): {$e->getMessage()}. "
                . 'Con la firma en `require`, quien llama verifica la respuesta y los errores (11-request-reply.md §7.4).',
                $e,
            );
        }

        // 4. Un error: RetryableError o PermanentError según su `class`, con su `code`.
        if ($isError) {
            /** @var array{class:string,code:string,message:string,retryAfterMs?:int} $d */
            $d = $event->data;

            throw $d['class'] === 'retryable'
                ? new RpcRetryableException($p->operation, $d['code'], $d['message'], isset($d['retryAfterMs']) ? (float) $d['retryAfterMs'] : null)
                : new RpcPermanentException($p->operation, $d['code'], $d['message']);
        }

        // 5. Una respuesta: con L3, `data` contra el esquema de la respuesta; se devuelve el `data`.
        if ($this->validator !== null) {
            // El esquema que declara la respuesta, si es de esta operación: quien responde puede ir un MINOR por delante
            // (05-compatibility.md §2). Si declara otra cosa, el que se espera.
            $declared = Validator::sameFamily($event->dataschema, $p->replyUri) ? $event->dataschema : $p->replyUri;
            $fallo = $this->validator->checkData($declared, $event->data, $p->operation, reading: true);
            if ($fallo !== null) {
                if ($this->validator->isStrict()) {
                    throw $this->asRpcSchemaError($fallo, 'respuesta', $p->operation);
                }
                $this->options->logger?->warning('[flux] ' . $fallo->getMessage());
                $schemaWarned = true;
            }
        }

        return $event->data;
    }

    /**
     * Las cinco comprobaciones de §4.3. Cualquiera que falle es `RPC_INVALID_REPLY`.
     *
     * @return array{event:FluxEvent,isError:bool}
     */
    private function checkReply(RpcPrepared $p, string $bytes): array
    {
        $invalid = fn (string $why, ?\Throwable $cause = null): RpcInvalidReplyException => new RpcInvalidReplyException(
            $p->operation,
            $why,
            self::looksLikeStreamAck($bytes),
            $cause,
        );

        // 1. Es un CloudEvent válido (parsea, con las cuatro extensiones y los tipos exactos).
        try {
            $event = Envelope::parse($bytes);
        } catch (\Throwable $e) {
            $code = $e instanceof FluxError ? ($e->errorCode ?? 'POISON') : 'POISON';

            throw $invalid("no es un CloudEvent válido de flux ({$code})", $e);
        }
        // 2. Su `type` es el de la respuesta de esa operación, o el del error.
        $expected = RpcEnvelope::replyType($p->operation);
        if ($event->type !== $expected && $event->type !== RpcEnvelope::ERROR_TYPE) {
            throw $invalid('su `type` es ' . self::quote(Text::truncateCodePoints($event->type, 100)) . ' y se esperaba ' . self::quote($expected) . ' o ' . self::quote(RpcEnvelope::ERROR_TYPE));
        }
        // 3. Su `causationid` es el `id` de la petición.
        if ($event->causationid !== $p->event->id) {
            throw $invalid(
                "su `causationid` no es el `id` de la petición ({$p->event->id}): "
                . ($event->causationid !== null ? self::quote(Text::truncateCodePoints($event->causationid, 80)) : 'no lo trae')
            );
        }
        // 4. Su `correlationid` y su `tenantid` son los de la petición. EXCEPCIÓN ÚNICA (§4.3.4): el error de una petición que quien responde no
        // pudo leer (§5.2) no tiene nada que heredar y lleva `correlationid` propio y `tenantid: system`; a quien llama le basta la comprobación 3
        // (su `causationid` es el `id` de la petición, que solo él conoce) para atribuirlo y ver el código del sobre.
        $isError = $event->type === RpcEnvelope::ERROR_TYPE;
        if (!self::isErrorOfAnUnreadableRequest($event, $isError)) {
            if ($event->correlationid !== $p->event->correlationid) {
                throw $invalid('su `correlationid` no es el de la petición: una respuesta hereda el de la petición');
            }
            if ($event->tenantid !== $p->event->tenantid) {
                throw $invalid('su `tenantid` no es el de la petición: una respuesta hereda el de la petición, sin modificar');
            }
        }
        // 5. Si es un error, su `data` cumple el esquema del error.
        if ($isError) {
            $problem = RpcEnvelope::errorDataProblem($event->data);
            if ($problem !== null) {
                throw $invalid("el error no cumple su esquema ({$problem})");
            }
        }

        return ['event' => $event, 'isError' => $isError];
    }

    /**
     * ¿Es el error que contesta quien responde a una petición que **no pudo leer** (§5.2)? Sin sobre no hay `correlationid` ni `tenantid` que
     * heredar: el error lleva `correlationid` igual a **su propio `id`** y `tenantid: system`. La forma es estrecha a propósito.
     */
    public static function isErrorOfAnUnreadableRequest(FluxEvent $event, bool $isError): bool
    {
        return $isError && $event->tenantid === 'system' && $event->correlationid === $event->id;
    }

    private function callerHint(string $operation, string $subject): string
    {
        return $operation === 'publish'
            ? "Quien llama necesita permiso de PUBLICACIÓN sobre el subject EXACTO de cada operación concedida (`{$subject}`; nunca `rpc.>` ni "
                . '`rpc.<dominio>.>`): es la clave `calls` del manifiesto de `gen-acl.mjs`. Sin él la petición se descarta y, con una librería que no '
                . 'entrega la denegación, solo se vería un timeout (11-request-reply.md §7.1).'
            : "Quien llama necesita permiso de SUSCRIPCIÓN sobre su inbox privado `_INBOX.{$this->options->service}.>`: por ahí llegan las "
                . 'respuestas, y sin él ninguna puede llegar (11-request-reply.md §7.3, 06-security.md §3.3).';
    }

    private function asRpcSchemaError(SchemaValidationError|SchemaNotFoundError $e, string $side, string $operation): SchemaValidationError|SchemaNotFoundError
    {
        return $e instanceof SchemaValidationError ? new RpcSchemaException($side, $operation, $e->dataschema, $e->errors) : $e;
    }

    private function clientOutcome(\Throwable $e): ?string
    {
        return match (true) {
            $e instanceof RpcUnavailableException => 'unavailable',
            $e instanceof RpcTimeoutException => 'timeout',
            $e instanceof RpcInvalidReplyException => 'invalid_reply',
            $e instanceof SchemaValidationError, $e instanceof SchemaNotFoundError => 'invalid_schema',
            $e instanceof RpcRetryableException => 'retryable',
            // `permanent`: un error permanente del que responde, `PERMISSION_DENIED`, `STALE_REQUEST`, `RPC_MESSAGE_TOO_LARGE` y un fallo de firma.
            $e instanceof RpcPermanentException, $e instanceof PermissionDeniedException, $e instanceof RpcMessageTooLargeException => 'permanent',
            // un fallo de transporte lo cuenta la conexión; INVALID_RPC_CALL no se cuenta: es de programación
            default => null,
        };
    }

    // ═════════════════════════════════════════════════════════════════════════════════════════════
    // Responder
    // ═════════════════════════════════════════════════════════════════════════════════════════════

    /**
     * Atiende una operación: **una suscripción al subject EXACTO** (`rpc.<operación>`, nunca `rpc.<dominio>.>`: con el comodín, una operación
     * que el servicio no atiende recibe interés y quien llama espera su timeout en vez de `no responders`, A-64) con el **nombre del servicio
     * como grupo de cola**: dos instancias se reparten las peticiones (A-58).
     *
     * Un dueño sin permiso de suscripción parece un servicio CAÍDO (`no responders`, A-73): `respond()` **falla** con `PERMISSION_DENIED`,
     * nombrando el subject, en vez de arrancar mudo.
     *
     * Solo REGISTRA: la atiende `FluxBus::run()` (11-request-reply.md, «Qué sirve en un script corriente»).
     *
     * @param callable(array<string,mixed>,RpcContext):array<string,mixed> $handler Lanzar `PermanentError` / `RetryableError` responde un error.
     */
    public function respond(string $operation, callable $handler, ?string $classification = null): Responder
    {
        $p = RpcEnvelope::parseOperation($operation);
        if ($classification !== null) {
            RpcEnvelope::assertClassification($classification);
        }
        if (isset($this->responders[$p->operation])) {
            throw new InvalidRpcCallException(
                "ya hay un `respond()` de \"{$p->operation}\" en este servicio. Dos suscripciones del mismo grupo de cola en una conexión se "
                . 'repartirían las peticiones entre dos handlers: registra la operación una vez, o llama a `stop()` del responder anterior.'
            );
        }
        $requestUri = $this->schemaFor($p->operation, 'request');
        $replyUri = $this->schemaFor($p->operation, 'reply');
        // En modo estricto una operación sin esquema es un fallo de configuración: se dice al arrancar, no en cada petición.
        if ($this->validator?->isStrict() === true) {
            $bundle = $this->options->validation?->bundle;
            foreach ([[$requestUri, 'petición'], [$replyUri, 'respuesta']] as [$uri, $side]) {
                if ($bundle === null || $bundle->schemaFor($uri) === null) {
                    throw new SchemaNotFoundError("{$p->operation} ({$side})", $uri);
                }
            }
        }

        $conn = $this->t()->connection();
        $subject = 'rpc.' . $p->operation;
        $mark = $conn->denialMark();
        $sid = $conn->subscribe($subject, $this->options->service);
        try {
            // Una suscripción denegada NO falla al suscribirse: el `-ERR` llega por la conexión (A-8f, A-73). El PING/PONG es ordenado: el `-ERR`
            // llega antes que el PONG.
            $conn->flush($this->options->connectTimeoutMs);
        } catch (\Throwable $e) {
            $conn->unsubscribe($sid);

            throw $e;
        }
        $denied = $conn->denialSince($mark, 'subscribe', $subject);
        if ($denied !== null) {
            $conn->unsubscribe($sid);

            throw new PermissionDeniedException(
                $this->options->service,
                'subscribe',
                $denied->subject,
                'El dueño de un dominio necesita permiso de SUSCRIPCIÓN sobre `rpc.<dominio>.>` (es la clave `owns` del manifiesto de `gen-acl.mjs`; el '
                . 'SDK se suscribe al subject exacto de cada operación, pero lo que se CONCEDE no es lo que se USA). Sin él la operación parecería un '
                . 'servicio caído —quien llama vería `RPC_UNAVAILABLE`— y por eso `respond()` falla al arrancar y no arranca mudo (11-request-reply.md §7.1, A-73).',
            );
        }

        $handle = new Responder($p->operation, $subject, function (float $timeout) use ($p): void {
            $this->stopOne($p->operation, $timeout);
        });
        $this->responders[$p->operation] = new RpcResponderState(
            $p->operation,
            $subject,
            \Closure::fromCallable($handler),
            $classification,
            $requestUri,
            $replyUri,
            $sid,
            $handle,
        );

        return $handle;
    }

    /** ¿Hay alguna operación atendida? */
    public function hasActiveResponders(): bool
    {
        return $this->responders !== [];
    }

    /**
     * Atiende UNA petición, si hay (la ya llegada a la cola local, o la que llegue en `$sliceMs`), y devuelve cuántas atendió (0 o 1). Lo llama
     * `FluxBus::run()`. Atender una a una —y no todas las que haya— deja que la señal de parada se mire entre dos peticiones.
     */
    public function poll(int $sliceMs): int
    {
        if ($this->responders === []) {
            return 0;
        }
        $conn = $this->t()->connection();
        $deadline = microtime(true) + $sliceMs / 1000;
        while (true) {
            // Caída: se reconecta (las suscripciones vuelven solas). Solo cerrada a propósito no hay vuelta.
            if (!$conn->isConnected() && !$conn->await($sliceMs)) {
                if ($conn->isClosed()) {
                    throw new ConnectionException('la conexión con el broker se cerró: las operaciones dejaron de atenderse');
                }

                return 0;
            }
            $next = $this->nextQueued();
            if ($next !== null) {
                [$state, $message] = $next;
                $this->serve($state, $message);

                return 1;
            }
            if (microtime(true) >= $deadline) {
                $this->reportDenials();

                return 0;
            }
            $conn->pump(max(1, (int) (($deadline - microtime(true)) * 1000)));
        }
    }

    /** @return array{0:RpcResponderState,1:\Flux\Nats\Message}|null */
    private function nextQueued(): ?array
    {
        $states = array_values($this->responders);
        $n = count($states);
        $conn = $this->t()->connection();
        for ($i = 0; $i < $n; $i++) {
            $state = $states[($this->cursor + $i) % $n];
            $m = $conn->nextMessage($state->sid, 0);
            if ($m !== null) {
                $this->cursor = ($this->cursor + $i + 1) % $n;

                return [$state, $m];
            }
        }

        return null;
    }

    /** Un mensaje de la suscripción. NUNCA lanza: lo que falle aquí va al log, y el bucle sigue. */
    private function serve(RpcResponderState $r, \Flux\Nats\Message $m): void
    {
        $start = microtime(true);
        $outcome = null;
        try {
            $outcome = $this->handle($r, $m);
        } catch (\Throwable $e) {
            $this->options->logger?->error(
                "[flux] fallo inesperado atendiendo \"{$r->operation}\": {$e->getMessage()}. Quien llamó verá un timeout."
            );
        }
        if ($outcome !== null) {
            $this->serverRequest($r->operation, $outcome);
            $this->duration($r->operation, 'server', microtime(true) - $start);
        }
        $this->reportDenials();
    }

    /** Los pasos de §5.1. Devuelve el `outcome` de la petición. */
    private function handle(RpcResponderState $r, \Flux\Nats\Message $m): string
    {
        $op = $r->operation;
        $reply = $m->reply;

        // 2. Sin subject de respuesta no se atiende: nadie espera el resultado de una orden (`nats pub` a mano).
        if ($reply === null || $reply === '') {
            $this->poison(
                $op,
                new PoisonError('la petición no trae subject de respuesta', 'NO_REPLY_SUBJECT'),
                "llegó una petición a \"{$op}\" SIN subject de respuesta (¿un `nats pub` a mano?): no se atiende, porque nadie espera el "
                . 'resultado de una orden y ejecutarla a ciegas la aplicaría sin que nadie lo sepa (11-request-reply.md §5.1).',
            );

            return 'poison';
        }

        // 3. Interpretar el sobre. Falla → un error `permanent` con el código del sobre. Sin sobre no hay nada que heredar.
        try {
            $event = Envelope::parse($m->payload);
        } catch (\Throwable $e) {
            $code = $e instanceof FluxError ? ($e->errorCode ?? 'MALFORMED_JSON') : 'MALFORMED_JSON';
            $this->poison(
                $op,
                $e instanceof PoisonError ? $e : new PoisonError($e->getMessage(), $code, $e),
                "una petición a \"{$op}\" no es un CloudEvent válido ({$code}): se contesta con un error permanent.",
            );
            $this->sendError($reply, $r, null, self::legibleId($m->payload), [
                'class' => 'permanent',
                'code' => $code,
                'message' => "la petición no es un CloudEvent válido de flux ({$code}): se espera JSON con specversion, id, source, type, time, "
                    . 'datacontenttype, dataschema y data, más las cuatro extensiones obligatorias (correlationid, tenantid, producerversion, '
                    . 'dataclassification) con tipos exactos (01-envelope.md §3.1)',
            ]);

            return 'poison';
        }

        // 4. `type` = el de la petición de ESTA operación.
        $type = RpcEnvelope::requestType($op);
        if ($event->type !== $type) {
            $shown = self::quote(Text::truncateCodePoints($event->type, 100));
            $this->poison(
                $op,
                new PoisonError("type inesperado en una petición a \"{$op}\"", 'INVALID_RPC_CALL'),
                "una petición a \"{$op}\" trae `type` {$shown} y se esperaba " . self::quote($type) . ': se contesta con INVALID_RPC_CALL.',
            );
            $this->sendError($reply, $r, $event, null, [
                'class' => 'permanent',
                'code' => 'INVALID_RPC_CALL',
                'message' => "la petición llegó al subject de \"{$op}\" con `type` {$shown}, y el de la petición de esta operación es "
                    . self::quote($type) . '. Quien llama debe construirla con el SDK (11-request-reply.md §5.2)',
            ]);

            return 'poison';
        }

        // 5. Con la firma en `require`: verificar, y la ventana de 300 s.
        try {
            $this->verifier?->check($event); // `warn` registra el fallo y sigue; `require` lanza
        } catch (\Throwable $e) {
            $code = $e instanceof FluxError ? ($e->errorCode ?? 'INVALID_SIGNATURE') : 'INVALID_SIGNATURE';
            $this->options->logger?->error("[flux] la petición a \"{$op}\" ({$event->id}) no pasó la verificación de su firma ({$code}).");
            $this->sendError($reply, $r, $event, null, [
                'class' => 'permanent',
                'code' => $code,
                'message' => "la petición a \"{$op}\" no pasó la verificación de su firma ({$code}): con la firma en `require`, quien responde "
                    . 'exige una petición firmada con una clave que conozca (07-signing.md §7)',
            ]);

            return 'invalid_signature';
        }
        if ($this->options->signing?->verify === VerificationMode::Require) {
            $nowMs = Time::nowMs();
            $t = Time::toEpochMs($event->time);
            if ($t === null || abs($nowMs - $t) > RpcEnvelope::STALE_WINDOW_SECONDS * 1000) {
                $e = new StaleRequestException($event->time, RpcEnvelope::STALE_WINDOW_SECONDS, Envelope::now());
                $this->options->logger?->error("[flux] STALE_REQUEST en \"{$op}\" ({$event->id}): `time` fuera de la ventana de " . RpcEnvelope::STALE_WINDOW_SECONDS . ' s.');
                $this->sendError($reply, $r, $event, null, ['class' => 'permanent', 'code' => 'STALE_REQUEST', 'message' => $e->getMessage()]);

                return 'stale_request';
            }
        }

        // 6. Con L3: `data` contra el esquema de la petición. Falla → error `permanent` INVALID_SCHEMA con TODAS las rutas.
        $v = $this->validator;
        $schemaWarned = false;
        if ($v !== null) {
            $fallo = $v->checkData($r->requestUri, $event->data, $op);
            if ($fallo !== null) {
                if ($v->isStrict()) {
                    $msg = $fallo instanceof SchemaValidationError
                        ? "la petición no cumple {$fallo->dataschema}: " . implode(', ', $fallo->errors)
                        : "no hay esquema de la petición de \"{$op}\" ({$r->requestUri}) en el bundle de quien responde";
                    $this->sendError($reply, $r, $event, null, ['class' => 'permanent', 'code' => $fallo->errorCode ?? 'INVALID_SCHEMA', 'message' => $msg]);

                    return 'invalid_schema';
                }
                // `warn`: queda en el log y en la métrica, y el handler SE EJECUTA.
                $this->options->logger?->warning('[flux] ' . $fallo->getMessage());
                $schemaWarned = true;
            }
        }

        // 7. Invocar el handler con (data, ctx). Una llamada hecha desde él continúa la cadena.
        $ctx = new RpcContext($op, $event, $event->id, $event->correlationid, $event->tenantid, $event->subject, $event->time);
        try {
            $result = EventContext::run(EventContext::fromEvent($event), fn () => ($r->handler)($event->data, $ctx));
        } catch (\Throwable $e) {
            $err = $this->errorOf($op, $event, $e);
            $this->sendError($reply, $r, $event, null, $err);

            return $err['class'];
        }

        // 8. Su resultado es un objeto. Con L3: contra el esquema de la respuesta.
        if (!(is_array($result) && ($result === [] || !array_is_list($result))) && !($result instanceof \stdClass)) {
            $what = $result === null ? 'null' : (is_array($result) ? 'un array' : get_debug_type($result));
            $this->sendError($reply, $r, $event, null, [
                'class' => 'permanent',
                'code' => 'INVALID_SCHEMA',
                'message' => "la respuesta no es un objeto: el handler de \"{$op}\" devolvió {$what}. El fallo es de quien responde: la respuesta es un "
                    . 'objeto JSON en la raíz (01-envelope.md §4)',
            ]);

            return 'invalid_schema';
        }
        $responseData = $result instanceof \stdClass ? get_object_vars($result) : $result;
        if ($v !== null) {
            $fallo = $v->checkData($r->replyUri, $responseData, $op);
            if ($fallo !== null) {
                if ($v->isStrict()) {
                    $msg = $fallo instanceof SchemaValidationError
                        ? "la respuesta no cumple {$fallo->dataschema}: " . implode(', ', $fallo->errors) . '. El fallo es de quien responde, no de quien llama'
                        : "no hay esquema de la respuesta de \"{$op}\" ({$r->replyUri}) en el bundle de quien responde";
                    $this->sendError($reply, $r, $event, null, ['class' => 'permanent', 'code' => $fallo->errorCode ?? 'INVALID_SCHEMA', 'message' => $msg]);

                    return 'invalid_schema';
                }
                $this->options->logger?->warning('[flux] ' . $fallo->getMessage());
                $schemaWarned = true;
            }
        }

        // 9. Construir la respuesta (§3.2), firmarla si procede, comprobar el tamaño y publicarla al `reply` de la petición.
        $response = RpcEnvelope::buildReply(
            request: RpcRequestRef::fromEvent($op, $event),
            id: Protocol::uuid7(),
            source: $this->source,
            time: Envelope::now(),
            producerversion: $this->options->version,
            classification: $r->classification ?? $this->options->classification,
            data: $responseData,
            dataschema: $r->replyUri,
            traceparent: EventContext::activeTraceparent() ?? $event->traceparent,
        );
        try {
            $bytes = $this->encode($response, 'respuesta', $op);
        } catch (RpcMessageTooLargeException $e) {
            // Si la respuesta no cabe, la librería lanza EN QUIEN RESPONDE y quien llama solo ve un timeout (A-65): se contesta con un error.
            $this->options->logger?->error("[flux] la respuesta de \"{$op}\" a la petición {$event->id} no cabe: {$e->getMessage()}");
            $this->sendError($reply, $r, $event, null, ['class' => 'permanent', 'code' => 'RPC_MESSAGE_TOO_LARGE', 'message' => $e->getMessage()]);

            return 'permanent';
        }
        $this->publishReply($reply, $bytes, $op);

        return $schemaWarned ? 'invalid_schema' : 'ok';
    }

    /**
     * Un error del handler → el `data` de `com.flux.rpc.error.v1` (§5.3):
     *   · `RetryableError` / `PermanentError` → su clase, SU `code` y SU mensaje (la aplicación los eligió);
     *   · uno que el clasificador RECONOCE (un 503, `ECONNRESET`) → su clase y el código del clasificador, con un mensaje GENÉRICO;
     *   · uno DESCONOCIDO → `permanent`, `UNKNOWN`, «error interno del servicio». Su texto va al log, con el `id` de la petición.
     * `poison` no viaja.
     *
     * @return array{class:string,code:string,message:string,retryAfterMs?:int}
     */
    private function errorOf(string $op, FluxEvent $event, \Throwable $e): array
    {
        $validCode = static fn (mixed $c): bool => is_string($c) && strlen($c) <= RpcEnvelope::ERROR_CODE_MAX && preg_match(RpcEnvelope::ERROR_CODE_PATTERN, $c) === 1;
        $message = static fn (string $m, string $default): string => Text::truncateCodePoints(Text::isBlank($m) ? $default : $m, RpcEnvelope::ERROR_MESSAGE_MAX);
        $reserved = in_array($event->dataclassification, ['confidential', 'restricted'], true);

        if ($e instanceof RetryableError || $e instanceof PermanentError || $e instanceof PoisonError) {
            $class = $e instanceof RetryableError ? 'retryable' : 'permanent';
            // §5.3: sin código propio, `RETRYABLE` o `PERMANENT`. Un `PoisonError` es `permanent` (`poison` no viaja): su código por defecto es el
            // de la clase con la que viaja, no el de la clase que no viaja.
            $default = $class === 'retryable' ? 'RETRYABLE' : 'PERMANENT';
            $given = $e->errorCode;
            $code = $default;
            if ($given !== null) {
                if ($validCode($given)) {
                    $code = $given;
                } else {
                    $this->options->logger?->warning(
                        "[flux] el handler de \"{$op}\" lanzó un error con el código " . json_encode(Text::truncateCodePoints($given, 70), JSON_UNESCAPED_UNICODE)
                        . ', que no cumple ^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$ (04-errors.md §7): se responde con ' . "{$default}. Petición {$event->id}."
                    );
                }
            }
            $out = ['class' => $class, 'code' => $code, 'message' => $message($e->getMessage(), 'el servicio rechazó la petición')];
            if ($e instanceof RetryableError && $e->retryAfterMs !== null && $e->retryAfterMs >= 0 && floor($e->retryAfterMs) === (float) $e->retryAfterMs) {
                $out['retryAfterMs'] = (int) $e->retryAfterMs;
            }

            return $out;
        }

        [$c, $recognized] = $this->classifier->classifyRecognized($e);
        if ($recognized) {
            $class = $c->errorClass === ErrorClass::Retryable ? 'retryable' : 'permanent';
            $this->options->logger?->error(
                "[flux] el handler de \"{$op}\" falló con {$c->code} ({$class}) en la petición {$event->id}" . ($reserved ? '' : ": {$e->getMessage()}")
            );
            $out = [
                'class' => $class,
                'code' => $validCode($c->code) ? $c->code : ($class === 'retryable' ? 'RETRYABLE' : 'PERMANENT'),
                'message' => $class === 'retryable' ? 'dependencia no disponible' : 'una dependencia rechazó la operación',
            ];
            if ($class === 'retryable' && $c->retryAfterMs !== null && $c->retryAfterMs >= 0 && floor($c->retryAfterMs) === $c->retryAfterMs) {
                $out['retryAfterMs'] = (int) $c->retryAfterMs;
            }

            return $out;
        }

        // DESCONOCIDO. La política configurable de 04-errors.md §2.1 se aplica así: `permanent` y `retryable-bounded` dan `permanent`;
        // `retryable` da `retryable`. El texto de la excepción puede llevar valores de `data`, rutas del servidor o datos personales.
        $class = $c->errorClass === ErrorClass::Retryable && $c->maxAttempts === null ? 'retryable' : 'permanent';
        $this->options->logger?->error(
            "[flux] el handler de \"{$op}\" lanzó un error sin clasificar en la petición {$event->id}: "
            . ($reserved ? $e::class : $e::class . ': ' . $e->getMessage())
            . ($reserved ? ' (el mensaje se omite: la petición es confidential o restricted)' : '')
            . ". Quien llamó recibió `{$class}` UNKNOWN con un mensaje genérico."
        );

        return ['class' => $class, 'code' => 'UNKNOWN', 'message' => 'error interno del servicio'];
    }

    /**
     * Contesta con un error `com.flux.rpc.error.v1`, **siempre**: callar dejaría a quien llama esperando su timeout para un fallo que no se arregla
     * esperando (§5.2). `$request` es el sobre de la petición, o `null` si no se pudo leer: entonces no hay `correlationid` ni `tenantid` que heredar,
     * y el error lleva `correlationid` = su propio `id`, `tenantid` = `system` y `causationid` = el `id` de la petición solo si es una cadena válida.
     *
     * @param array{class:string,code:string,message:string,retryAfterMs?:int} $error
     */
    private function sendError(string $replySubject, RpcResponderState $r, ?FluxEvent $request, ?string $requestId, array $error): void
    {
        $op = $r->operation;
        $id = Protocol::uuid7();
        $error['message'] = Text::truncateCodePoints(Text::isBlank($error['message']) ? 'el servicio rechazó la petición' : $error['message'], RpcEnvelope::ERROR_MESSAGE_MAX);
        // Sin sobre que leer no hay nada que heredar (§5.2): `correlationid` propio, `system`, y el `id` de la petición solo si es válido.
        $ref = $request !== null
            ? RpcRequestRef::fromEvent($op, $request)
            : new RpcRequestRef($op, $requestId ?? $id, $id, 'system');
        $event = RpcEnvelope::buildError(
            request: $ref,
            id: $id,
            source: $this->source,
            time: Envelope::now(),
            producerversion: $this->options->version,
            error: $error,
            traceparent: $request !== null ? (EventContext::activeTraceparent() ?? $request->traceparent) : null,
        );
        if ($request === null && $requestId === null) {
            // Sin `id` legible no hay `causationid` que citar.
            $event = new FluxEvent(
                id: $event->id, source: $event->source, type: $event->type, time: $event->time, dataschema: $event->dataschema,
                correlationid: $event->correlationid, tenantid: $event->tenantid, producerversion: $event->producerversion,
                dataclassification: $event->dataclassification, data: $event->data, subject: $event->subject, causationid: null,
                partitionkey: $event->partitionkey, traceparent: $event->traceparent,
            );
        }
        try {
            $bytes = $this->encode($event, 'respuesta', $op);
        } catch (\Throwable $e) {
            $this->options->logger?->error("[flux] no se pudo contestar con un error a \"{$op}\": {$e->getMessage()}");

            return;
        }
        $this->publishReply($replySubject, $bytes, $op);
    }

    private function publishReply(string $replySubject, string $bytes, string $op): void
    {
        try {
            $this->t()->connection()->publish($replySubject, $bytes);
        } catch (\Throwable $e) {
            // La conexión se cerró (o se está drenando) con la petición en la mano: quien llamó verá un timeout.
            $this->options->logger?->error("[flux] no se pudo publicar la respuesta de \"{$op}\": {$e->getMessage()}. Quien llamó verá un timeout.");
        }
    }

    private function poison(string $op, PoisonError $error, string $log): void
    {
        $this->options->logger?->error("[flux] POISON en \"{$op}\": {$log}");
        if ($this->options->onPoison !== null) {
            try {
                // `raw` va vacío a propósito: una petición PUEDE llevar datos personales (11-request-reply.md §3.6).
                ($this->options->onPoison)("rpc.{$op}", $error, '');
            } catch (\Throwable $e) {
                $this->options->logger?->warning('[flux] el callback onPoison lanzó: ' . $e->getMessage());
            }
        }
    }

    /**
     * El `id` de un mensaje que no se pudo leer como CloudEvent, **solo si es una cadena válida** (§5.2): no vacía, de 128 caracteres como
     * máximo (puntos de código) y sin caracteres de control. Es lo que el error cita como `causationid`.
     */
    private static function legibleId(string $bytes): ?string
    {
        $tree = json_decode($bytes);
        $id = $tree instanceof \stdClass ? ($tree->id ?? null) : null;

        return is_string($id) && $id !== '' && Text::codePointLength($id) <= 128 && !Text::hasControlChars($id) ? $id : null;
    }

    // ═════════════════════════════════════════════════════════════════════════════════════════════
    // Parar
    // ═════════════════════════════════════════════════════════════════════════════════════════════

    /**
     * Para todas las operaciones: lo que hace `FluxBus::close()` ANTES de cerrar la conexión. Deja de escuchar TODAS primero (las peticiones
     * nuevas dan `no responders` al instante) y después atiende, con un tope común, lo que ya había llegado.
     */
    public function stopAll(float $timeoutSeconds = 25.0): void
    {
        if ($this->responders === []) {
            return;
        }
        $deadline = microtime(true) + $timeoutSeconds;
        $states = array_values($this->responders);
        foreach ($states as $r) {
            $this->drain($r);
        }
        foreach ($states as $r) {
            $this->finish($r, $deadline);
        }
    }

    private function stopOne(string $operation, float $timeoutSeconds): void
    {
        $r = $this->responders[$operation] ?? null;
        if ($r === null) {
            return;
        }
        $this->drain($r);
        $this->finish($r, microtime(true) + $timeoutSeconds);
    }

    /** 1. Dejar de escuchar con el DRENAJE: `UNSUB` y un PING/PONG que espera a lo que ya viaja (A-62). */
    private function drain(RpcResponderState $r): void
    {
        if ($r->draining) {
            return;
        }
        $r->draining = true;
        try {
            $this->t()->connection()->drain($r->sid, 2_000);
        } catch (\Throwable) {
            // ya cerrada (la conexión se cerró, o el broker la denegó): no hay nada que dejar de escuchar
        }
    }

    /** 2. Atender lo que ya llegó, con un tope; 3. un margen breve y soltar la suscripción. */
    private function finish(RpcResponderState $r, float $deadline): void
    {
        $conn = $this->t()->connection();
        $left = 0;
        while (microtime(true) < $deadline) {
            try {
                $m = $conn->nextMessage($r->sid, 0);
            } catch (\Throwable) {
                break;
            }
            if ($m === null) {
                break;
            }
            $this->serve($r, $m);
        }
        try {
            $left = $conn->pendingCount($r->sid);
        } catch (\Throwable) {
        }
        if ($left > 0) {
            $this->options->logger?->warning(
                "[flux] \"{$r->operation}\": {$left} petición(es) siguen en la cola local tras el tope de espera; se dejan. Una petición más lenta que "
                . 'el timeout máximo (25 s) ya la dio por perdida quien llamó.'
            );
        }
        usleep(self::STOP_MARGIN_MS * 1000);
        $conn->release($r->sid);
        $r->handle->active = false;
        unset($this->responders[$r->operation]);
    }

    // ═════════════════════════════════════════════════════════════════════════════════════════════
    // Sobre, tamaño, esquema, métricas
    // ═════════════════════════════════════════════════════════════════════════════════════════════

    /**
     * Los bytes del mensaje, firmado si procede, y su tamaño COMPROBADO antes de publicar: el mínimo entre 1 MiB y el `max_payload` que anuncia el
     * broker, **las cabeceras incluidas** (no usamos ninguna). Si no cabe, `RPC_MESSAGE_TOO_LARGE`.
     */
    private function encode(FluxEvent $event, string $what, string $operation): string
    {
        $limit = min(Protocol::MAX_MESSAGE_BYTES, $this->t()->connection()->maxPayload());
        $plain = Envelope::encode($event);
        if (strlen($plain) > $limit) {
            throw new RpcMessageTooLargeException(strlen($plain), $limit, $what, $operation);
        }
        if ($this->signer === null) {
            return $plain;
        }
        $bytes = Envelope::encode($this->signer->sign($event));
        if (strlen($bytes) > $limit) {
            throw new RpcMessageTooLargeException(strlen($bytes), $limit, $what, $operation);
        }

        return $bytes;
    }

    /** El `dataschema`: índice `rpc` del bundle (sin red) o `schemaBaseUrl` (`<major>.0.0`). Nunca por red. */
    private function schemaFor(string $operation, string $side): string
    {
        $o = $this->options;
        $fromBundle = $o->validation?->bundle?->rpcUriFor($operation, $side);
        if ($fromBundle !== null) {
            return $fromBundle;
        }
        // Con L3 activa y un bundle, una operación que NO está en su índice se dice como lo que es —`SCHEMA_NOT_FOUND`, que lanza el validador al
        // no encontrar la URI derivada—, y no como «no hay dataschema».
        if ($o->schemaBaseUrl === null && $o->validation?->bundle !== null && $o->validation->mode !== ValidationMode::Off) {
            return RpcEnvelope::dataschema($operation, $side);
        }
        if ($o->schemaBaseUrl === null) {
            throw new EnvelopeException(
                "no hay dataschema para la operación \"{$operation}\" ({$side}). Pasa un bundle con el índice `rpc` en `validation.bundle` "
                . '(ConnectOptions), o fija `schemaBaseUrl` para derivar el `<major>.0.0`: ni el nombre de la operación ni nada de lo que hay en el '
                . 'sobre permiten adivinar el host de tus esquemas.'
            );
        }

        return RpcEnvelope::dataschema($operation, $side, $o->schemaBaseUrl);
    }

    private static function looksLikeStreamAck(string $bytes): bool
    {
        $o = json_decode($bytes);

        return $o instanceof \stdClass && is_string($o->stream ?? null) && (is_int($o->seq ?? null) || is_float($o->seq ?? null));
    }

    private static function quote(string $s): string
    {
        return (string) json_encode($s, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
    }

    private function reportDenials(): void
    {
        try {
            $this->t()->reportDenials();
        } catch (\Throwable) {
        }
    }

    private function clientRequest(string $operation, string $outcome): void
    {
        if ($this->metrics instanceof StateRpcMetrics) {
            $this->metrics->rpcClientRequest($operation, $outcome);
        }
    }

    private function serverRequest(string $operation, string $outcome): void
    {
        if ($this->metrics instanceof StateRpcMetrics) {
            $this->metrics->rpcServerRequest($operation, $outcome);
        }
    }

    private function duration(string $operation, string $role, float $seconds): void
    {
        if ($this->metrics instanceof StateRpcMetrics) {
            $this->metrics->rpcDuration($operation, $role, $seconds);
        }
    }
}
