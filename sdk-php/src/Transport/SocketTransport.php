<?php

declare(strict_types=1);

namespace Flux\Transport;

use Flux\ConnectOptions;
use Flux\NotProvisionedException;
use Flux\PermissionDeniedException;
use Flux\Protocol;
use Flux\Nats\Connection;
use Flux\Nats\ConnectionException;
use Flux\Nats\ConnectionOptions;
use Flux\Nats\Credentials;
use Flux\Nats\Denial;
use Flux\Nats\NoRespondersException;
use Flux\Nats\TlsOptions;
use Psr\Log\LoggerInterface;

/**
 * El transporte por defecto: `Flux\Nats\Connection` (el protocolo de NATS sobre un socket de PHP, sin dependencias).
 *
 * **Es el único que cumple la capacidad `security`** (06-security.md §3): inbox privado `_INBOX.<servicio>`, TLS con CA propia y
 * verificación de host, credenciales (`.creds` y nkey), `NOT_PROVISIONED` y `PERMISSION_DENIED` rápidos, los tres códigos de
 * `connect()` y un `subscribe()` que falla si se deniega el pull. `BasisNatsTransport` no puede: ver `Connection`.
 */
final class SocketTransport implements StateTransport
{
    /** Un timeout por defecto para las peticiones de la API de JetStream (el broker contesta en milisegundos o no contesta). */
    private const API_TIMEOUT_MS = 5_000;
    private const MAX_PULL_MS = 5_000;
    private const STREAM_NOT_FOUND = 10059;
    private const CONSUMER_NOT_FOUND = 10014;

    /** @var array<string,true> Los subjects denegados ya avisados: se avisa UNA vez por subject (un log por mensaje entierra la causa). */
    private array $warned = [];

    private function __construct(
        private readonly Connection $conn,
        private readonly string $service,
        private readonly ?LoggerInterface $logger,
    ) {
    }

    /**
     * Valida las opciones **sin abrir ningún socket**, abre la conexión y comprueba que la cuenta puede usar JetStream.
     *
     * @throws \Flux\InvalidCredentialsException|\Flux\InvalidTlsOptionsException antes de abrir ningún socket
     * @throws \Flux\ConnectionRejectedException  credenciales rechazadas (`auth`) o un TLS que no encaja (`tls`): al instante
     * @throws PermissionDeniedException          una ACL anterior a la v1.1 no concede `$JS.API.INFO`
     */
    public static function connect(ConnectOptions $options): self
    {
        Protocol::assertServiceName($options->service);
        // Todo lo que se puede comprobar sin red se comprueba AQUÍ, antes de dialar: un valor mal formado falla con su nombre y no se
        // degrada a «sin credenciales» o a «sin TLS».
        $credentials = Credentials::from($options->credentials);
        $tls = TlsOptions::from($options->tls);
        $servers = is_array($options->servers) ? array_values($options->servers) : [$options->servers];

        $conn = new Connection(new ConnectionOptions(
            servers: $servers,
            name: "{$options->service}@{$options->environment}",
            // Inbox PRIVADO, siempre y no configurable: con el `_INBOX.>` común cualquier servicio lee lo que reciben los demás.
            inboxPrefix: self::inboxPrefixFor($options->service),
            credentials: $credentials,
            tls: $tls,
            connectTimeoutMs: $options->connectTimeoutMs,
            waitForBrokerMs: $options->waitForBrokerMs,
            logger: $options->logger,
        ));
        $conn->connect();

        $transport = new self($conn, $options->service, $options->logger);
        try {
            // Lo que hace `jetstreamManager`: preguntar por la cuenta. Con una ACL anterior a la v1.1 el broker lo deniega, y sin este
            // cierre la conexión quedaría abierta tras el fallo.
            $transport->api('$JS.API.INFO');
        } catch (\Throwable $e) {
            $conn->close();
            throw $e;
        }

        return $transport;
    }

    /** `_INBOX.<servicio>`: el servicio pasa a ser un token de subject, no solo parte de un nombre de durable. */
    public static function inboxPrefixFor(string $service): string
    {
        Protocol::assertServiceName($service);

        return "_INBOX.{$service}";
    }

    public function connection(): Connection
    {
        return $this->conn;
    }

    public function isConnected(): bool
    {
        return $this->conn->isConnected();
    }

    public function awaitConnection(int $timeoutMs): bool
    {
        return $this->conn->await($timeoutMs);
    }

    public function close(): void
    {
        // Lo último que se escribió —un ack, una publicación— ha llegado al broker antes de cerrar: el protocolo es ordenado y el PONG
        // contesta tras procesar todo lo anterior. Es la parte «ordenada» de una parada ordenada. Un fallo aquí no impide cerrar.
        if ($this->conn->isConnected()) {
            try {
                $this->conn->flush(1_000);
            } catch (\Throwable) {
            }
        }
        $this->conn->close();
    }

    // ─── La API de JetStream ──────────────────────────────────────────────────

    /**
     * Una petición a la API de JetStream. **Falla en tiempo útil, no por timeout**: si la ACL la deniega, el broker avisa por la
     * conexión y la petición lanza `PERMISSION_DENIED` en milisegundos nombrando el subject (06-security.md §3.7).
     *
     * @param array<string,mixed> $body
     *
     * @return array<string,mixed> la respuesta decodificada (puede llevar `error`)
     *
     * @throws PermissionDeniedException
     */
    public function api(string $subject, array $body = [], int $timeoutMs = self::API_TIMEOUT_MS): array
    {
        try {
            $reply = $this->conn->request($subject, $body === [] ? '' : json_encode($body, JSON_THROW_ON_ERROR), $timeoutMs);
        } catch (NoRespondersException $e) {
            throw new \RuntimeException(
                "la API de JetStream no responde a \"{$subject}\". ¿Está JetStream habilitado en el servidor y la cuenta tiene permiso "
                . 'sobre `$JS.API`?',
                0,
                $e,
            );
        }
        $decoded = json_decode($reply->payload, true);
        if (!is_array($decoded)) {
            throw new \RuntimeException("la API de JetStream contestó algo que no es JSON a \"{$subject}\"");
        }

        return $decoded;
    }

    /** @param array<string,mixed> $response */
    private static function errorCode(array $response): ?int
    {
        $e = $response['error'] ?? null;

        return is_array($e) && isset($e['err_code']) ? (int) $e['err_code'] : (is_array($e) ? -1 : null);
    }

    /** @param array<string,mixed> $response */
    private static function errorText(array $response): string
    {
        $e = $response['error'] ?? [];

        return is_array($e) ? (($e['description'] ?? 'error') . ' (' . ($e['err_code'] ?? $e['code'] ?? '?') . ')') : (string) $e;
    }

    public function ensureStream(string $name, array $subjects, int $maxAgeMs, ?int $duplicateWindowMs = null): void
    {
        $info = $this->api('$JS.API.STREAM.INFO.' . $name);
        $code = self::errorCode($info);
        if ($code === null) {
            return;
        }
        // Solo «no existe» autoriza a crearlo: cualquier otro fallo de `info` no es un recurso que falta.
        if ($code !== self::STREAM_NOT_FOUND) {
            throw new \RuntimeException("la API de JetStream rechazó consultar el stream \"{$name}\": " . self::errorText($info));
        }

        $config = [
            'name' => $name,
            'subjects' => $subjects,
            'storage' => 'file',
            'retention' => 'limits',
            'discard' => 'old',
            'max_age' => Protocol::nanos($maxAgeMs),
            // Con 3 réplicas no arrancaría contra un NATS de un solo nodo, y crear streams desde el SDK es comodidad de desarrollo.
            'num_replicas' => Protocol::STREAM_REPLICAS_SDK_DEFAULT,
            // Sin esto el broker rechaza un mensaje con `Nats-TTL` (06-security.md §5).
            'allow_msg_ttl' => true,
        ];
        if ($duplicateWindowMs !== null) {
            $config['duplicate_window'] = Protocol::nanos($duplicateWindowMs);
        }
        $subject = '$JS.API.STREAM.CREATE.' . $name;
        try {
            $created = $this->api($subject, $config);
        } catch (PermissionDeniedException $e) {
            // Falta y no puede crearlo: nadie lo aprovisionó. No es un timeout ni un fallo de red.
            throw new NotProvisionedException('stream', $name, null, $this->service, $e->subject, null, $e);
        }
        if (self::errorCode($created) !== null) {
            throw new \RuntimeException("no se pudo crear el stream \"{$name}\": " . self::errorText($created));
        }
    }

    public function createDurableConsumer(string $stream, string $durable, array $config): array
    {
        return $this->ensureConsumer($stream, $durable, $config)['config'];
    }

    /**
     * Toma el consumidor durable si existe y, solo si no existe, lo crea (desarrollo). Devuelve su configuración efectiva y lo pendiente.
     *
     * No necesita `STREAM.INFO` del stream: `CONSUMER.INFO` distingue «no existe el consumidor» (10014) de «no existe el stream» (10059)
     * (A-48), que es todo lo que hace falta para dar `NOT_PROVISIONED` o `PERMISSION_DENIED` según 04-errors.md §5. Es lo que permite
     * al estado no consultar el stream, cuyo `STREAM.INFO` lista todas las claves y todos los tenants (A-39).
     *
     * @param array<string,mixed> $config
     *
     * @return array{config:array<string,mixed>,numPending:int,numAckPending:int}
     */
    public function ensureConsumer(string $stream, string $durable, array $config): array
    {
        // Se pregunta ANTES de crear: en producción lo aprovisiona `flux provision`, y entonces el SDK no necesita permiso de creación.
        // Intentar crear primero provocaba una denegación espuria en cada arranque.
        $info = $this->api('$JS.API.CONSUMER.INFO.' . $stream . '.' . $durable);
        $code = self::errorCode($info);
        if ($code === null) {
            return self::consumerState($info);
        }
        if ($code === self::STREAM_NOT_FOUND) {
            throw new NotProvisionedException(
                'stream',
                $stream,
                null,
                $this->service,
                '$JS.API.CONSUMER.INFO.' . $stream . '.' . $durable,
                "el stream \"{$stream}\" no existe (`CONSUMER.INFO` contestó «stream not found», 10059) y \"{$this->service}\" no lo crea: "
                . 'aprovisiónalo con `flux provision`, con credenciales de operación, y compruébalo con `flux doctor` (06-security.md §3.6).',
            );
        }
        if ($code !== self::CONSUMER_NOT_FOUND) {
            throw new \RuntimeException("la API de JetStream rechazó consultar el consumidor \"{$durable}\" de \"{$stream}\": " . self::errorText($info));
        }

        // El filtro va EN EL SUBJECT: es la única forma de que una ACL vea el filtro (06-security.md §3.4).
        $filter = (string) ($config['filter_subject'] ?? '');
        $subject = '$JS.API.CONSUMER.CREATE.' . $stream . '.' . $durable . ($filter !== '' ? '.' . $filter : '');
        try {
            $created = $this->api($subject, ['stream_name' => $stream, 'config' => $config, 'action' => 'create']);
        } catch (PermissionDeniedException $e) {
            // La pareja medida: crear → denegado Y consultar → no existe. Solo entonces es «falta y no puedo crearlo».
            throw new NotProvisionedException('consumer', $durable, $stream, $this->service, $e->subject, null, $e);
        }
        if (self::errorCode($created) !== null) {
            // Otra instancia del servicio pudo crearlo entre la pregunta y la creación.
            $again = $this->api('$JS.API.CONSUMER.INFO.' . $stream . '.' . $durable);
            if (self::errorCode($again) === null) {
                return self::consumerState($again);
            }
            throw new \RuntimeException("no se pudo crear el consumidor \"{$durable}\" de \"{$stream}\": " . self::errorText($created));
        }

        return self::consumerState($created);
    }

    /**
     * @param array<string,mixed> $info
     *
     * @return array{config:array<string,mixed>,numPending:int,numAckPending:int}
     */
    private static function consumerState(array $info): array
    {
        return [
            'config' => is_array($info['config'] ?? null) ? $info['config'] : [],
            'numPending' => (int) ($info['num_pending'] ?? 0),
            'numAckPending' => (int) ($info['num_ack_pending'] ?? 0),
        ];
    }

    /**
     * El consumidor por su nombre, o `null` si no existe (10014). Lo usa el `watch` para reabrir el consumo tras un `flux state resync`.
     *
     * @return array{config:array<string,mixed>,numPending:int,numAckPending:int}|null
     */
    public function consumerInfo(string $stream, string $durable): ?array
    {
        $info = $this->api('$JS.API.CONSUMER.INFO.' . $stream . '.' . $durable);
        $code = self::errorCode($info);
        if ($code === null) {
            return self::consumerState($info);
        }
        if ($code === self::CONSUMER_NOT_FOUND || $code === self::STREAM_NOT_FOUND) {
            return null;
        }

        throw new \RuntimeException("la API de JetStream rechazó consultar el consumidor \"{$durable}\" de \"{$stream}\": " . self::errorText($info));
    }

    /**
     * La configuración de un stream, o `null` si no existe. NO se usa sobre `STATE_<DOM>` (su `STREAM.INFO` lista claves y tenants).
     *
     * @return array<string,mixed>|null
     */
    public function streamConfig(string $name): ?array
    {
        $info = $this->api('$JS.API.STREAM.INFO.' . $name);
        $code = self::errorCode($info);
        if ($code === null) {
            return is_array($info['config'] ?? null) ? $info['config'] : [];
        }
        if ($code === self::STREAM_NOT_FOUND) {
            return null;
        }

        throw new \RuntimeException("la API de JetStream rechazó consultar el stream \"{$name}\": " . self::errorText($info));
    }

    public function consumerPending(string $stream, string $durable): ?int
    {
        // Es telemetría: un consumidor que aún no existe, o que acaba de borrarse, es una respuesta legítima y no un fallo.
        $info = $this->api('$JS.API.CONSUMER.INFO.' . $stream . '.' . $durable);

        return isset($info['num_pending']) && is_int($info['num_pending']) ? $info['num_pending'] : null;
    }

    // ─── Lecturas directas (estado) ───────────────────────────────────────────

    /**
     * `DIRECT.GET` por **subject**: el último mensaje de un subject, sin consumidor ni acuse. La forma de cuerpo (`{"seq": n}`) lee cualquier
     * mensaje y ninguna ACL la ve: no se usa (06-security.md §3.5, 10-state.md §8).
     *
     * Un stream que no existe, o sin `allow_direct`, **no da 404: no contesta nadie** (`no responders`), y los dos casos se ven igual (A-32):
     * `NOT_PROVISIONED`, con las dos causas en el mensaje.
     *
     * @return array{seq:int,data:string,headers:array<string,string>}|null `null` si la clave no existe (404)
     *
     * @throws NotProvisionedException|PermissionDeniedException
     */
    public function directGet(string $stream, string $subject, int $timeoutMs = 5_000): ?array
    {
        $denied = '$JS.API.DIRECT.GET.' . $stream . '.' . $subject;
        try {
            $r = $this->conn->request($denied, '', $timeoutMs);
        } catch (NoRespondersException $e) {
            throw new NotProvisionedException(
                'stream',
                $stream,
                null,
                $this->service,
                $denied,
                "nadie contestó en \"{$denied}\": el stream \"{$stream}\" no existe, o existe sin `allow_direct: true`, y los dos casos se ven "
                . "exactamente igual (no hay un 404: no responde nadie). \"{$this->service}\" no lo crea ni lo consulta —los SDKs no usan "
                . '`STREAM.INFO` sobre el estado, porque lista todas las claves y todos los tenants (A-39)—. Aprovisiónalo con `flux provision`, '
                . 'con credenciales de operación, y compruébalo con `flux doctor` (10-state.md §5.1, 04-errors.md §6).',
                $e,
            );
        }
        if ($r->status === 404) {
            return null;
        }
        if ($r->status !== null) {
            throw new \RuntimeException("DIRECT.GET de {$subject} contestó {$r->status} {$r->statusText}");
        }

        return ['seq' => (int) ($r->header('Nats-Sequence') ?? 0), 'data' => $r->payload, 'headers' => $r->headers];
    }

    // ─── El pull ──────────────────────────────────────────────────────────────

    /**
     * Comprueba que el servicio PUEDE pedir mensajes de su consumidor (06-security.md §3.7, **DEBE**). Un pull denegado no falla: el
     * broker descarta la petición y avisa aparte, y el consumidor queda inerte y parece sano.
     *
     * No se espera «un poco» y se mira (una carrera): se publica sobre **el mismo subject** una petición con un cuerpo truncado —`{`—,
     * que el servidor contesta `400 Bad Request` sin apuntarla como pendiente y sin sacar ningún mensaje del consumidor, y se hace un
     * PING/PONG. El protocolo es ordenado: si la ACL la denegó, el `-ERR` llega **antes** que el PONG. Determinista, sin temporizador.
     *
     * @throws PermissionDeniedException
     */
    public function assertPullAllowed(string $stream, string $durable): void
    {
        $subject = '$JS.API.CONSUMER.MSG.NEXT.' . $stream . '.' . $durable;
        $mark = $this->conn->denialMark();
        $token = $this->conn->openReply();
        try {
            $this->conn->publish($subject, '{', [], $this->conn->replySubject($token));
            $this->conn->flush();
            $denied = $this->conn->denialSince($mark, 'publish', $subject);
            if ($denied !== null) {
                $this->warnOnce($denied);
                throw new PermissionDeniedException(
                    $this->service,
                    'publish',
                    $subject,
                    "Es pedir mensajes del consumidor \"{$durable}\" del stream \"{$stream}\": sin ese permiso el consumidor se quedaría inerte, "
                    . 'sin recibir nada y sin ningún error (06-security.md §3.7).',
                );
            }
        } finally {
            $this->conn->closeReply($token);
        }
    }

    /**
     * Pide hasta `$batch` mensajes y espera como mucho `$timeoutMs`. Una lista vacía no es un error: un consumidor ocioso es el estado
     * normal. `expires` se fija por debajo de la espera para que sea **el servidor** quien termine el pull (`408`), y no quede una petición
     * viva entregando después a un buzón que ya nadie lee.
     */
    /**
     * Un pull que coincide con el borrado del durable no lo contesta nadie: ninguno dura más de `MAX_PULL_MS`, y se vuelve a
     * pedir hasta agotar `$timeoutMs` (03-delivery.md §2.3, A-285).
     */
    public function fetch(string $stream, string $durable, int $batch, int $timeoutMs): array
    {
        $deadline = microtime(true) + $timeoutMs / 1000;
        do {
            $messages = $this->pull($stream, $durable, $batch, min($timeoutMs, self::MAX_PULL_MS));
            $timeoutMs = (int) (($deadline - microtime(true)) * 1000);
        } while ($messages === [] && $timeoutMs >= 250);

        return $messages;
    }

    /** @return list<RawMessage> */
    private function pull(string $stream, string $durable, int $batch, int $timeoutMs): array
    {
        $subject = '$JS.API.CONSUMER.MSG.NEXT.' . $stream . '.' . $durable;
        $expiresMs = max(100, $timeoutMs - 150);
        $mark = $this->conn->denialMark();
        // Un inbox PROPIO del pull (cinco tokens): las entregas llegan con el subject original del evento, no con el del inbox.
        $inbox = $this->conn->pullInbox();
        $sid = $this->conn->subscribe($inbox);
        $messages = [];
        $ended = false;
        try {
            $this->conn->publish(
                $subject,
                json_encode(['batch' => $batch, 'expires' => Protocol::nanos($expiresMs)], JSON_THROW_ON_ERROR),
                [],
                $inbox,
            );
            $deadline = microtime(true) + ($expiresMs + 400) / 1000;
            while (count($messages) < $batch) {
                $m = $this->conn->nextMessage($sid, max(1, (int) (($deadline - microtime(true)) * 1000)));
                if ($m === null) {
                    break; // el servidor no terminó el pull a tiempo: se deja
                }
                if ($m->status !== null) {
                    $ended = true;
                    // 404 «no hay mensajes», 408 «el pull expiró», 409 «consumidor borrado / límite», 400 «petición mal formada».
                    if ($m->status === 409 || $m->status === 503) {
                        // El consumidor se borró (409) o no existe (503, `no responders`): no es un consumidor ocioso.
                        throw new ConsumerGoneException($stream, $durable, $m->status, $m->statusText);
                    }
                    break;
                }
                $messages[] = new RawMessage($m->subject, $m->payload, $m->reply, $m->headers);
            }
            $denied = $this->conn->denialSince($mark, 'publish', $subject);
            if ($denied !== null && $messages === []) {
                $this->warnOnce($denied);
                throw new PermissionDeniedException($this->service, 'publish', $subject);
            }
        } finally {
            // El broker no dio el pull por terminado: lo que aún viaje se devuelve en vez de dejarlo vencer (A-274).
            if (!$ended && count($messages) < $batch) {
                $this->returnInFlight($sid);
            }
            $this->conn->unsubscribe($sid);
            $this->reportDenials();
        }

        return $messages;
    }

    private function returnInFlight(int $sid): void
    {
        try {
            $this->conn->drain($sid, 1_000);
            while ($this->conn->pendingCount($sid) > 0) {
                $m = $this->conn->nextMessage($sid, 0);
                if ($m !== null && $m->status === null && $m->reply !== null) {
                    $this->conn->publish($m->reply, \Flux\Ack::NAK);
                }
            }
        } catch (ConnectionException) {
            // sin conexión no hay a quién devolverlo: vencerá su `ack_wait`
        }
    }

    // ─── Publicar ─────────────────────────────────────────────────────────────

    /**
     * Publica por JetStream y espera el acuse. Un `publish` de **core** a un subject que ningún stream captura no da error y el evento
     * se evapora (02-naming.md §1.1): por eso se espera el acuse del stream, la única red de seguridad contra una errata de subject.
     *
     * @return array<string,mixed> el acuse (`stream`, `seq`, `duplicate`) o `{ error: … }`
     *
     * @throws NoRespondersException si ningún stream captura el subject (con `publish()` se envuelve en un mensaje accionable)
     */
    public function publishAck(string $subject, string $payload, array $headers = [], int $timeoutMs = self::API_TIMEOUT_MS): array
    {
        $reply = $this->conn->request($subject, $payload, $timeoutMs, $headers);
        $decoded = json_decode($reply->payload, true);

        return is_array($decoded) ? $decoded : ['error' => ['description' => 'el acuse no es JSON']];
    }

    public function publish(string $subject, string $payload, array $headers = []): void
    {
        try {
            $ack = $this->publishAck($subject, $payload, $headers);
        } catch (NoRespondersException $e) {
            throw new \RuntimeException(
                "JetStream no acusó recibo de la publicación en \"{$subject}\". Ningún stream captura ese subject. Revisa las mayúsculas "
                . '(NATS es case-sensitive) y que el stream del dominio exista (lo aprovisiona `flux provision`).',
                0,
                $e,
            );
        }
        if (isset($ack['error'])) {
            if (self::errorCode($ack) === Protocol::ERR_TTL_DISABLED) {
                throw new TtlRejectedException($subject);
            }
            throw new \RuntimeException(
                "JetStream rechazó la publicación en \"{$subject}\": " . self::errorText($ack) . '. Si dice «no stream», ningún stream captura '
                . 'ese subject: revisa las mayúsculas (NATS es case-sensitive) y que el stream del dominio exista.'
            );
        }
    }

    /**
     * El acuse (`ack`, `nak`, `term`, WIP) es un mensaje efímero al `$JS.ACK…` del mensaje: va por core, sin stream. Es una publicación
     * sin respuesta: si la ACL la deniega no hay excepción ni timeout, el evento se procesa y se **reentrega cada `ack_wait`, para siempre**
     * (A-19). La única salida es el log, que se escribe en cuanto el broker avisa (`reportDenials`).
     */
    public function respond(string $replyTo, string $payload): void
    {
        $this->conn->publish($replyTo, $payload);
        $this->reportDenials();
    }

    // ─── Las denegaciones que no son un error ─────────────────────────────────

    /** Registra, UNA vez por subject, lo que el broker avisó que denegó y que ninguna operación esperaba (un ack, un pull). */
    public function reportDenials(): void
    {
        $this->conn->pump(0);
        foreach ($this->conn->takeDenials() as $d) {
            $this->warnOnce($d);
        }
    }

    private function warnOnce(Denial $d): void
    {
        $subject = self::normalizeDeniedSubject($d->subject);
        if (isset($this->warned[$subject . '|' . $d->operation])) {
            return;
        }
        $this->warned[$subject . '|' . $d->operation] = true;
        $effect = match (true) {
            str_starts_with($subject, '$JS.ACK.') => ' Sin permiso de ack, cada evento se procesa y se REENTREGA cada ack_wait, sin fin y sin error.',
            str_starts_with($subject, '$JS.API.CONSUMER.MSG.NEXT.') => ' Sin permiso de pull, el consumidor no recibe nada y parece sano.',
            str_starts_with($subject, '_INBOX.') && $d->operation === 'publish' => ' Es la RESPUESTA a una petición: sin `allow_responses` en su ACL el dueño no '
                . 'puede contestar, y quien llama solo verá un timeout (RPC_TIMEOUT). Acótalo: `{ max: 1, expires: 30s }` (11-request-reply.md §7.2).',
            default => '',
        };
        $this->logger?->error(
            '[flux] el broker denegó ' . ($d->operation === 'publish' ? 'publicar en' : 'suscribirse a') . " \"{$subject}\" a \"{$this->service}\": "
            . "falta ese permiso en su ACL.{$effect} (06-security.md §3)"
        );
    }

    /**
     * Normaliza el subject de un ack (lleva secuencia y marca de tiempo) a `…<durable>.>`, y el de una respuesta a una petición
     * (`_INBOX.<servicio>.<nuid>.<token>`, distinto en cada petición) a `_INBOX.<servicio>.>`: sin ello, un dueño sin `allow_responses`
     * registraría una línea por cada respuesta denegada, y el aviso de «una vez por subject» no avisaría de nada.
     */
    public static function normalizeDeniedSubject(string $subject): string
    {
        if (str_starts_with($subject, '$JS.ACK.')) {
            return implode('.', array_slice(explode('.', $subject), 0, 4)) . '.>';
        }
        if (str_starts_with($subject, '_INBOX.') && count(explode('.', $subject)) > 3) {
            return implode('.', array_slice(explode('.', $subject), 0, 2)) . '.>';
        }

        return $subject;
    }
}
