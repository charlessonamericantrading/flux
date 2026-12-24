<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\CodedError;
use Flux\Envelope;
use Flux\EventContext;
use Flux\FluxBus;
use Flux\FluxEvent;
use Flux\InvalidRpcCallException;
use Flux\Metrics\InMemoryMetrics;
use Flux\PermissionDeniedException;
use Flux\Protocol;
use Flux\RpcInvalidReplyException;
use Flux\RpcMessageTooLargeException;
use Flux\RpcPermanentException;
use Flux\RpcRetryableException;
use Flux\RpcTimeoutException;
use Flux\RpcUnavailableException;
use Flux\Rpc\RpcEnvelope;
use Flux\Rpc\RpcSchemaException;
use Flux\Signing\SigningOptions;
use Flux\Signing\VerificationMode;
use Flux\Transport\SocketTransport;
use Flux\Validation\SchemaBundle;
use Flux\Validation\ValidationMode;
use Flux\Validation\ValidationOptions;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;

/**
 * Petición/respuesta contra un `nats-server` REAL con TLS, nkeys y las ACLs que genera `gen-acl.mjs` para el manifiesto del ejemplo (`crm-api` sirve
 * `calcular-descuento` y `obtener`; `pedidos-api` solo llama a `calcular-descuento`; `facturacion-api`, a las dos), aprovisionado con `flux provision`.
 *
 * Quien responde es **otro proceso** (`RpcWorker.php`: `respond()` + `run()` + SIGTERM): PHP es síncrono, y «dos instancias del servicio» son dos
 * procesos. Es el ciclo del criterio de aceptación (11-request-reply.md §12.9): una operación atendida por dos instancias reparte las peticiones; al
 * parar ambas, quien llama recibe `RPC_UNAVAILABLE` en menos de 100 ms; y quitar un permiso SE NOTA.
 */
#[Group('integration')]
final class RpcIntegrationTest extends BrokerTestCase
{
    private const OP = 'clientes.cliente.v1.calcular-descuento';
    private const OBTENER = 'clientes.cliente.v1.obtener';
    private const PETICION = ['clienteId' => 'cli-1', 'totalCents' => 9990, 'moneda' => 'EUR'];

    /** @var list<ChildProcess> */
    private array $children = [];
    private SocketTransport $ops;

    public static function setUpBeforeClass(): void
    {
        self::$broker = SecureBroker::start([
            // Un permiso menos cada uno: quien llama sin permiso de llamada, sin su inbox; el dueño sin suscripción y sin `allow_responses`.
            '--variante', 'pa-sin-llamar:pedidos-api:rpc.clientes.cliente.v1.calcular-descuento',
            '--variante', 'pa-sin-inbox:pedidos-api::_INBOX.pedidos-api',
            '--variante', 'cr-sin-suscripcion:crm-api::rpc.clientes',
            '--variante', 'cr-sin-allow:crm-api:allow_responses',
        ]);
    }

    public static function tearDownAfterClass(): void
    {
        self::$broker->stop();
    }

    protected function setUp(): void
    {
        $this->ops = $this->ops();
    }

    protected function tearDown(): void
    {
        foreach ($this->children as $c) {
            $c->kill();
        }
        $this->children = [];
        parent::tearDown();
        $this->ops->close();
    }

    // ═══ El ciclo de aceptación (§12.9) ═══════════════════════════════════════════════════════════

    public function testCicloDosInstanciasRepartenYAlPararAmbasRpcUnavailableEnMenosDeCienMs(): void
    {
        $a = $this->worker([self::OP => 'echo', self::OBTENER => 'echo'], ['instance' => 'A']);
        $b = $this->worker([self::OP => 'echo', self::OBTENER => 'echo'], ['instance' => 'B']);
        $a->waitLine('ready');
        $b->waitLine('ready');
        $caller = $this->bus('pedidos-api');

        $count = ['A' => 0, 'B' => 0];
        $ids = [];
        for ($i = 1; $i <= 100; $i++) {
            $r = $caller->request(self::OP, ['clienteId' => "cli-{$i}", 'totalCents' => 9990, 'moneda' => 'EUR'], timeoutMs: 5_000, aggregateId: "cli-{$i}");
            $count[$r['instance']]++;
            $ids[] = $r['id'];
            self::assertSame("cli-{$i}", $r['aggregateId']);
            self::assertSame('acme', $r['tenantId']);
            self::assertSame("cli-{$i}", $r['echo']['clienteId']);
        }
        self::assertSame(100, $count['A'] + $count['B']);
        self::assertGreaterThanOrEqual(15, $count['A'], 'el reparto es al azar, no por turnos, pero ninguna instancia se queda sin su parte: ' . json_encode($count));
        self::assertGreaterThanOrEqual(15, $count['B'], json_encode($count));
        self::assertCount(100, array_unique($ids), 'cada petición la atiende UNA instancia');

        // La parada ordenada de las dos: el SIGTERM solo levanta una bandera; cada una cierra dejando de escuchar y atendiendo lo ya llegado.
        $sa = $a->stopAndStats();
        $sb = $b->stopAndStats();
        self::assertSame(100, $sa['served'][self::OP] + $sb['served'][self::OP], 'cada petición se atendió exactamente una vez, entre las dos');
        self::assertSame(1, $sa['maxConcurrent'], 'un handler a la vez');

        // Con las dos paradas, nadie escucha: `no responders`, al instante.
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 5_000));
        self::assertInstanceOf(RpcUnavailableException::class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('RPC_UNAVAILABLE', $e->errorCode);
        self::assertSame(\Flux\ErrorClass::Retryable, $e->fluxClass());
        self::assertLessThan(100, $ms, "RPC_UNAVAILABLE debe llegar en menos de 100 ms, y llegó en {$ms} ms");
    }

    public function testUnaInstanciaQueSeVaTodoVaALaOtraYLaUltimaDaNoResponders(): void
    {
        $a = $this->worker([self::OP => 'echo'], ['instance' => 'A']);
        $b = $this->worker([self::OP => 'echo'], ['instance' => 'B']);
        $a->waitLine('ready');
        $b->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $caller->request(self::OP, self::PETICION);
        $a->stopAndStats();
        for ($i = 0; $i < 20; $i++) {
            self::assertSame('B', $caller->request(self::OP, self::PETICION)['instance'], 'con A parada, todo va a B');
        }
        $b->stopAndStats();
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcUnavailableException::class, $e);
    }

    public function testUnaOperacionQueElServicioNoAtiendeDaRpcUnavailableAunqueSuPermisoSeaElDelDominio(): void
    {
        // El dueño tiene permiso sobre `rpc.clientes.>`, pero se suscribe al subject EXACTO de cada operación (A-64): una operación que no atiende
        // (una errata, una versión sin desplegar) falla en ms con `no responders`, no con un timeout.
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        $caller = $this->bus('facturacion-api'); // llama a `obtener` también, que NADIE atiende
        [$ms, $e] = self::medir(fn () => $caller->request(self::OBTENER, ['clienteId' => 'cli-1'], timeoutMs: 5_000));
        self::assertInstanceOf(RpcUnavailableException::class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertLessThan(500, $ms);
        $w->stopAndStats();
    }

    // ═══ Parada ordenada y concurrencia, en el modelo síncrono ════════════════════════════════════

    public function testParadaOrdenadaNoPierdeNingunaPeticion(): void
    {
        // Un handler de 400 ms. A llega y empieza; a los 100 ms llega el SIGTERM (la bandera: A se TERMINA); B llega mientras A aún trabaja. En el
        // modelo síncrono no hay forma de dejar de escuchar «en medio» de un handler: B espera en la cola local y, al cerrar, se atiende. Nada se pierde.
        $w = $this->worker([self::OP => 'sleep:400']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $a = $this->sendAsync($caller, self::OP, self::PETICION);
        usleep(100_000);
        $w->terminate();
        usleep(50_000);
        $b = $this->sendAsync($caller, self::OP, self::PETICION);
        $ra = $this->awaitAsync($a);
        $rb = $this->awaitAsync($b);
        self::assertSame($a['id'], $ra->causationid, 'la respuesta de A es de A');
        self::assertSame($b['id'], $rb->causationid, 'B, que llegó con el SIGTERM ya dado, se atendió y no se perdió');
        self::assertNotSame(RpcEnvelope::ERROR_TYPE, $ra->type);
        self::assertNotSame(RpcEnvelope::ERROR_TYPE, $rb->type);
        $stats = $w->stopAndStats();
        self::assertSame(2, $stats['served'][self::OP]);
        self::assertSame([], array_values(array_filter($stats['log'], static fn (string $l): bool => str_contains($l, 'siguen en la cola'))));
        // …y con el proceso ya cerrado, las peticiones nuevas dan `no responders` al instante
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcUnavailableException::class, $e);
        self::assertLessThan(100, $ms);
    }

    public function testElLimiteDeConcurrenciaEsUnoYElExcesoEsperaEnLaColaLocal(): void
    {
        $w = $this->worker([self::OP => 'sleep:150']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $t0 = microtime(true);
        $pending = [];
        for ($i = 0; $i < 5; $i++) {
            $pending[] = $this->sendAsync($caller, self::OP, self::PETICION);
        }
        foreach ($pending as $p) {
            $r = $this->awaitAsync($p, 10_000);
            self::assertSame($p['id'], $r->causationid);
        }
        $elapsed = (microtime(true) - $t0) * 1000;
        self::assertGreaterThanOrEqual(700, $elapsed, "cinco peticiones de 150 ms en serie no caben en {$elapsed} ms: se atendieron a la vez");
        $stats = $w->stopAndStats();
        self::assertSame(1, $stats['maxConcurrent'], 'nunca más de un handler a la vez');
        self::assertSame(5, $stats['served'][self::OP], 'el exceso esperó en la cola y se atendió: ninguna se perdió');
    }

    // ═══ Errores: lo que cruza el broker ══════════════════════════════════════════════════════════

    /** @return array<string,array{0:string,1:string,2:string,3:string}> */
    public static function erroresDelHandler(): array
    {
        return [
            'retryable' => ['retryable', RpcRetryableException::class, 'PROVEEDOR_CAIDO', 'el proveedor de descuentos no responde'],
            'permanent' => ['permanent', RpcPermanentException::class, 'CLIENTE_NO_ENCONTRADO', 'el cliente no existe'],
            'poison no viaja: permanent' => ['poison', RpcPermanentException::class, 'ENVENENADO', 'un veneno que no viaja'],
            'desconocido: genérico' => ['unknown', RpcPermanentException::class, 'UNKNOWN', 'error interno del servicio'],
            'no es un objeto' => ['notobject', RpcPermanentException::class, 'INVALID_SCHEMA', 'la respuesta no es un objeto'],
        ];
    }

    #[DataProvider('erroresDelHandler')]
    public function testElErrorDelHandlerCruzaElBrokerConSuClaseYSuCodigo(string $mode, string $class, string $code, string $message): void
    {
        $w = $this->worker([self::OP => $mode]);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION));
        self::assertInstanceOf($class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame($code, $e->errorCode);
        self::assertStringContainsString($message, $e->getMessage());
        self::assertStringNotContainsString('ana.secreta', $e->getMessage(), 'el texto de un error desconocido NO viaja: puede llevar valores de `data`');
        if ($e instanceof RpcRetryableException) {
            self::assertSame(1500.0, $e->retryAfterMs);
        }
        $stats = $w->stopAndStats();
        if ($mode === 'unknown') {
            self::assertTrue((bool) array_filter($stats['log'], static fn (string $l): bool => str_contains($l, 'SQLSTATE[23505]')), 'el texto va al LOG del que responde');
        }
    }

    public function testUnaRespuestaDeMasDeUnMebibyteLaContestaQuienRespondeConRpcMessageTooLarge(): void
    {
        // La respuesta que no cabe es la que falla EN SILENCIO (A-65): quien llama solo vería un timeout. El que responde comprueba el tamaño antes de
        // publicar y contesta con un error.
        $w = $this->worker([self::OP => 'toobig']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 5_000));
        // quien llama recibe el error del que responde (`permanent`, con el código estable), no un timeout
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('RPC_MESSAGE_TOO_LARGE', $e->errorCode);
        self::assertStringContainsString('1048576', $e->getMessage(), 'dice los bytes y el límite');
        self::assertLessThan(3_000, $ms, 'en ms, no un timeout');
        $w->stopAndStats();
    }

    public function testUnaPeticionDeMasDeUnMebibyteFallaAntesDeSalirAunqueElBrokerLaDenegaria(): void
    {
        // `pa-sin-llamar` NO tiene permiso de publicar la operación: si la petición saliera, sería PERMISSION_DENIED. Que lo que se lance sea el
        // tamaño prueba que no se abrió nada.
        $caller = $this->bus('pedidos-api', [], self::$broker->variantSeed('pa-sin-llamar'));
        $e = self::capturar(fn () => $caller->request(self::OP, ['clienteId' => 'x', 'blob' => str_repeat('x', 1_048_576)]));
        self::assertInstanceOf(RpcMessageTooLargeException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertStringContainsString('claim-check', $e->getMessage());
    }

    public function testRpcTimeoutElResponderEjecutaPeroTardaYLaRespuestaTardiaSeIgnora(): void
    {
        $w = $this->worker([self::OP => 'sleep:900']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 300));
        self::assertInstanceOf(RpcTimeoutException::class, $e);
        self::assertSame('RPC_TIMEOUT', $e->errorCode);
        self::assertGreaterThanOrEqual(290, $ms);
        self::assertLessThan(700, $ms);
        // La respuesta tardía llega al inbox y se ignora; la conexión sigue sana y la siguiente petición va bien (el responder ya está libre)
        $r = $caller->request(self::OP, self::PETICION, timeoutMs: 5_000);
        self::assertArrayHasKey('instance', $r);
        $stats = $w->stopAndStats();
        self::assertSame(2, $stats['served'][self::OP], 'la operación SE EJECUTÓ las dos veces: un timeout no dice que no pasó nada');
    }

    public function testRetriesReutilizanElMismoIdYLosMismosBytes(): void
    {
        // Un espía en la operación (sin grupo de cola: recibe una copia de cada petición y NO contesta): quien llama agota su timeout tres veces.
        $conn = $this->ops->connection();
        $sid = $conn->subscribe('rpc.' . self::OP);
        $conn->flush();
        $caller = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 150, retries: 2));
        self::assertInstanceOf(RpcTimeoutException::class, $e);
        $seen = [];
        while (($m = $conn->nextMessage($sid, 300)) !== null) {
            $seen[] = $m->payload;
        }
        $conn->unsubscribe($sid);
        self::assertCount(3, $seen, 'un intento y dos reintentos');
        self::assertCount(1, array_unique($seen), 'los MISMOS bytes —`id` y `time` incluidos— en cada intento: con un id nuevo el que responde no reconocería la orden repetida');
    }

    public function testRetriesNuncaAnteUnErrorPermanenteDelQueResponde(): void
    {
        $w = $this->worker([self::OP => 'permanent']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, retries: 3));
        self::assertInstanceOf(RpcPermanentException::class, $e);
        self::assertSame(1, $w->stopAndStats()['served'][self::OP], 'un error permanente no se reintenta: reintentar da lo mismo');
    }

    public function testPararUnResponderLoSacaDelRepartoAlInstanteConLaConexionViva(): void
    {
        // `Responder::stop()`: dejar de escuchar con el drenaje (UNSUB + PING/PONG). El proceso sigue vivo y la conexión abierta, pero las peticiones
        // nuevas dan `no responders` al instante: sin el drenaje la suscripción seguiría en el broker y quien llama vería un timeout.
        $dueno = $this->bus('crm-api');
        $handle = $dueno->respond(self::OP, static fn (): array => ['descuentoCents' => 1, 'moneda' => 'EUR']);
        self::assertSame('rpc.' . self::OP, $handle->subject, 'el subject EXACTO, nunca `rpc.<dominio>.>`');
        $subs = self::$broker->subscriptionsOf('crm-api@test');
        self::assertContains('rpc.' . self::OP, $subs);
        self::assertNotContains('rpc.clientes.>', $subs);
        $handle->stop();
        $caller = $this->bus('pedidos-api');
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 5_000));
        self::assertInstanceOf(RpcUnavailableException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertLessThan(200, $ms);
        self::assertNotContains('rpc.' . self::OP, self::$broker->subscriptionsOf('crm-api@test'));
        // y se puede volver a registrar: la operación ya no figura como atendida
        $dueno->respond(self::OP, static fn (): array => []);
    }

    public function testRetriesAnteRpcUnavailableElServicioArrancaEntreIntentos(): void
    {
        $caller = $this->bus('pedidos-api');
        $w = $this->worker([self::OP => 'echo']); // arranca mientras la llamada reintenta
        [, $e, $r] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 2_000, retries: 12));
        self::assertNull($e, $e === null ? '' : $e::class . ': ' . $e->getMessage());
        self::assertArrayHasKey('instance', $r);
        $w->stopAndStats();
        // CONTROL: sin `retries`, un UNICO intento
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcUnavailableException::class, $e);
    }

    // ═══ Lo que viaja ═════════════════════════════════════════════════════════════════════════════

    public function testLoQueViajaElSobreCompletoSinCabecerasYLaRespuestaHeredaLoQueDebe(): void
    {
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        $conn = $this->ops->connection();
        $spyRequest = $conn->subscribe('rpc.' . self::OP);
        $spyReply = $conn->subscribe('_INBOX.pedidos-api.>');
        $conn->flush();
        $caller = $this->bus('pedidos-api');
        $contexto = new EventContext(correlationid: 'corr-9', causationid: 'ev-9', tenantid: 'globex', traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01');
        $caller->request(self::OP, self::PETICION, aggregateId: 'cli-1'); // sin contexto
        EventContext::run($contexto, fn () => $caller->request(self::OP, self::PETICION));
        $requests = [];
        $replies = [];
        while (($m = $conn->nextMessage($spyRequest, 300)) !== null) {
            $requests[] = $m;
        }
        while (($m = $conn->nextMessage($spyReply, 300)) !== null) {
            // el inbox también lleva lo que no es de rpc (la respuesta de `$JS.API.INFO` al conectar): solo cuentan los sobres de rpc
            if (str_contains($m->payload, '"com.flux.rpc.')) {
                $replies[] = $m;
            }
        }
        $conn->unsubscribe($spyRequest);
        $conn->unsubscribe($spyReply);
        self::assertCount(2, $requests);
        self::assertCount(2, $replies);
        foreach ([...$requests, ...$replies] as $m) {
            self::assertSame([], $m->headers, 'ninguna cabecera de NATS: el sobre es todo');
        }

        $req = json_decode($requests[0]->payload, true);
        self::assertSame('data', array_key_last($req), '`data` el último atributo');
        self::assertSame('com.flux.rpc.clientes.cliente.calcular-descuento.request.v1', $req['type']);
        self::assertSame('/test/pedidos-api', $req['source']);
        self::assertSame('cli-1', $req['subject']);
        self::assertSame('cli-1', $req['partitionkey']);
        self::assertSame($req['id'], $req['correlationid'], 'sin contexto, la cadena empieza aquí');
        self::assertSame('acme', $req['tenantid']);
        self::assertSame('https://schemas.internal/rpc/clientes/cliente/calcular-descuento/request/1.0.0.json', $req['dataschema']);
        $rep = json_decode($replies[0]->payload, true);
        self::assertSame('com.flux.rpc.clientes.cliente.calcular-descuento.reply.v1', $rep['type']);
        self::assertSame($req['id'], $rep['causationid'], 'la respuesta apunta a la petición');
        self::assertSame($req['correlationid'], $rep['correlationid']);
        self::assertSame($req['tenantid'], $rep['tenantid']);
        self::assertNotSame($req['id'], $rep['id'], 'id NUEVO: nunca el de la petición');
        self::assertSame('/test/crm-api', $rep['source'], 'la respuesta es del que responde');
        self::assertSame('cli-1', $rep['subject'], 'hereda el subject de la petición');
        self::assertSame('data', array_key_last($rep));

        // con el contexto de un evento en curso: la llamada continúa la cadena
        $req2 = json_decode($requests[1]->payload, true);
        self::assertSame('corr-9', $req2['correlationid']);
        self::assertSame('ev-9', $req2['causationid']);
        self::assertSame('globex', $req2['tenantid'], 'el tenant del evento en curso gana sobre el de connect()');
        self::assertSame('00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01', $req2['traceparent']);
        $w->stopAndStats();
    }

    public function testUnHandlerDeOperacionContinuaLaCadenaDelEventoQueAtiende(): void
    {
        $w = $this->worker([self::OP => 'context']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        $a = $this->sendAsync($caller, self::OP, self::PETICION);
        $this->awaitAsync($a);
        $r = $caller->request(self::OP, self::PETICION);
        self::assertSame('acme', $r['currentTenant']);
        self::assertNotSame('', $r['current'], 'dentro del handler, lo que publique hereda la cadena: su causationid es el id de la petición');
        self::assertSame($r['ctxCorrelation'], $r['currentCorrelation']);
        $w->stopAndStats();
    }

    // ═══ Quien llama valida lo que llega (§4.3) ═══════════════════════════════════════════════════

    /** @return array<string,array{0:string,1:string}> */
    public static function respuestasQueNoSonLaDeEstaPeticion(): array
    {
        return [
            'el causationid no es el de la petición' => ['causation', 'causationid'],
            'otro type' => ['type', '`type`'],
            'otro correlationid' => ['correlation', 'correlationid'],
            'otro tenantid' => ['tenant', 'tenantid'],
            'un error con un data que no cumple su esquema' => ['error-malformed', 'esquema'],
            'no es JSON' => ['not-json', 'CloudEvent'],
            'el acuse de un stream' => ['stream-ack', 'CloudEvent'],
            'la excepción es estrecha: system con otro correlationid' => ['unreadable-wrong', 'correlationid'],
        ];
    }

    #[DataProvider('respuestasQueNoSonLaDeEstaPeticion')]
    public function testUnaRespuestaQueNoEsDeEstaPeticionEsRpcInvalidReply(string $mode, string $needle): void
    {
        $raw = $this->rawResponder([$mode]);
        $caller = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 3_000));
        self::assertInstanceOf(RpcInvalidReplyException::class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('RPC_INVALID_REPLY', $e->errorCode);
        self::assertSame(\Flux\ErrorClass::Permanent, $e->fluxClass());
        self::assertStringContainsString($needle, $e->getMessage());
        $raw->kill();
    }

    public function testControlUnaRespuestaBienFormadaDeUnResponderEnBrutoPasaYLaExcepcionDelErrorIlegibleTambien(): void
    {
        $raw = $this->rawResponder(['ok', 'unreadable', 'error-retryable']);
        $caller = $this->bus('pedidos-api');
        $r = $caller->request(self::OP, self::PETICION, timeoutMs: 3_000);
        self::assertSame(['descuentoCents' => 500, 'moneda' => 'EUR'], $r);
        // §4.3.4: el error de una petición que quien responde no pudo leer lleva `correlationid` propio y `tenantid: system`; a quien llama le basta el
        // `causationid` para atribuirlo, y ve el código del sobre en vez de RPC_INVALID_REPLY
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 3_000));
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('MALFORMED_JSON', $e->errorCode);
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 3_000));
        self::assertInstanceOf(RpcRetryableException::class, $e);
        self::assertSame('BACKEND_LENTO', $e->errorCode);
        self::assertSame(250.0, $e->retryAfterMs);
        $raw->kill();
    }

    public function testUnStreamQueCapturaRpcContestaConSuAcuseYElMensajeApuntaAFluxDoctor(): void
    {
        $r = $this->ops->api('$JS.API.STREAM.CREATE.RPC_TRAMPA', ['name' => 'RPC_TRAMPA', 'subjects' => ['rpc.>'], 'storage' => 'memory']);
        self::assertArrayNotHasKey('error', $r, json_encode($r));
        try {
            $caller = $this->bus('pedidos-api');
            $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 3_000));
            self::assertInstanceOf(RpcInvalidReplyException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
            self::assertStringContainsString('flux doctor', $e->getMessage());
            self::assertStringContainsString('stream', $e->getMessage());
        } finally {
            $this->ops->api('$JS.API.STREAM.DELETE.RPC_TRAMPA');
        }
    }

    // ═══ Validación previa a la red ═══════════════════════════════════════════════════════════════

    public function testLaValidacionPreviaALaRedGanaAUnBrokerQueDenegariaLaPeticion(): void
    {
        $caller = $this->bus('pedidos-api', [], self::$broker->variantSeed('pa-sin-llamar'));
        $codigo = static fn (callable $f): ?string => ($e = self::capturar($f)) instanceof CodedError ? $e->errorCode : ($e === null ? null : $e::class);
        self::assertSame('RESERVED_DOMAIN', $codigo(fn () => $caller->request('rpc.clientes.cliente.v1.obtener', [])));
        self::assertSame('RESERVED_DOMAIN', $codigo(fn () => $caller->request('state.clientes.v1.obtener', [])));
        self::assertSame('RESERVED_DOMAIN', $codigo(fn () => $caller->respond('dlq.clientes.v1.obtener', static fn (): array => [])));
        foreach (['Clientes.cliente.v1.obtener', 'clientes.cliente.v1.obtener_cliente', 'clientes.cliente.obtener', 'clientes.cliente.v1.*', 'clientes.cliente.v01.obtener'] as $mala) {
            self::assertSame('INVALID_RPC_CALL', $codigo(fn () => $caller->request($mala, [])), $mala);
        }
        foreach ([0, 25_001, -1, '5000', 1.5, false] as $t) {
            self::assertSame('INVALID_RPC_CALL', $codigo(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: $t)), 'timeoutMs ' . json_encode($t));
        }
        self::assertSame('INVALID_RPC_CALL', $codigo(fn () => $caller->request(self::OP, ['a', 'b'])), 'una lista no es un objeto');
        self::assertSame('INVALID_RPC_CALL', $codigo(fn () => $caller->request(self::OP, self::PETICION, retries: -1)));
        self::assertSame('INVALID_DATACLASSIFICATION', $codigo(fn () => $caller->request(self::OP, self::PETICION, classification: 'secreto')));
        // CONTROL (el otro sentido): con todo válido, la MISMA petición sí llega al broker, y éste la deniega
        self::assertSame('PERMISSION_DENIED', $codigo(fn () => $caller->request(self::OP, self::PETICION)));
    }

    public function testRespondDosVecesLaMismaOperacionEsInvalidRpcCall(): void
    {
        $dueno = $this->bus('crm-api');
        $dueno->respond(self::OP, static fn (): array => []);
        $e = self::capturar(fn () => $dueno->respond(self::OP, static fn (): array => []));
        self::assertInstanceOf(InvalidRpcCallException::class, $e);
    }

    public function testUnaPeticionSinSubjectDeRespuestaNoSeAtiendeYSeCuentaComoPoison(): void
    {
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        // `nats pub` a mano: sin subject de respuesta. Nadie espera el resultado de una orden: ejecutarla a ciegas la aplicaría sin que nadie lo sepa.
        $id = Protocol::uuid7();
        $event = RpcEnvelope::buildRequest(self::OP, 'acme', $id, '/test/a-mano', Envelope::now(), $id, '1.0.0', 'internal', self::PETICION);
        $this->ops->connection()->publish('rpc.' . self::OP, Envelope::encode($event));
        $this->ops->connection()->flush();
        usleep(500_000);
        $stats = $w->stopAndStats();
        self::assertArrayNotHasKey(self::OP, $stats['served'], 'el handler NO se invocó');
        self::assertTrue((bool) array_filter($stats['log'], static fn (string $l): bool => str_contains($l, 'SIN subject de respuesta')));
        self::assertStringContainsString('flux_rpc_server_requests_total{operation="clientes.cliente.v1.calcular-descuento",outcome="poison"} 1', $stats['metrics']);
    }

    // ═══ Quitar un permiso SE NOTA ════════════════════════════════════════════════════════════════

    public function testControlConLosPermisosGeneradosLlamaElQueDebeYContestaElDueno(): void
    {
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        self::assertArrayHasKey('instance', $this->bus('pedidos-api')->request(self::OP, self::PETICION));
        $w->stopAndStats();
    }

    public function testSinPermisoDeLlamadaEsPermissionDeniedEnMilisegundosNombrandoElSubjectExacto(): void
    {
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        $logger = new ArrayLogger();
        $caller = $this->bus('pedidos-api', [], self::$broker->variantSeed('pa-sin-llamar'), $logger);
        [$ms, $e] = self::medir(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 5_000));
        self::assertInstanceOf(PermissionDeniedException::class, $e, $e === null ? 'request devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('PERMISSION_DENIED', $e->errorCode);
        self::assertSame('publish', $e->operation);
        self::assertSame('rpc.' . self::OP, $e->subject, 'el subject EXACTO de la operación');
        self::assertLessThan(1_000, $ms, "en milisegundos y no un RPC_TIMEOUT de 5 s que se reintentaría 51 minutos: {$ms} ms");
        self::assertStringContainsString('calls', $e->getMessage(), 'dice qué falta: la clave `calls` del manifiesto');
        $w->stopAndStats();
    }

    public function testUnaOperacionConcedidaAOtroNoSePuedeLlamarConLaDelDominio(): void
    {
        // `pedidos-api` solo tiene `calcular-descuento`: `obtener` es de `facturacion-api`. `rpc.<dominio>.>` no es un permiso de llamada.
        $caller = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $caller->request(self::OBTENER, ['clienteId' => 'cli-1']));
        self::assertInstanceOf(PermissionDeniedException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('rpc.' . self::OBTENER, $e->subject);
    }

    public function testSinSuInboxPrivadoNoHayRespuestaPosibleYFallaConPermissionDenied(): void
    {
        // El inbox privado se comprueba al CONECTAR (`connect()` pregunta `$JS.API.INFO` por él): falla ahí, sin esperar a la primera petición (§6.1)
        $e = self::capturar(fn () => $this->bus('pedidos-api', [], self::$broker->variantSeed('pa-sin-inbox')));
        self::assertInstanceOf(PermissionDeniedException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('subscribe', $e->operation);
        self::assertStringStartsWith('_INBOX.pedidos-api.', $e->subject);
    }

    public function testUnDuenoSinPermisoDeSuscripcionFallaAlArrancarYQuienLlamaVeRpcUnavailable(): void
    {
        $w = $this->worker([self::OP => 'echo'], [], self::$broker->variantSeed('cr-sin-suscripcion'));
        $line = $w->waitLine('failed');
        self::assertStringContainsString('PermissionDeniedException', $line, 'respond() FALLA al arrancar: no arranca mudo');
        self::assertStringContainsString('rpc.' . self::OP, $line);
        $w->wait();
        // Y desde fuera parece un servicio caído (A-73): por eso el fallo está en el DUEÑO
        $e = self::capturar(fn () => $this->bus('pedidos-api')->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcUnavailableException::class, $e);
    }

    public function testUnDuenoDeOtroDominioNoPuedeAtenderClientes(): void
    {
        // solo el dueño responde: la ACL lo hace cumplir
        $otro = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $otro->respond(self::OP, static fn (): array => []));
        self::assertInstanceOf(PermissionDeniedException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('subscribe', $e->operation);
        self::assertSame('rpc.' . self::OP, $e->subject);
    }

    public function testUnDuenoSinAllowResponsesNoPuedeContestarQuienLlamaVeRpcTimeoutYElDuenoLoDiceUnaVez(): void
    {
        $w = $this->worker([self::OP => 'echo'], [], self::$broker->variantSeed('cr-sin-allow'));
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api');
        for ($i = 0; $i < 3; $i++) {
            $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION, timeoutMs: 400));
            self::assertInstanceOf(RpcTimeoutException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        }
        $stats = $w->stopAndStats();
        $avisos = array_values(array_filter($stats['log'], static fn (string $l): bool => str_contains($l, 'allow_responses')));
        self::assertCount(1, $avisos, 'un aviso por servicio, no uno por petición: ' . json_encode($stats['log']));
        self::assertStringContainsString('_INBOX.pedidos-api.>', $avisos[0], 'nombra lo denegado: la respuesta al inbox de quien llama');
        self::assertSame(3, $stats['served'][self::OP], 'el handler SE EJECUTÓ las tres veces: lo que falló fue la respuesta');
    }

    // ═══ L3 contra el índice `rpc` del bundle real ════════════════════════════════════════════════

    public function testL3LaPeticionRotaFallaAntesDeSalirYLaRespuestaQueNoCumpleLaContestaQuienResponde(): void
    {
        $bundle = dirname(__DIR__, 3) . '/schemas/bundle.json';
        $w = $this->worker([self::OP => 'echo'], ['bundle' => $bundle, 'validation' => 'strict']);
        $w->waitLine('ready');
        $strict = ['validation' => new ValidationOptions(ValidationMode::Strict, SchemaBundle::fromFile($bundle)), 'schemaBaseUrl' => null];
        $caller = $this->bus('pedidos-api', $strict);

        // la petición rota (le falta `moneda`) NO sale: falla en quien llama, con todas las rutas y sin valores
        $e = self::capturar(fn () => $caller->request(self::OP, ['clienteId' => 'cli-1', 'totalCents' => 9990]));
        self::assertInstanceOf(RpcSchemaException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('petición', $e->side);
        self::assertStringContainsString('moneda', $e->getMessage());
        self::assertStringNotContainsString('9990', $e->getMessage(), 'cita rutas, nunca valores');

        // la respuesta que el handler `echo` devuelve NO cumple el esquema de la respuesta (el fallo es de quien responde): la contesta como error
        $e = self::capturar(fn () => $caller->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('INVALID_SCHEMA', $e->errorCode);
        self::assertStringContainsString('la respuesta no cumple', $e->getMessage());
        self::assertStringContainsString('quien responde', $e->getMessage());
        $stats = $w->stopAndStats();
        self::assertStringContainsString('outcome="invalid_schema"} 1', $stats['metrics']);
    }

    /** 08-observability.md §2.5: en `warn` la llamada sigue, y `invalid_schema` ocupa el sitio del `ok`: una cuenta, no dos. */
    public function testL3EnWarnCuentaInvalidSchemaUnaVez(): void
    {
        $bundle = dirname(__DIR__, 3) . '/schemas/bundle.json';
        $w = $this->worker([self::OP => 'echo'], ['bundle' => $bundle, 'validation' => 'warn']);
        $w->waitLine('ready');
        $metricas = new \Flux\Metrics\InMemoryMetrics();
        $caller = $this->bus('pedidos-api', [
            'validation' => new ValidationOptions(ValidationMode::Warn, SchemaBundle::fromFile($bundle)),
            'schemaBaseUrl' => null,
            'metrics' => $metricas,
        ]);
        $caller->request(self::OP, ['clienteId' => 'cli-1']);
        foreach (['client' => $metricas->render(), 'server' => $w->stopAndStats()['metrics']] as $quien => $texto) {
            self::assertStringContainsString("flux_rpc_{$quien}_requests_total{operation=\"" . self::OP . '",outcome="invalid_schema"} 1', $texto);
            self::assertStringNotContainsString('outcome="ok"', $texto);
        }
    }

    public function testL3UnaPeticionQueNoCumpleSuEsquemaNoInvocaAlHandlerDeQuienResponde(): void
    {
        $bundle = dirname(__DIR__, 3) . '/schemas/bundle.json';
        $w = $this->worker([self::OP => 'echo'], ['bundle' => $bundle, 'validation' => 'strict']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api'); // sin L3: la petición rota sale
        $e = self::capturar(fn () => $caller->request(self::OP, ['clienteId' => 'cli-1', 'totalCents' => 'mucho', 'moneda' => 'EUR']));
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('INVALID_SCHEMA', $e->errorCode);
        self::assertStringContainsString('la petición no cumple', $e->getMessage());
        self::assertStringNotContainsString('mucho', $e->getMessage());
        $stats = $w->stopAndStats();
        self::assertArrayNotHasKey(self::OP, $stats['served'], 'el handler NO se invocó');
    }

    // ═══ Firma `require` a los dos lados (07-signing.md, 11-request-reply.md §7.4) ═══════════════

    /** @return array{0:array<string,mixed>,1:SigningOptions} el bloque de la config del worker y las opciones del que llama */
    private static function firmas(): array
    {
        $caller = \Flux\Signing\Keys::generateKeyPair();
        $owner = \Flux\Signing\Keys::generateKeyPair();
        $other = \Flux\Signing\Keys::generateKeyPair();
        $public = ['pedidos-api-1' => $caller['publicKeyPem'], 'crm-api-1' => $owner['publicKeyPem'], 'facturacion-api-1' => $other['publicKeyPem']];

        return [
            ['privateKey' => $owner['privateKeyPem'], 'keyId' => 'crm-api-1', 'publicKeys' => $public, 'verify' => 'require'],
            new SigningOptions(privateKey: $caller['privateKeyPem'], keyId: 'pedidos-api-1', publicKeys: $public, verify: VerificationMode::Require),
            new SigningOptions(privateKey: $other['privateKeyPem'], keyId: 'facturacion-api-1', publicKeys: $public, verify: VerificationMode::Require),
        ];
    }

    public function testFirmaRequireIdaYVueltaFirmadasUnaPeticionSinFirmaLaRechazaQuienResponde(): void
    {
        [$workerSigning, $callerSigning, $facturacionSigning] = self::firmas();
        $w = $this->worker([self::OP => 'echo'], ['signing' => $workerSigning]);
        $w->waitLine('ready');
        $firmado = $this->bus('pedidos-api', ['signing' => $callerSigning]);
        self::assertArrayHasKey('instance', $firmado->request(self::OP, self::PETICION), 'ida y vuelta firmadas');

        // sin firma: quien responde, en `require`, contesta con su error permanent y NO invoca al handler
        $sinFirma = $this->bus('pedidos-api');
        $e = self::capturar(fn () => $sinFirma->request(self::OP, self::PETICION));
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('MISSING_SIGNATURE', $e->errorCode);

        // y al revés: quien llama, en `require`, verifica la respuesta. Un responder sin firma la deja sin firmar y quien llama la rechaza.
        $sinFirmar = $this->worker([self::OBTENER => 'echo'], ['instance' => 'sin-firma']);
        $sinFirmar->waitLine('ready');
        $facturacion = $this->bus('facturacion-api', ['signing' => $facturacionSigning]);
        $e = self::capturar(fn () => $facturacion->request(self::OBTENER, ['clienteId' => 'cli-1']));
        self::assertInstanceOf(RpcPermanentException::class, $e, $e === null ? 'devolvió' : $e::class . ': ' . $e->getMessage());
        self::assertSame('MISSING_SIGNATURE', $e->errorCode);
        $sinFirmar->stopAndStats();

        // una petición FIRMADA pero vieja (más de 300 s, simétrica): STALE_REQUEST. La construye un cliente a mano: el SDK siempre pone la hora actual.
        $viejo = \Flux\Time::fromEpochMs(\Flux\Time::nowMs() - 400_000);
        $id = Protocol::uuid7();
        $event = RpcEnvelope::buildRequest(self::OP, 'acme', $id, '/test/pedidos-api', $viejo, $id, '1.0.0', 'internal', self::PETICION);
        $signer = \Flux\Signing\Signer::fromOptions($callerSigning);
        $conn = self::connection($firmado);
        $token = $conn->openReply();
        $mark = $conn->denialMark();
        $conn->publish('rpc.' . self::OP, Envelope::encode($signer->sign($event)), [], $conn->replySubject($token));
        $reply = Envelope::parse($conn->awaitReply($token, 'rpc.' . self::OP, $mark, 5_000)->payload);
        self::assertSame(RpcEnvelope::ERROR_TYPE, $reply->type);
        self::assertSame('STALE_REQUEST', $reply->data['code']);
        self::assertSame('permanent', $reply->data['class']);
        // y una del FUTURO también: la ventana es simétrica
        $futuro = \Flux\Time::fromEpochMs(\Flux\Time::nowMs() + 400_000);
        $id2 = Protocol::uuid7();
        $event2 = RpcEnvelope::buildRequest(self::OP, 'acme', $id2, '/test/pedidos-api', $futuro, $id2, '1.0.0', 'internal', self::PETICION);
        $token2 = $conn->openReply();
        $conn->publish('rpc.' . self::OP, Envelope::encode($signer->sign($event2)), [], $conn->replySubject($token2));
        self::assertSame('STALE_REQUEST', Envelope::parse($conn->awaitReply($token2, 'rpc.' . self::OP, $mark, 5_000)->payload)->data['code']);
        $stats = $w->stopAndStats();
        self::assertSame(1, $stats['served'][self::OP], 'solo la petición firmada y reciente llegó al handler');
        self::assertStringContainsString('outcome="stale_request"} 2', $stats['metrics']);
        self::assertStringContainsString('outcome="invalid_signature"} 1', $stats['metrics']);
    }

    // ═══ Métricas ═════════════════════════════════════════════════════════════════════════════════

    public function testLasMetricasDeUnCicloRealCuentanLoMismoAUnLadoYAlOtroSinTenantNiIdNiServicio(): void
    {
        $metrics = new InMemoryMetrics();
        $w = $this->worker([self::OP => 'echo']);
        $w->waitLine('ready');
        $caller = $this->bus('pedidos-api', ['metrics' => $metrics]);
        $caller->request(self::OP, self::PETICION);
        $caller->request(self::OP, self::PETICION);
        $stats = $w->stopAndStats();
        self::assertInstanceOf(RpcUnavailableException::class, self::capturar(fn () => $caller->request(self::OP, self::PETICION)));
        $op = 'operation="clientes.cliente.v1.calcular-descuento"';
        self::assertSame(2, $metrics->counter("flux_rpc_client_requests_total{{$op},outcome=\"ok\"}"));
        self::assertSame(1, $metrics->counter("flux_rpc_client_requests_total{{$op},outcome=\"unavailable\"}"));
        self::assertStringContainsString("flux_rpc_server_requests_total{{$op},outcome=\"ok\"} 2", $stats['metrics']);
        self::assertStringContainsString('flux_rpc_duration_seconds_count{' . $op . ',role="server"} 2', $stats['metrics']);
        foreach ([$metrics->render(), $stats['metrics']] as $texto) {
            foreach (explode("\n", $texto) as $linea) {
                if (str_starts_with($linea, 'flux_rpc')) {
                    foreach (['acme', 'cli-1', 'pedidos-api', 'crm-api'] as $prohibido) {
                        self::assertStringNotContainsString($prohibido, $linea, 'ni el tenant, ni la clave, ni quien llama como etiqueta');
                    }
                }
            }
        }
    }

    // ═══ Utilidades ═══════════════════════════════════════════════════════════════════════════════

    /** @param array<string,string> $operations operación → modo @param array<string,mixed> $extra */
    private function worker(array $operations, array $extra = [], ?string $seed = null, string $service = 'crm-api'): ChildProcess
    {
        $w = ChildProcess::start('RpcWorker.php', [
            'service' => $service,
            'servers' => self::$broker->url(),
            'ca' => self::$broker->ca(),
            'seed' => $seed ?? self::$broker->nkeySeed($service),
            'operations' => $operations,
        ] + $extra);
        $this->children[] = $w;

        return $w;
    }

    /** @param list<string> $modes */
    private function rawResponder(array $modes): ChildProcess
    {
        $w = ChildProcess::start('RawResponder.php', [
            'servers' => self::$broker->url(), 'ca' => self::$broker->ca(), 'creds' => self::$broker->ops()['creds'],
            'operation' => self::OP, 'queue' => 'crm-api', 'modes' => $modes,
        ]);
        $this->children[] = $w;
        $w->waitLine('ready');

        return $w;
    }

    private static function capturar(callable $f): ?\Throwable
    {
        try {
            $f();
        } catch (\Throwable $e) {
            return $e;
        }

        return null;
    }

    /**
     * Una petición ASÍNCRONA: publica y devuelve sin esperar. Es lo que hace `request()` por dentro, partido en dos para que un test pueda tener
     * varias en vuelo desde un solo proceso (PHP es síncrono).
     *
     * @param array<string,mixed> $data
     *
     * @return array{conn:\Flux\Nats\Connection,token:string,mark:int,id:string,subject:string}
     */
    private function sendAsync(FluxBus $bus, string $operation, array $data): array
    {
        $conn = self::connection($bus);
        $id = Protocol::uuid7();
        $event = RpcEnvelope::buildRequest($operation, 'acme', $id, '/test/pedidos-api', Envelope::now(), $id, '1.0.0', 'internal', $data);
        $token = $conn->openReply();
        $mark = $conn->denialMark();
        $conn->publish('rpc.' . $operation, Envelope::encode($event), [], $conn->replySubject($token));

        return ['conn' => $conn, 'token' => $token, 'mark' => $mark, 'id' => $id, 'subject' => 'rpc.' . $operation];
    }

    /** @param array{conn:\Flux\Nats\Connection,token:string,mark:int,id:string,subject:string} $p */
    private function awaitAsync(array $p, int $timeoutMs = 10_000): FluxEvent
    {
        $m = $p['conn']->awaitReply($p['token'], $p['subject'], $p['mark'], $timeoutMs);
        $p['conn']->closeReply($p['token']);

        return Envelope::parse($m->payload);
    }
}
