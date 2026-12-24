<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use Flux\ConnectOptions;
use Flux\FluxBus;
use Flux\Transport\SocketTransport;
use PHPUnit\Framework\TestCase;

/** Lo común de las pruebas de las correcciones de entrega: un `nats-server` real y abierto, limpio en cada prueba. */
abstract class CorreccionesTestCase extends TestCase
{
    protected static OpenBroker $broker;
    protected SocketTransport $ops;
    protected ArrayLogger $logger;

    /** @var list<FluxBus> */
    private array $buses = [];

    public static function setUpBeforeClass(): void
    {
        self::$broker = OpenBroker::single();
    }

    public static function tearDownAfterClass(): void
    {
        self::$broker->stop();
    }

    protected function setUp(): void
    {
        $this->ops = self::$broker->ops();
        foreach ($this->ops->api('$JS.API.STREAM.NAMES')['streams'] ?? [] as $n) {
            $this->ops->api('$JS.API.STREAM.DELETE.' . $n);
        }
        $this->logger = new ArrayLogger();
    }

    protected function tearDown(): void
    {
        foreach ($this->buses as $b) {
            try {
                $b->close();
            } catch (\Throwable) {
            }
        }
        $this->buses = [];
        $this->ops->close();
    }

    /** @param array<string,mixed> $extra */
    protected function bus(string $service, array $extra = []): FluxBus
    {
        return $this->buses[] = FluxBus::connect(new ConnectOptions(...($extra + [
            'service' => $service,
            'environment' => 'test',
            'version' => '1.0.0',
            'schemaBaseUrl' => 'https://schemas.internal',
            'servers' => self::$broker->servers(),
            'logger' => $this->logger,
            'pendingPollMs' => 0,
            'waitForBrokerMs' => 10_000,
        ])));
    }

    protected function crearStream(string $nombre, array $subjects, array $extra = []): void
    {
        $r = $this->ops->api('$JS.API.STREAM.CREATE.' . $nombre, $extra + [
            'name' => $nombre, 'subjects' => $subjects, 'storage' => 'file', 'retention' => 'limits', 'num_replicas' => 1,
            'allow_msg_ttl' => true, 'allow_direct' => true,
        ]);
        self::assertArrayNotHasKey('error', $r, (string) json_encode($r));
    }

    /** El mensaje `$seq` de un stream, decodificado, y sus cabeceras. @return array{data:array<string,mixed>,headers:string,subject:string} */
    protected function guardado(string $stream, int $seq): array
    {
        $m = $this->ops->api('$JS.API.STREAM.MSG.GET.' . $stream, ['seq' => $seq])['message'] ?? null;
        self::assertIsArray($m, "no hay mensaje {$seq} en {$stream}");

        return [
            'data' => json_decode((string) base64_decode($m['data']), true, 512, JSON_THROW_ON_ERROR),
            'headers' => (string) base64_decode($m['hdrs'] ?? ''),
            'subject' => $m['subject'],
        ];
    }

    protected function mensajes(string $stream): int
    {
        return (int) ($this->ops->api('$JS.API.STREAM.INFO.' . $stream)['state']['messages'] ?? 0);
    }
}
