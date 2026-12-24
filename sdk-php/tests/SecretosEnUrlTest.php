<?php

declare(strict_types=1);

namespace Flux\Tests;

use Flux\Nats\Connection;
use Flux\Nats\ConnectionException;
use Flux\Nats\ConnectionOptions;
use PHPUnit\Framework\TestCase;

final class SecretosEnUrlTest extends TestCase
{
    public function testLaClaveDeLaUrlNoSaleEnElError(): void
    {
        foreach (['nats://u:s3cr3to@127.0.0.1:1', 'u:s3cr3to@127.0.0.1:1', 'nats://s3cr3to@127.0.0.1:1', 'nats://u:s3cr3to@:x'] as $url) {
            $c = new Connection(new ConnectionOptions(servers: [$url], inboxPrefix: '_INBOX.x', name: 'x', waitForBrokerMs: 1));
            try {
                $c->connect();
                self::fail('conectó');
            } catch (ConnectionException $e) {
                self::assertStringNotContainsString('s3cr3to', (string) $e->getMessage(), $url);
            }
        }
    }
}
