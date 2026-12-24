<?php

declare(strict_types=1);

namespace Flux\Tests\Integration;

use PHPUnit\Framework\Assert;

/**
 * Un proceso PHP hijo (un worker, un responder en bruto) con el que se habla por líneas: lee lo que escribe y le manda SIGTERM. PHP es síncrono, así
 * que «otra instancia del servicio» es otro proceso, y es lo que se prueba.
 */
final class ChildProcess
{
    /** @var resource */
    private $proc;
    /** @var array<int,resource> */
    private array $pipes;
    private string $buffer = '';
    private ?int $exitCode = null;
    /** @var list<string> */
    public array $lines = [];

    /** @param array<string,mixed> $args */
    private function __construct()
    {
    }

    /** @param array<string,mixed> $args */
    public static function start(string $script, array $args): self
    {
        $c = new self();
        $proc = proc_open(
            [PHP_BINARY, __DIR__ . '/' . $script, json_encode($args, JSON_THROW_ON_ERROR)],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
        );
        if (!is_resource($proc)) {
            Assert::fail("no se pudo lanzar {$script}");
        }
        $c->proc = $proc;
        $c->pipes = $pipes;
        stream_set_blocking($pipes[1], false);
        stream_set_blocking($pipes[2], false);

        return $c;
    }

    /** Espera una línea que empiece por `$prefix` (y devuelve la línea), hasta `$seconds`. */
    public function waitLine(string $prefix, float $seconds = 30.0): string
    {
        $deadline = microtime(true) + $seconds;
        while (microtime(true) < $deadline) {
            foreach ($this->lines as $l) {
                if (str_starts_with($l, $prefix)) {
                    return $l;
                }
            }
            $this->read();
            $st = proc_get_status($this->proc);
            if (!$st['running']) {
                $this->read();
                foreach ($this->lines as $l) {
                    if (str_starts_with($l, $prefix)) {
                        return $l;
                    }
                }
                Assert::fail("el proceso terminó sin escribir «{$prefix}»: " . implode(' | ', $this->lines) . ' ' . $this->stderr());
            }
            usleep(10_000);
        }
        Assert::fail("no apareció «{$prefix}» en {$seconds} s: " . implode(' | ', $this->lines) . ' ' . $this->stderr());
    }

    private function read(): void
    {
        $chunk = fread($this->pipes[1], 65_536);
        if ($chunk !== false && $chunk !== '') {
            $this->buffer .= $chunk;
            while (($i = strpos($this->buffer, "\n")) !== false) {
                $this->lines[] = substr($this->buffer, 0, $i);
                $this->buffer = substr($this->buffer, $i + 1);
            }
        }
    }

    public function stderr(): string
    {
        return (string) @stream_get_contents($this->pipes[2]);
    }

    /** Escribe en la entrada del hijo y la cierra. */
    public function send(string $data): void
    {
        fwrite($this->pipes[0], $data);
        fclose($this->pipes[0]);
    }

    /** SIGTERM: la bandera de parada. El proceso termina la petición en curso y cierra ordenadamente. */
    public function terminate(): void
    {
        proc_terminate($this->proc, SIGTERM);
    }

    public function isRunning(): bool
    {
        return proc_get_status($this->proc)['running'];
    }

    /** Espera a que termine y devuelve su código de salida. */
    public function wait(float $seconds = 30.0): int
    {
        $deadline = microtime(true) + $seconds;
        while (microtime(true) < $deadline) {
            $this->read();
            $st = proc_get_status($this->proc);
            if (!$st['running']) {
                if ($this->exitCode === null && $st['exitcode'] >= 0) {
                    $this->exitCode = $st['exitcode'];
                }
                $this->read();

                return $this->exitCode ?? 0;
            }
            usleep(10_000);
        }
        $this->kill();
        Assert::fail("el proceso no terminó en {$seconds} s: " . implode(' | ', $this->lines));
    }

    /**
     * SIGTERM, espera a que cierre y devuelve lo que escribió tras `stats `.
     *
     * @return array<string,mixed>
     */
    public function stopAndStats(float $seconds = 30.0): array
    {
        $this->terminate();
        $this->wait($seconds);
        foreach ($this->lines as $l) {
            if (str_starts_with($l, 'stats ')) {
                return json_decode(substr($l, 6), true, 512, JSON_THROW_ON_ERROR);
            }
        }
        Assert::fail('el proceso no escribió sus stats: ' . implode(' | ', $this->lines) . ' ' . $this->stderr());
    }

    public function kill(): void
    {
        if (isset($this->proc) && is_resource($this->proc)) {
            @proc_terminate($this->proc, SIGKILL);
        }
    }

    public function __destruct()
    {
        if (isset($this->proc) && is_resource($this->proc)) {
            $st = proc_get_status($this->proc);
            if ($st['running']) {
                proc_terminate($this->proc, SIGKILL);
            }
            foreach ($this->pipes as $p) {
                if (is_resource($p)) {
                    fclose($p);
                }
            }
            proc_close($this->proc);
        }
    }
}
