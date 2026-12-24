<?php

declare(strict_types=1);

namespace Flux\Tests;

use PhpParser\Node;
use PhpParser\NodeTraverser;
use PhpParser\NodeVisitor\NameResolver;
use PhpParser\NodeVisitorAbstract;
use PhpParser\ParserFactory;
use PHPUnit\Framework\TestCase;

/**
 * PHP solo descubre una clase que no existe al EJECUTAR esa línea, y las líneas que casi nunca se ejecutan son las de los fallos: devolver
 * lo que llegó tarde nombraba `Flux\Ack` (es `Flux\Transport\Ack`) y cada mensaje así se quedaba 30 s retenido (A-301).
 */
final class ReferenciasTest extends TestCase
{
    public function testTodaClaseConstanteYMetodoEstaticoNombradoExiste(): void
    {
        $visitante = new class () extends NodeVisitorAbstract {
            /** @var list<string> */
            public array $rotas = [];
            public string $fichero = '';
            private ?string $clase = null;

            public function enterNode(Node $n): null
            {
                if ($n instanceof Node\Stmt\ClassLike) {
                    $this->clase = isset($n->namespacedName) ? $n->namespacedName->toString() : null;
                }
                $nombre = property_exists($n, 'name') && $n->name instanceof Node\Identifier ? $n->name->toString() : null;
                match (true) {
                    $n instanceof Node\Stmt\Catch_ => array_map(fn (Node\Name $t) => $this->comprueba($t, $n), $n->types),
                    ($n instanceof Node\Expr\New_ || $n instanceof Node\Expr\Instanceof_) && $n->class instanceof Node\Name => $this->comprueba($n->class, $n),
                    $n instanceof Node\Expr\ClassConstFetch && $n->class instanceof Node\Name
                        => $this->comprueba($n->class, $n, $nombre === 'class' ? null : $nombre, 'hasConstant'),
                    $n instanceof Node\Expr\StaticCall && $n->class instanceof Node\Name => $this->comprueba($n->class, $n, $nombre, 'hasMethod'),
                    default => null,
                };

                return null;
            }

            private function comprueba(Node\Name $c, Node $n, ?string $miembro = null, string $que = 'hasMethod'): void
            {
                $clase = match ($c->toLowerString()) {
                    'self', 'static' => $this->clase,
                    'parent' => $this->clase === null ? null : (get_parent_class($this->clase) ?: null),
                    default => $c->toString(),
                };
                if ($clase === null) {
                    return; // dentro de una clase anónima
                }
                $existe = class_exists($clase) || interface_exists($clase);
                if (!$existe || ($miembro !== null && !(new \ReflectionClass($clase))->{$que}($miembro))) {
                    $this->rotas[] = "{$this->fichero}:{$n->getStartLine()} {$clase}" . ($miembro !== null ? "::{$miembro}" : '');
                }
            }
        };
        $parser = (new ParserFactory())->createForNewestSupportedVersion();
        $vistos = 0;
        $src = \dirname(__DIR__) . '/src';
        foreach (new \RecursiveIteratorIterator(new \RecursiveDirectoryIterator($src, \FilesystemIterator::SKIP_DOTS)) as $f) {
            // El adaptador de `basis-company/nats` nombra una librería opcional.
            if ($f->getExtension() !== 'php' || $f->getFilename() === 'BasisNatsTransport.php') {
                continue;
            }
            $vistos++;
            $visitante->fichero = substr((string) $f, \strlen($src) + 1);
            $recorrido = new NodeTraverser();
            $recorrido->addVisitor(new NameResolver());
            $recorrido->addVisitor($visitante);
            $recorrido->traverse($parser->parse((string) file_get_contents((string) $f)) ?? []);
        }

        self::assertGreaterThan(80, $vistos);
        self::assertSame([], $visitante->rotas);
    }
}
