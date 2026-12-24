<?php

declare(strict_types=1);

namespace Flux\Tests;

use Flux\Validation\SchemaBundle;
use Flux\Validation\SchemaNotFoundError;
use Flux\Validation\SchemaValidationError;
use Flux\Validation\ValidationMode;
use Flux\Validation\ValidationOptions;
use Flux\Validation\Validator;
use PHPUnit\Framework\TestCase;

/** 05-compatibility.md §2: un MINOR compatible no puede mandar a la DLQ a quien valida al leer. */
final class ModoLectorTest extends TestCase
{
    private const BASE = 'https://schemas.internal/pedidos/pedido-creado/';
    private const NUEVO = ['pedidoId' => 'p', 'canal' => 'tienda', 'otro' => 1, 'lineas' => [['sku' => 'a', 'peso' => 2]]];

    private function validator(): Validator
    {
        $schema = static fn (string $v, array $extra = []): array => [
            '$schema' => 'https://json-schema.org/draft/2020-12/schema',
            '$id' => self::BASE . "{$v}.json",
            'type' => 'object',
            'additionalProperties' => false,
            'required' => ['pedidoId'],
            'properties' => [
                'pedidoId' => ['type' => 'string'],
                'canal' => ['type' => 'string', 'enum' => ['web'], 'x-extensible-enum' => true],
                'moneda' => ['type' => 'string', 'enum' => ['EUR']],
                // Un campo de `data` llamado como una palabra clave no es la palabra clave.
                'enum' => ['type' => 'integer'],
                'lineas' => ['type' => 'array', 'items' => ['type' => 'object', 'additionalProperties' => false, 'properties' => ['sku' => ['type' => 'string']]]],
            ] + $extra,
        ];
        $v = Validator::fromOptions(new ValidationOptions(mode: ValidationMode::Strict, bundle: new SchemaBundle(schemas: [
            self::BASE . '1.0.0.json' => $schema('1.0.0'),
            self::BASE . '1.2.0.json' => $schema('1.2.0', ['nota' => ['type' => 'string']]),
        ])));
        self::assertNotNull($v);

        return $v;
    }

    public function testAlLeerUnMinorDesconocidoSeAceptaLoNuevo(): void
    {
        $v = $this->validator();
        self::assertNull($v->checkData(self::BASE . '1.3.0.json', self::NUEVO, 's', reading: true));
        self::assertNull($v->checkData(self::BASE . '1.3.0.json', self::NUEVO, 's', reading: true), 'la segunda vez, sin volver a registrarlo');
    }

    public function testSeLeeConElMinorMasAltoYSeExigeTodoLoDemas(): void
    {
        foreach ([['pedidoId' => 7], [], ['pedidoId' => 'p', 'moneda' => 'USD'], ['pedidoId' => 'p', 'nota' => 5], ['pedidoId' => 'p', 'enum' => 'x']] as $data) {
            self::assertInstanceOf(
                SchemaValidationError::class,
                $this->validator()->checkData(self::BASE . '1.3.0.json', $data, 's', reading: true),
                (string) json_encode($data),
            );
        }
    }

    public function testAlEscribirYConUnDataschemaConocidoNoCambiaNada(): void
    {
        $v = $this->validator();
        self::assertInstanceOf(SchemaNotFoundError::class, $v->checkData(self::BASE . '1.3.0.json', self::NUEVO, 's'));
        self::assertInstanceOf(SchemaValidationError::class, $v->checkData(self::BASE . '1.0.0.json', self::NUEVO, 's', reading: true));
    }

    public function testOtroMayorUOtroContratoSiguenSinEsquema(): void
    {
        foreach ([self::BASE . '2.0.0.json', 'https://schemas.internal/pedidos/otro/1.0.0.json'] as $uri) {
            self::assertInstanceOf(SchemaNotFoundError::class, $this->validator()->checkData($uri, ['pedidoId' => 'p'], 's', reading: true));
        }
    }
}
