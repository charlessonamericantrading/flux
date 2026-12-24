<?php

declare(strict_types=1);

// Proxy TCP de una prueba: matarlo es «se cayó el broker», arrancarlo otra vez es que vuelve. Con `drop`, se traga los primeros acuses de
// publicación (el broker ya guardó el mensaje; quien publicó no se entera). Con `delayMs`, lo que envía el broker
// tarda eso en llegar.
$args = json_decode($argv[1], true, 512, JSON_THROW_ON_ERROR);
$server = stream_socket_server("tcp://127.0.0.1:{$args['listen']}", $errno, $errstr);
if ($server === false) {
    fwrite(STDERR, $errstr);
    exit(1);
}
echo "ready\n";
$drop = $args['drop'] ?? 0;
$delay = ($args['delayMs'] ?? 0) / 1000;
/** @var list<array{float,resource,string}> $late Lo retenido: cuándo sale, a quién y qué. */
$late = [];
$pairs = [];
for ($n = 0;;) {
    $read = [$server];
    foreach ($pairs as [$c, $s]) {
        array_push($read, $c, $s);
    }
    $w = $e = null;
    if (stream_select($read, $w, $e, $delay > 0 ? 0 : 1, $delay > 0 ? 10_000 : 0) === false) {
        continue;
    }
    while ($late !== [] && $late[0][0] <= microtime(true)) {
        [, $to, $bytes] = array_shift($late);
        if (is_resource($to)) {
            @fwrite($to, $bytes);
        }
    }
    foreach ($read as $r) {
        if ($r === $server) {
            $pairs[++$n] = [stream_socket_accept($server), stream_socket_client("tcp://127.0.0.1:{$args['target']}")];
            continue;
        }
        foreach ($pairs as $k => [$c, $s]) {
            if ($r !== $c && $r !== $s) {
                continue;
            }
            $data = fread($r, 262_144);
            if ($data === false || $data === '') {
                fclose($c);
                fclose($s);
                unset($pairs[$k]);
            } elseif ($r === $s && $drop > 0 && str_contains($data, '{"stream":"EVT_')) {
                $drop--;
                echo "dropped\n";
            } elseif ($r === $s && $delay > 0) {
                $late[] = [microtime(true) + $delay, $c, $data];
            } else {
                fwrite($r === $c ? $s : $c, $data);
            }
        }
    }
}
