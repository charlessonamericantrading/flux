<?php

declare(strict_types=1);

// Proxy TCP de una prueba: matarlo es «se cayó el broker», arrancarlo otra vez es que vuelve. Con `drop`, se traga los primeros acuses de
// publicación (el broker ya guardó el mensaje; quien publicó no se entera).
$args = json_decode($argv[1], true, 512, JSON_THROW_ON_ERROR);
$server = stream_socket_server("tcp://127.0.0.1:{$args['listen']}", $errno, $errstr);
if ($server === false) {
    fwrite(STDERR, $errstr);
    exit(1);
}
echo "ready\n";
$drop = $args['drop'] ?? 0;
$pairs = [];
for ($n = 0;;) {
    $read = [$server];
    foreach ($pairs as [$c, $s]) {
        array_push($read, $c, $s);
    }
    $w = $e = null;
    if (stream_select($read, $w, $e, 1) === false) {
        continue;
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
            } else {
                fwrite($r === $c ? $s : $c, $data);
            }
        }
    }
}
