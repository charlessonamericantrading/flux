/**
 * El texto de `data` tal como llegó — 01-envelope.md §2.5 y 07-signing.md §5.1.
 *
 * `JSON.parse` + `JSON.stringify` no devuelve lo que entró: `2.0` sale `2`, `1E5` sale `100000`, un entero de 20 cifras pierde las
 * últimas y las claves que son números (`{"b":1,"10":2}`) cambian de sitio. Para la aplicación es el mismo dato; para una firma o
 * una copia en la DLQ son otros bytes, y un evento legítimo de otro lenguaje daba `INVALID_SIGNATURE`.
 */

const llegado = new WeakMap<object, string>();

/** Recuerda el cuerpo del que salió `event`. El texto de `data` solo se busca si hace falta. */
export function recordarTexto(event: object, json: string): void {
  llegado.set(event, json);
}

/** `copia` lleva el mismo `data` que `original`: se escribirá con el mismo texto. */
export function mismoData<T extends object>(original: object, copia: T): T {
  const json = llegado.get(original);
  if (json !== undefined) llegado.set(copia, json);
  return copia;
}

/** El evento en JSON, con `data` como llegó si es un evento recibido. */
export function aJson(event: { readonly data?: unknown }): string {
  const json = llegado.get(event);
  const texto = json === undefined ? undefined : textoDeData(json);
  if (texto === undefined) return JSON.stringify(event);
  const { data: _data, ...sobre } = event;
  return `${JSON.stringify(sobre).slice(0, -1)},"data":${texto}}`;
}

/** El texto del miembro `data` de un objeto JSON **ya validado**. Si se repite, el último: el mismo que elige `JSON.parse`. */
export function textoDeData(json: string): string | undefined {
  let texto: string | undefined;
  let i = json.indexOf("{") + 1;
  for (;;) {
    i = saltar(json, i, " \t\n\r,");
    if (json[i] !== '"') return texto; // el `}` que cierra
    const clave = i;
    i = finDeCadena(json, i);
    const nombre = JSON.parse(json.slice(clave, i)) as string;
    i = saltar(json, i, " \t\n\r:");
    const valor = i;
    i = finDeValor(json, i);
    if (nombre === "data") texto = json.slice(valor, i);
  }
}

function saltar(json: string, i: number, que: string): number {
  while (i < json.length && que.includes(json[i])) i++;
  return i;
}

/** La posición siguiente a la comilla que cierra la cadena que empieza en `i`. */
function finDeCadena(json: string, i: number): number {
  for (i++; json[i] !== '"'; i++) if (json[i] === "\\") i++;
  return i + 1;
}

function finDeValor(json: string, i: number): number {
  let abiertos = 0;
  for (;;) {
    const c = json[i];
    if (c === '"') {
      i = finDeCadena(json, i);
      if (abiertos === 0) return i;
      continue;
    }
    if (c === "{" || c === "[") abiertos++;
    else if (c === "}" || c === "]") {
      if (abiertos === 0) return i; // era un número, `true`, `false` o `null`
      if (--abiertos === 0) return i + 1;
    } else if (abiertos === 0 && " \t\n\r,".includes(c)) return i;
    i++;
  }
}
