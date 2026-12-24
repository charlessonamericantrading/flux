/**
 * El texto de `data` tal como está guardado — specification/01-envelope.md §2.5.
 *
 * `JSON.parse` + `JSON.stringify` convierte `2.0` en `2`: un evento firmado que se reproduce así ya no verifica. Es la misma lectura
 * que `sdk-node/src/raw.ts`; la CLI no depende de ningún SDK.
 */

/** `event` en JSON, con el `data` de `json`, el texto del que salió. `data` queda el último (§6). */
export function conDataOriginal(event, json) {
  const { data: _data, ...sobre } = event;
  return `${JSON.stringify(sobre).slice(0, -1)},"data":${textoDeData(json)}}`;
}

/** El texto del miembro `data` de un objeto JSON **ya validado** que lo tiene. Si se repite, el último: el que elige `JSON.parse`. */
export function textoDeData(json) {
  let texto;
  let i = json.indexOf("{") + 1;
  for (;;) {
    i = saltar(json, i, " \t\n\r,");
    if (json[i] !== '"') return texto; // el `}` que cierra
    const clave = i;
    i = finDeCadena(json, i);
    const nombre = JSON.parse(json.slice(clave, i));
    i = saltar(json, i, " \t\n\r:");
    const valor = i;
    i = finDeValor(json, i);
    if (nombre === "data") texto = json.slice(valor, i);
  }
}

function saltar(json, i, que) {
  while (i < json.length && que.includes(json[i])) i++;
  return i;
}

/** La posición siguiente a la comilla que cierra la cadena que empieza en `i`. */
function finDeCadena(json, i) {
  for (i++; json[i] !== '"'; i++) if (json[i] === "\\") i++;
  return i + 1;
}

function finDeValor(json, i) {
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
