/**
 * Validación L3 contra el JSON Schema del evento.
 * Contrato normativo: specification/00-protocol.md §5 (nivel L3)
 *
 * Cierra el hueco más grande que quedaba: sin esto, un productor puede publicar un
 * payload que viola su propio `dataschema` y nadie se entera hasta que un consumidor
 * —posiblemente en otro equipo, otro lenguaje y otra semana— se atraganta. El error
 * aparece lejísimos de su causa.
 *
 * Validar en `publish()` lo convierte en un fallo del servicio que lo provocó.
 */

import { PermanentError } from "./errors.js";
import type { FluxEvent } from "./envelope.js";

export type ValidationMode = "off" | "warn" | "strict";

export interface SchemaBundle {
  /** subject → URI del esquema con el MINOR más alto de su mayor. */
  subjects: Record<string, string>;
  /**
   * contrato de estado (`clientes.cliente.v1`) → URI del esquema de su versión más alta
   * (10-state.md §10). Es lo que resuelve el `dataschema` de un `put` sin ir a la red. Opcional:
   * un bundle generado antes de la capacidad `state` no lo trae.
   */
  state?: Record<string, string>;
  /**
   * operación (`clientes.cliente.v1.calcular-descuento`, sin `rpc.`) → URI del esquema de la petición y de
   * la respuesta, cada uno de la versión más alta de su mayor (11-request-reply.md §11.1). Es lo que
   * resuelve el `dataschema` de una petición sin ir a la red. Opcional: un bundle generado antes de la
   * capacidad `rpc` no lo trae.
   */
  rpc?: Record<string, { request: string; reply: string }>;
  /** URI → JSON Schema. */
  schemas: Record<string, object>;
}

export interface ValidationOptions {
  /**
   * `"strict"` — `publish()` lanza si el payload no valida. Es lo que hace que un
   * contrato roto sea un fallo del productor y no un misterio del consumidor.
   *
   * `"warn"` — registra y publica igual. Útil para introducir validación en un
   * ecosistema en marcha sin romper nada el primer día.
   *
   * `"off"` — nivel L2. Sin coste.
   *
   * @default "off"
   */
  mode?: ValidationMode;
  /** Bundle generado por `scripts/bundle-schemas.mjs`. */
  bundle?: SchemaBundle;
  /**
   * Validar también al CONSUMIR. Un fallo se clasifica PERMANENT: el evento es
   * sintácticamente correcto pero incumple su contrato, y reintentarlo dará
   * exactamente el mismo resultado.
   *
   * @default false
   */
  onConsume?: boolean;
}

/**
 * Extiende `PermanentError` a propósito: un evento que incumple su contrato es
 * sintácticamente correcto pero **nunca va a validar por mucho que se reintente**, así
 * que la clase correcta es PERMANENT (04-errors.md §1.2).
 *
 * Sin esa herencia el error caía en la política de lo DESCONOCIDO —`retryable-bounded`,
 * 2 entregas— y llegaba a la DLQ como `retryable`: gastaba un reintento inútil y, peor,
 * la DLQ lo agrupaba por una causa equivocada. Lo destapó el port a Rust al comparar su
 * clasificación con la de esta referencia.
 */
export class SchemaValidationError extends PermanentError {
  readonly code: string = "INVALID_SCHEMA";
  constructor(
    readonly subject: string,
    readonly dataschema: string,
    readonly errors: string[],
  ) {
    super(
      `el payload de "${subject}" no cumple su esquema (${dataschema}):\n` +
        errors.map((e) => `  · ${e}`).join("\n"),
      { code: "INVALID_SCHEMA" },
    );
    this.name = "SchemaValidationError";
  }
}

/** También PERMANENT: si el esquema no está en el bundle, reintentar no lo traerá. */
export class SchemaNotFoundError extends PermanentError {
  readonly code: string = "SCHEMA_NOT_FOUND";
  constructor(readonly subject: string, readonly dataschema: string) {
    super(
      `no hay esquema para "${subject}" (${dataschema}) en el bundle. ` +
        `Regenera con \`node scripts/bundle-schemas.mjs\`, o baja \`validation.mode\` a "warn".`,
      { code: "SCHEMA_NOT_FOUND" },
    );
    this.name = "SchemaNotFoundError";
  }
}

type ValidateFn = (data: unknown) => string[] | null;

/**
 * `write`: el esquema exacto, tal cual. `read`: si el bundle no tiene ese `dataschema` pero sí otro del mismo contrato y
 * mayor, se valida con el MINOR más alto en **modo lector** — 05-compatibility.md §2.
 */
export type ValidationUse = "write" | "read";

/**
 * El validador que devuelve `createValidator`. Se invoca como siempre —`strict` lanza, `warn` registra y
 * sigue—, y además expone **`check`**: el mismo resultado como valor, sin lanzar ni registrar. La
 * petición/respuesta lo necesita porque en `warn` hay que *contar* el fallo (`invalid_schema`) y seguir, y
 * en `strict` hay que reescribir el mensaje («la petición no cumple…» / «la respuesta no cumple…»): con
 * solo «lanza o no», un fallo en `warn` es indistinguible de un éxito.
 */
export type Validator = ((event: FluxEvent, subject: string, use?: ValidationUse) => void) & {
  readonly mode: "warn" | "strict";
  check(event: FluxEvent, subject: string, use?: ValidationUse): SchemaValidationError | SchemaNotFoundError | null;
};

/** `…/pedidos/pedido/creado/1.2.0.json` → el contrato con su mayor (`…/pedidos/pedido/creado/1`) y su MINOR.PATCH. */
function familyOf(dataschema: string): { family: string; minor: number; patch: number } | undefined {
  const m = /^(.+\/[0-9]+)\.([0-9]+)\.([0-9]+)\.json$/.exec(dataschema);
  return m ? { family: m[1], minor: Number(m[2]), patch: Number(m[3]) } : undefined;
}

/** ¿Son dos versiones del mismo contrato y mayor? */
export function sameSchemaFamily(a: string, b: string): boolean {
  const f = familyOf(a);
  return f !== undefined && f.family === familyOf(b)?.family;
}

const SCHEMA_MAPS = ["properties", "patternProperties", "$defs", "definitions", "dependentSchemas"];
const SCHEMA_LISTS = ["allOf", "anyOf", "oneOf", "prefixItems"];
const SCHEMA_VALUES = ["items", "contains", "not", "if", "then", "else", "propertyNames", "additionalProperties", "unevaluatedProperties", "unevaluatedItems"];

/**
 * El mismo esquema, como lo lee quien puede recibir un MINOR posterior al suyo: acepta las propiedades que no conoce y, en
 * un enum con `x-extensible-enum`, los valores que no conoce. Todo lo demás se exige igual. Recorre el esquema por sus
 * palabras clave y no a ciegas: un campo de `data` puede llamarse `enum`.
 */
export function readerSchema(schema: unknown): unknown {
  if (schema === null || typeof schema !== "object" || Array.isArray(schema)) return schema;
  const s = { ...(schema as Record<string, unknown>) };
  if (s.additionalProperties === false) delete s.additionalProperties;
  if (s.unevaluatedProperties === false) delete s.unevaluatedProperties;
  if (s["x-extensible-enum"] === true) delete s.enum;
  for (const k of SCHEMA_MAPS) {
    const v = s[k];
    if (v !== null && typeof v === "object") {
      s[k] = Object.fromEntries(Object.entries(v).map(([nombre, sub]) => [nombre, readerSchema(sub)]));
    }
  }
  for (const k of SCHEMA_LISTS) if (Array.isArray(s[k])) s[k] = (s[k] as unknown[]).map(readerSchema);
  for (const k of SCHEMA_VALUES) if (k in s) s[k] = readerSchema(s[k]);
  return s;
}

/**
 * Compila los validadores del bundle.
 *
 * `ajv` se resuelve por importación dinámica y es una dependencia OPCIONAL: L3 es
 * opt-in, así que su coste también debe serlo. Un servicio en L2 no debería arrastrar
 * un validador de JSON Schema que no va a ejecutar.
 */
export async function createValidator(options: ValidationOptions): Promise<Validator | null> {
  const mode = options.mode ?? "off";
  if (mode === "off") return null;

  if (!options.bundle) {
    throw new Error(
      `validation.mode = "${mode}" requiere validation.bundle. ` +
        `Genera el bundle con \`node scripts/bundle-schemas.mjs\` e impórtalo:\n` +
        `  import bundle from "./schemas/bundle.json" with { type: "json" };`,
    );
  }

  let Ajv: new (opts: object) => {
    compile: (s: object) => ((d: unknown) => boolean) & { errors?: Array<{ instancePath: string; message?: string }> | null };
  };
  try {
    // `ajv/dist/2020`, NO el export por defecto: los esquemas de flux declaran
    // `$schema: draft/2020-12` y el Ajv por defecto solo entiende draft-07. Compilar
    // uno con el otro no da un error de versión — da
    // `no schema with key or ref "…/draft/2020-12/schema"`, que no dice nada útil.
    const mod = await import("ajv/dist/2020.js" as string);
    Ajv = mod.default?.default ?? mod.default ?? mod.Ajv2020;
  } catch (cause) {
    throw new Error(
      `validation.mode = "${mode}" necesita el paquete "ajv" (build 2020-12), que es ` +
        `una dependencia opcional: L3 es opt-in, así que su coste también.\n` +
        `  npm install ajv\n` +
        `Causa: ${cause instanceof Error ? cause.message : String(cause)}`,
    );
  }

  // allErrors: un payload con tres campos mal debe reportar los tres. Reportar solo
  // el primero convierte arreglarlo en tres despliegues.
  const ajv = new Ajv({ allErrors: true, strict: false });
  // Otra instancia: el esquema de lectura conserva su `$id`, y ajv no admite dos con el mismo.
  const ajvLector = new Ajv({ allErrors: true, strict: false });
  const compila = (con: typeof ajv, schema: unknown): ValidateFn => {
    const fn = con.compile(schema as object);
    return (data) => {
      if (fn(data)) return null;
      return (fn.errors ?? []).map(
        (e) => `${e.instancePath || "(raíz)"} ${e.message ?? "inválido"}`,
      );
    };
  };
  const compiled = new Map<string, ValidateFn>();
  /** Contrato y mayor → su versión más alta del bundle, que es la que se usa para leer una que no está. */
  const familias = new Map<string, { uri: string; minor: number; patch: number }>();
  for (const [uri, schema] of Object.entries(options.bundle.schemas)) {
    compiled.set(uri, compila(ajv, schema));
    const f = familyOf(uri);
    if (!f) continue;
    const alta = familias.get(f.family);
    if (!alta || f.minor > alta.minor || (f.minor === alta.minor && f.patch > alta.patch)) {
      familias.set(f.family, { uri, minor: f.minor, patch: f.patch });
    }
  }
  const lectores = new Map<string, ValidateFn>();
  const lectorDe = (dataschema: string): ValidateFn | undefined => {
    const familia = familyOf(dataschema)?.family;
    const alta = familia === undefined ? undefined : familias.get(familia);
    if (!alta) return undefined;
    let fn = lectores.get(alta.uri);
    if (!fn) lectores.set(alta.uri, (fn = compila(ajvLector, readerSchema(options.bundle!.schemas[alta.uri]))));
    return fn;
  };

  const check: Validator["check"] = (event, subject, use = "write") => {
    const validate = compiled.get(event.dataschema) ?? (use === "read" ? lectorDe(event.dataschema) : undefined);
    if (!validate) return new SchemaNotFoundError(subject, event.dataschema);
    const errors = validate(event.data);
    return errors ? new SchemaValidationError(subject, event.dataschema, errors) : null;
  };

  const validar = (event: FluxEvent, subject: string, use: ValidationUse = "write"): void => {
    const err = check(event, subject, use);
    if (!err) return;
    if (mode === "strict") throw err;
    console.warn(
      err instanceof SchemaNotFoundError
        ? `[flux] sin esquema para ${subject} (${event.dataschema})`
        : `[flux] ${err.message}`,
    );
  };
  return Object.assign(validar, { mode, check }) as Validator;
}

/** Resuelve el `dataschema` de un subject desde el bundle. */
export function schemaUriFor(bundle: SchemaBundle, subject: string): string | undefined {
  return bundle.subjects[subject];
}

/** Resuelve el `dataschema` de un CONTRATO DE ESTADO desde el índice `state` del bundle. */
export function stateSchemaUriFor(bundle: SchemaBundle, contract: string): string | undefined {
  return bundle.state?.[contract];
}

/**
 * Resuelve el `dataschema` de una OPERACIÓN (`request` o `reply`) desde el índice `rpc` del bundle
 * (11-request-reply.md §11.1): **sin red**, y con la versión más alta de su mayor.
 */
export function rpcSchemaUriFor(
  bundle: SchemaBundle,
  operation: string,
  lado: "request" | "reply",
): string | undefined {
  return bundle.rpc?.[operation]?.[lado];
}
