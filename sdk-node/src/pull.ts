/**
 * El bucle de consumo, uno para eventos (`client.ts`) y estado (`state.ts`).
 * Contrato normativo: specification/03-delivery.md §2.3 y §2.5
 *
 * Por qué no `consumer.consume()` de la librería: pide 100 mensajes de golpe y los guarda en su cola, y `ack_wait` corre
 * **desde que salen del broker**. Con un handler de 0,8 s, el que espera en el puesto 38 ya ha caducado: el broker lo
 * reentrega y el handler lo ejecuta dos veces, sin que nada haya fallado (A-264). Ni siquiera con `max_messages: 1` se
 * evita, porque la librería vuelve a pedir en cuanto llega uno. Aquí se pide por lotes que quepan en ~1 s de trabajo, y
 * TODO lo que se tiene en la mano —no solo lo que ejecuta el handler— mantiene vivo su plazo con `WIP`.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import type { NatsConnection } from "@nats-io/transport-node";
import type { ConsumerConfig, ConsumerMessages, JetStreamClient, JsMsg } from "@nats-io/jetstream";

import { ConsumerConfigMismatchError } from "./client-errors.js";
import { CONSUMER_DEFAULTS, PULL_DEFAULTS } from "./protocol.js";

const motivoDe = (e: unknown) => (e instanceof Error ? e.message : String(e));

/** Espera que no retiene el proceso: un servicio que se cierra no debe quedarse por un reintento. */
export const dormirSinRetener = (ms: number) => new Promise<void>((r) => void setTimeout(r, ms).unref());

/**
 * Requisito L2: verificar que el servidor aplicó lo que se le pidió, y que un durable que ya existía es el que se cree.
 * Es la única defensa contra las sobrescrituras silenciosas (03-delivery.md §2.1) y contra dos suscripciones que
 * comparten durable por error: con otro `filter_subject`, la segunda recibía los eventos de la primera y los suyos no
 * llegaban a nadie (A-262).
 */
export function assertConfigHonored(
  durable: string,
  requested: Partial<ConsumerConfig>,
  effective: Partial<ConsumerConfig>,
  /** `deliver_policy` solo se exige cuando importa: el estado siempre, y un evento si quien se suscribe la pidió. */
  opts: { deliverPolicy: boolean },
): void {
  const diffs: Array<{ field: string; requested: unknown; effective: unknown }> = [];
  const campos = ["ack_wait", "max_deliver", "max_ack_pending", ...(opts.deliverPolicy ? ["deliver_policy"] : [])] as const;
  for (const f of campos as readonly (keyof ConsumerConfig)[]) {
    if (effective[f] !== undefined && effective[f] !== requested[f]) {
      diffs.push({ field: f, requested: requested[f], effective: effective[f] });
    }
  }
  const reqB = requested.backoff ?? [];
  const effB = effective.backoff ?? [];
  if (effB.length !== reqB.length || effB.some((v, i) => v !== reqB[i])) {
    diffs.push({ field: "backoff", requested: reqB, effective: effB });
  }
  const filtros = effective.filter_subjects ?? [];
  const filtro = effective.filter_subject ?? (filtros.length === 1 ? filtros[0] : undefined);
  if (filtro !== requested.filter_subject || filtros.length > 1) {
    diffs.push({ field: "filter_subject", requested: requested.filter_subject, effective: filtro ?? filtros });
  }
  if (diffs.length > 0) throw new ConsumerConfigMismatchError(durable, diffs);
}

/**
 * El tamaño del siguiente lote: lo que cabe en ~1 s de trabajo según lo que viene tardando el handler. 1 mientras no se
 * sabe: el primer mensaje de un handler de 20 s no debe llegar acompañado de otros 99.
 */
export function nextBatch(avgMs: number | undefined): number {
  if (avgMs === undefined) return PULL_DEFAULTS.initialBatch;
  return Math.min(PULL_DEFAULTS.maxBatch, Math.max(1, Math.floor(PULL_DEFAULTS.targetBatchMs / Math.max(avgMs, 0.001))));
}

export interface PullLoopOptions {
  readonly nc: NatsConnection;
  readonly js: JetStreamClient;
  readonly stream: string;
  readonly durable: string;
  /** Qué se consume, para el log: «la suscripción a pedidos.pedido.v1.creado». */
  readonly que: string;
  readonly logger: Pick<Console, "warn" | "error"> | undefined;
  /** Procesa UN mensaje y lo resuelve (`ack`, `nak`, `term`), o lo deja sin resolver para que se reentregue. */
  dispatch(m: JsMsg): Promise<void>;
  /** Comprueba el durable al reabrir: uno recreado con otro filtro entregaría lo que no se pidió, sin error. */
  verify(effective: ConsumerConfig): void;
}

/** Lo que se espera a los mensajes que el broker ya envió cuando se deja de pedir: un viaje de ida y vuelta, con tope. */
const IN_FLIGHT_WAIT_MS = 2_000;

function devuelve(m: JsMsg): void {
  try {
    m.nak();
  } catch {
    /* sin conexión no hay a quién devolverlo: caducará su ack_wait */
  }
}

/** El bucle que ejecuta el código actual: quien se para a sí mismo desde su handler no debe esperarse a sí mismo. */
const enCurso = new AsyncLocalStorage<PullLoop>();

export class PullLoop {
  readonly #o: PullLoopOptions;
  /** Entregados por el broker y aún sin empezar. */
  #held: JsMsg[] = [];
  #active: { m: JsMsg; done: Promise<void> } | undefined;
  #current: ConsumerMessages | undefined;
  #avgMs: number | undefined;
  #stopped = false;
  #stopping: Promise<void> | undefined;
  /** Termina cuando se ha leído todo lo que la petición en curso llegó a recibir. */
  #leyendo: Promise<void> | undefined;
  #despierta: () => void = () => {};
  #wip: ReturnType<typeof setInterval> | undefined;

  constructor(options: PullLoopOptions) {
    this.#o = options;
  }

  get stopped(): boolean {
    return this.#stopped;
  }

  /** Abre el consumo. El primer pull sale en este mismo turno, para que quien llama pueda comprobar si se lo deniegan. */
  async start(): Promise<void> {
    const consumer = await this.#o.js.consumers.get(this.#o.stream, this.#o.durable);
    if (this.#stopped) return;
    // Cada ack_wait/2 y por TODO lo que hay en la mano: ningún mensaje pasa más de medio plazo sin renovarse.
    this.#wip = setInterval(() => this.#extiende(), CONSUMER_DEFAULTS.ackWaitMs / 2);
    this.#wip.unref();
    void this.#run(consumer);
  }

  /**
   * Para de forma ordenada (03-delivery.md §2.5): no pide más, devuelve lo que tenía sin empezar para que otra copia lo
   * tome ya, y espera al handler en curso y a su `ack`. Con tope: un handler colgado no debe impedir un despliegue.
   */
  stop(maxWaitMs: number = PULL_DEFAULTS.shutdownWaitMs): Promise<void> {
    this.#stopping ??= this.#stop(maxWaitMs);
    return this.#stopping;
  }

  async #stop(maxWaitMs: number): Promise<void> {
    this.#stopped = true;
    // El broker deja de entregar ANTES de recibir los `nak`: al revés, nos devolvería a nosotros lo que soltamos.
    const enCamino = this.#abandona();
    for (const m of this.#held.splice(0)) devuelve(m);
    this.#despierta();
    const activo = this.#active;
    if (activo && enCurso.getStore() !== this) {
      let tope: ReturnType<typeof setTimeout> | undefined;
      const agotado = new Promise<"agotado">((r) => (tope = setTimeout(() => r("agotado"), maxWaitMs)));
      const r = await Promise.race([activo.done, agotado]);
      clearTimeout(tope);
      if (r === "agotado") {
        this.#o.logger?.warn(
          `[flux] el handler de ${this.#o.que} sigue en marcha ${maxWaitMs} ms después de pedir la parada: se cierra sin ` +
            `esperarlo. Si no llega a confirmar, el mensaje se reentregará (03-delivery.md §2.5).`,
        );
      }
    }
    await enCamino;
    if (this.#wip) clearInterval(this.#wip);
  }

  /**
   * Deja de pedir y espera a lo que ya viaja: el broker lo dio por entregado, y si nadie lo devuelve no lo recibe otra copia
   * hasta que caduca su `ack_wait`, 30 s. `messages.stop()` a secas deja de escuchar en el acto y lo pierde de vista.
   *
   * La suscripción de la petición no es pública en la librería. Si una versión futura la cambia, se para sin esperar, que es
   * lo que había; `entrega.test.ts` lo detecta.
   */
  async #abandona(): Promise<void> {
    const messages = this.#current;
    if (!messages) return;
    const sub = (messages as unknown as { sub?: { drain?: () => Promise<void> } }).sub;
    let tope: ReturnType<typeof setTimeout> | undefined;
    try {
      // Sin conexión no hay vuelta que esperar.
      await Promise.race([sub?.drain?.(), new Promise((r) => (tope = setTimeout(r, IN_FLIGHT_WAIT_MS)))]);
    } catch {
      /* ya estaba cerrada */
    }
    clearTimeout(tope);
    messages.stop();
    await this.#leyendo;
  }

  #extiende(): void {
    for (const m of this.#active ? [this.#active.m, ...this.#held] : this.#held) {
      try {
        m.working();
      } catch {
        /* ya está resuelto, o no hay conexión */
      }
    }
  }

  async #run(primero: Awaited<ReturnType<JetStreamClient["consumers"]["get"]>>): Promise<void> {
    let consumer: typeof primero | null = primero;
    while (consumer && !this.#stopped) {
      let fallo: unknown;
      try {
        const messages = await consumer.fetch({
          max_messages: nextBatch(this.#avgMs),
          expires: PULL_DEFAULTS.expiresMs,
          idle_heartbeat: PULL_DEFAULTS.heartbeatMs,
        });
        this.#current = messages;
        if (this.#stopped) {
          messages.stop();
          return;
        }
        fallo = await this.#lote(messages);
      } catch (e) {
        fallo = e;
      }
      if (fallo === undefined || this.#stopped) continue;
      if (this.#o.nc.isClosed()) {
        this.#o.logger?.error(`[flux] ${this.#o.que} deja de consumir: la conexión se cerró sin pedirlo (${motivoDe(fallo)}).`);
        return;
      }
      consumer = await this.#reopen(fallo);
    }
  }

  /** Consume un lote. Devuelve el error con el que terminó la petición, si terminó con uno. */
  async #lote(messages: ConsumerMessages): Promise<unknown> {
    let abierto = true;
    let fallo: unknown;
    // Se vacía la cola de la librería en la nuestra en cuanto llega: lo que se quedara allí no recibiría WIP ni se
    // podría devolver al parar.
    this.#leyendo = (async () => {
      try {
        for await (const m of messages) {
          if (this.#stopped) {
            devuelve(m);
            continue;
          }
          this.#held.push(m);
          this.#despierta();
        }
      } catch (e) {
        fallo = e;
      }
      abierto = false;
      this.#despierta();
    })();

    for (;;) {
      const m = this.#stopped ? undefined : this.#held.shift();
      if (m) {
        await this.#uno(m);
        continue;
      }
      if (this.#stopped || !abierto) return fallo;
      await new Promise<void>((r) => (this.#despierta = r));
    }
  }

  async #uno(m: JsMsg): Promise<void> {
    const inicio = performance.now();
    const done = enCurso.run(this, async () => {
      try {
        await this.#o.dispatch(m);
      } catch (e) {
        // Un fallo inesperado del despacho no puede romper el bucle: un consumidor muerto con la conexión viva parece
        // sano, y es peor que uno que se cae.
        this.#o.logger?.error(
          `[flux] fallo inesperado despachando ${this.#o.que}: ${motivoDe(e)}. El mensaje no se confirma y será reentregado.`,
        );
      }
    });
    this.#active = { m, done };
    await done;
    this.#active = undefined;
    const ms = performance.now() - inicio;
    // Media móvil: reacciona en pocos mensajes a un handler que se vuelve lento, sin que uno solo decida el lote.
    this.#avgMs = this.#avgMs === undefined ? ms : this.#avgMs * 0.7 + ms * 0.3;
  }

  /**
   * El consumo se ha interrumpido con la conexión viva: el durable se borró (`flux state resync`, un operador), el stream
   * cambió de líder, JetStream no contesta… Se vuelve a abrir con espera creciente (100 ms … 5 s) y **diciéndolo**: con la
   * librería sola eran 43 s de silencio al borrar el durable (A-78), y con eventos, para siempre.
   *
   * Solo usa `CONSUMER.INFO`, que el servicio ya tiene: recrear el durable es cosa de operación (06-security.md §3.6).
   */
  async #reopen(causa: unknown): Promise<Awaited<ReturnType<JetStreamClient["consumers"]["get"]>> | null> {
    const { logger, durable, stream, que } = this.#o;
    let motivo = motivoDe(causa);
    const borrado = /consumer deleted|no responders|consumer not found/i.test(motivo);
    logger?.warn(
      borrado
        ? `[flux] el durable ${durable} se borró con ${que} en marcha (${motivo}): se vuelve a abrir el consumo cuando exista de nuevo.`
        : `[flux] se interrumpió el consumo de ${que} (${durable}): ${motivo}. Se vuelve a abrir.`,
    );
    for (let intento = 1; !this.#stopped && !this.#o.nc.isClosed(); intento++) {
      try {
        const consumer = await this.#o.js.consumers.get(stream, durable); // CONSUMER.INFO
        this.#o.verify((await consumer.info(true)).config);
        logger?.warn(`[flux] consumo de ${durable} reabierto (intento ${intento}).`);
        return consumer;
      } catch (e) {
        // Se avisa la primera vez, cada 10 intentos y SIEMPRE que la causa cambia: un durable recreado con otra
        // configuración no es «aún no existe».
        const m = motivoDe(e);
        if (intento === 1 || intento % 10 === 0 || m !== motivo) {
          logger?.warn(`[flux] no se pudo reabrir el consumo de ${durable} (intento ${intento}): ${m}. Se reintenta.`);
          motivo = m;
        }
        await dormirSinRetener(Math.min(5_000, 100 * 2 ** Math.min(intento - 1, 6)));
      }
    }
    // Que un reintento que se detiene no sea indistinguible de uno que sigue colgado.
    if (this.#stopped) logger?.warn(`[flux] ${que} se detuvo sin haber podido reabrir el consumo de ${durable}`);
    return null;
  }
}
