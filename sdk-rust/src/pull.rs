//! El bucle de consumo, **uno solo** para los eventos y para el estado — 03-delivery.md §2.3 y §2.5.
//!
//! Tres cosas que un `consumer.messages()` a secas no da:
//!
//! - **Pedir solo lo que se va a procesar ya.** `ack_wait` corre desde que el mensaje sale del
//!   broker: pedir 200 y procesar de uno en uno reentregaba lo que esperaba en el cliente, sin que
//!   nada hubiera fallado (A-264). El lote se ajusta a ~1 s de trabajo.
//! - **`WIP` por todo lo que se tiene en la mano**, no solo por lo que ejecuta el handler.
//! - **Reabrir** si el durable desaparece, avisando, y **parar en orden** (A-265 a A-268).

use std::collections::VecDeque;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::time::{Duration, Instant};

use async_nats::jetstream::{self, consumer, AckKind, Message};
use futures::{FutureExt, StreamExt};
use tokio::sync::watch;

use crate::client::{connect_backoff, Bus, LogLevel};
use crate::errors::FluxError;

/// Lote máximo — `protocol.json` → `consumer.pull.maxBatch`.
const MAX_BATCH: u128 = 100;
/// Cuánto trabajo cabe en un lote.
const TARGET_BATCH: Duration = Duration::from_secs(1);
/// Cuánto guarda el broker una petición sin contestar. Corto a propósito: si la petición se pierde
/// en una reconexión, el consumo se detiene como mucho este tiempo (más el margen del cliente).
const PULL_EXPIRES: Duration = Duration::from_secs(5);
/// Lo que se espera, al parar, a los mensajes que el broker ya envió.
const IN_FLIGHT_WAIT: Duration = Duration::from_secs(2);
/// Tope de la parada ordenada — `protocol.json` → `consumer.shutdown.maxWaitMs`.
pub(crate) const SHUTDOWN_WAIT: Duration = Duration::from_secs(25);

pub(crate) type PullConsumer = consumer::Consumer<consumer::pull::Config>;
pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Lo que hay que hacer con un mensaje cuando su despacho termina. Lo ejecuta el bucle y no quien
/// despacha: mientras se despacha (incluida la publicación en la DLQ) el mensaje sigue «en la mano»
/// y con `WIP`, y ningún `WIP` debe salir **después** de un `nak`, que anularía su retraso.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disposition {
    Ack,
    Nak(Option<Duration>),
    Term,
    /// Ni se confirma ni se rechaza: volverá cuando venza `ack_wait`.
    Leave,
}

/// Lo que cambia de un consumidor de eventos a uno de estado.
pub(crate) trait Sink: Send + Sync {
    /// Despacha un mensaje. `stop` avisa de que el servicio está parando.
    fn dispatch<'a>(
        &'a self,
        msg: &'a Message,
        stop: watch::Receiver<bool>,
    ) -> BoxFuture<'a, Disposition>;

    /// Vuelve a consultar el durable por su nombre y comprueba su configuración.
    fn reopen(&self) -> BoxFuture<'_, Result<PullConsumer, FluxError>>;

    /// Después de confirmar (o no) un mensaje: para lo que depende de que ya haya terminado.
    fn settled(&self, _msg: &Message) {}

    /// Cómo llamar a este consumo en el log: `watch de state.…`, `consumo de …`.
    fn label(&self) -> String;
}

/// Cuántos mensajes pedir, según lo que viene tardando cada uno.
#[derive(Debug, Default)]
pub(crate) struct Sizer {
    average: Option<Duration>,
}

impl Sizer {
    pub(crate) fn batch(&self) -> usize {
        match self.average {
            None => 1,
            Some(d) => {
                let n = TARGET_BATCH.as_nanos() / d.as_nanos().max(1);
                usize::try_from(n.clamp(1, MAX_BATCH)).unwrap_or(1)
            }
        }
    }

    pub(crate) fn observe(&mut self, took: Duration) {
        // Un handler que de pronto se vuelve lento pesa entero y enseguida; uno que se acelera,
        // poco a poco: pedir de más es lo que cuesta caro.
        self.average = Some(match self.average {
            Some(a) if took <= a => (a * 4 + took) / 5,
            _ => took,
        });
    }
}

/// Espera a que se pida parar. Un emisor soltado **no** es pedir parar (ver
/// [`crate::Subscription`]).
pub(crate) async fn stopped(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|s| *s).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Una petición de lote en curso.
///
/// Es el `Batch` de `async-nats` con lo único que le falta: poder **dejar de pedir sin dejar de
/// escuchar** ([`abandon`]). Soltar un `Batch` cancela la suscripción en el acto, y lo que el broker
/// ya había enviado y aún viajaba se queda sin dueño hasta que vence su `ack_wait`, 30 s.
struct Pull {
    subscriber: async_nats::Subscriber,
    context: jetstream::Context,
    left: usize,
    /// El broker avisa cuando la petición caduca; esto es por si ese aviso se pierde.
    lost: Pin<Box<tokio::time::Sleep>>,
}

type PullError = Box<dyn std::error::Error + Send + Sync>;

impl Pull {
    async fn open(bus: &Bus, consumer: &PullConsumer, size: usize) -> Result<Self, PullError> {
        let client = &bus.inner.client;
        let inbox = async_nats::Subject::from(client.new_inbox());
        let subscriber = client.subscribe(inbox.clone()).await?;
        let config = consumer::pull::BatchConfig {
            batch: size,
            expires: Some(PULL_EXPIRES),
            ..Default::default()
        };
        consumer.request_batch(config, inbox).await?;
        Ok(Self {
            subscriber,
            context: bus.inner.js.clone(),
            left: size,
            lost: Box::pin(tokio::time::sleep(PULL_EXPIRES + Duration::from_secs(5))),
        })
    }

    /// El siguiente mensaje. `None`: la petición ha terminado, servida o caducada.
    async fn next(&mut self) -> Option<Result<Message, PullError>> {
        use async_nats::StatusCode;
        while self.left > 0 {
            let message = tokio::select! {
                m = self.subscriber.next() => m?,
                () = &mut self.lost => return None,
            };
            match message.status.unwrap_or(StatusCode::OK) {
                StatusCode::OK => {
                    self.left -= 1;
                    return Some(Ok(Message {
                        message,
                        context: self.context.clone(),
                    }));
                }
                StatusCode::IDLE_HEARTBEAT => {}
                // Caducada, o sin nada que dar.
                StatusCode::TIMEOUT | StatusCode::NOT_FOUND => return None,
                status => {
                    self.left = 0;
                    let why = message.description.unwrap_or_default();
                    return Some(Err(format!("el broker contestó {status}: {why}").into()));
                }
            }
        }
        None
    }
}

/// Deja de pedir y recoge en `queue` lo que el broker ya había enviado.
///
/// Se sigue escuchando mientras una consulta va y vuelve por la misma conexión: lo que el broker
/// envió antes de contestarla llega antes que la respuesta. (`Subscriber::drain()` no sirve: en
/// `async-nats` 0.50 suelta la suscripción sin esperar al `PONG`.) La baja va **antes** de los
/// `nak`: al revés, el broker nos devolvería a nosotros lo que soltamos.
async fn abandon<S: Sink>(
    bus: &Bus,
    sink: &S,
    batch: &mut Option<Pull>,
    queue: &mut VecDeque<Message>,
) {
    let Some(mut pull) = batch.take() else { return };
    if bus.is_connected() {
        let round_trip = tokio::time::timeout(IN_FLIGHT_WAIT, sink.reopen());
        tokio::pin!(round_trip);
        loop {
            tokio::select! {
                biased;
                item = pull.next() => match item {
                    Some(Ok(m)) => queue.push_back(m),
                    _ => break,
                },
                _ = &mut round_trip => break,
            }
        }
    }
    let _ = pull.subscriber.unsubscribe().await;
}

/// El bucle de un consumidor, hasta que se pide parar.
// Un solo bucle a propósito: la cola, el WIP y la parada comparten estado y partirlo lo escondería.
#[allow(clippy::too_many_lines)]
pub(crate) async fn run<S: Sink>(
    bus: Bus,
    mut consumer: PullConsumer,
    ack_wait: Duration,
    durable: String,
    sink: S,
    mut stop: watch::Receiver<bool>,
) {
    let mut queue: VecDeque<Message> = VecDeque::new();
    let mut batch: Option<Pull> = None;
    let mut sizer = Sizer::default();
    let mut wip = tokio::time::interval(ack_wait / 2);
    wip.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Fallos seguidos al pedir: para no girar en vacío y para no llenar el log.
    let mut failures: u32 = 0;

    while !*stop.borrow() {
        if let Some(msg) = queue.pop_front() {
            let started = Instant::now();
            let disposition = {
                // Sin este `catch_unwind`, un pánico fuera del handler rompería el bucle y el
                // consumidor dejaría de consumir en silencio.
                let work = AssertUnwindSafe(sink.dispatch(&msg, stop.clone())).catch_unwind();
                tokio::pin!(work);
                let mut stop_rx = stop.clone();
                let mut draining = false;
                let deadline = tokio::time::sleep(Duration::MAX / 2);
                tokio::pin!(deadline);
                loop {
                    tokio::select! {
                        result = &mut work => break result.unwrap_or_else(|_| {
                            bus.log(LogLevel::Error, &format!(
                                "pánico despachando en `{durable}`. El mensaje no se confirma y \
                                 será reentregado; el consumo continúa."
                            ));
                            Disposition::Leave
                        }),
                        // Lo que va llegando del lote hay que tenerlo en cuenta YA, para darle WIP.
                        item = next_of(&mut batch), if batch.is_some() => match item {
                            Some(Ok(m)) => queue.push_back(m),
                            Some(Err(e)) => {
                                bus.log(LogLevel::Warn, &format!("error leyendo de `{durable}`: {e}"));
                                batch = None;
                            }
                            None => batch = None,
                        },
                        _ = wip.tick() => {
                            let _ = msg.ack_with(AckKind::Progress).await;
                            for held in &queue {
                                let _ = held.ack_with(AckKind::Progress).await;
                            }
                        }
                        () = stopped(&mut stop_rx), if !draining => {
                            draining = true;
                            abandon(&bus, &sink, &mut batch, &mut queue).await;
                            deadline.as_mut().reset(tokio::time::Instant::now() + SHUTDOWN_WAIT);
                        }
                        // El handler no termina a tiempo: lo que no ha empezado no tiene por qué
                        // esperarle.
                        () = &mut deadline, if draining && !queue.is_empty() => {
                            nak_all(&mut queue).await;
                        }
                    }
                }
            };
            settle(&msg, disposition).await;
            sink.settled(&msg);
            sizer.observe(started.elapsed());
            continue;
        }

        if batch.is_none() {
            if failures > 0 || !bus.is_connected() {
                // Sin conexión no se pide: las peticiones se encolarían y el broker entregaría a
                // un inbox que ya nadie lee, gastando entregas.
                tokio::select! {
                    () = stopped(&mut stop) => break,
                    () = tokio::time::sleep(connect_backoff(failures.max(1))) => {}
                }
                if !bus.is_connected() {
                    failures = failures.saturating_add(1);
                    continue;
                }
            }
            match Pull::open(&bus, &consumer, sizer.batch()).await {
                Ok(b) => batch = Some(b),
                Err(e) => {
                    recover(
                        &bus,
                        &sink,
                        &durable,
                        &mut consumer,
                        &mut failures,
                        e.to_string(),
                        &mut stop,
                    )
                    .await;
                }
            }
            continue;
        }

        tokio::select! {
            () = stopped(&mut stop) => {}
            item = next_of(&mut batch) => match item {
                Some(Ok(m)) => {
                    failures = 0;
                    queue.push_back(m);
                }
                Some(Err(e)) => {
                    batch = None;
                    recover(&bus, &sink, &durable, &mut consumer, &mut failures, e.to_string(), &mut stop).await;
                }
                None => {
                    failures = 0;
                    batch = None;
                }
            },
        }
    }

    // Parada: dejar de pedir y devolver lo pedido sin empezar, para que otra copia lo tome ya.
    abandon(&bus, &sink, &mut batch, &mut queue).await;
    nak_all(&mut queue).await;
}

async fn next_of(batch: &mut Option<Pull>) -> Option<Result<Message, PullError>> {
    match batch {
        Some(pull) => pull.next().await,
        None => std::future::pending().await,
    }
}

async fn nak_all(queue: &mut VecDeque<Message>) {
    for m in queue.drain(..) {
        let _ = m.ack_with(AckKind::Nak(None)).await;
    }
}

async fn settle(msg: &jetstream::Message, disposition: Disposition) {
    let _ = match disposition {
        Disposition::Ack => msg.ack().await,
        Disposition::Nak(delay) => msg.ack_with(AckKind::Nak(delay)).await,
        Disposition::Term => msg.ack_with(AckKind::Term).await,
        Disposition::Leave => Ok(()),
    };
}

/// Pedir falló: avisar y **volver a consultar el durable**, con espera creciente, hasta que
/// conteste o se pida parar. Un consumidor que deja de recibir sin decirlo es indistinguible de uno
/// sano (A-265).
async fn recover<S: Sink>(
    bus: &Bus,
    sink: &S,
    durable: &str,
    consumer: &mut PullConsumer,
    failures: &mut u32,
    error: String,
    stop: &mut watch::Receiver<bool>,
) {
    *failures = failures.saturating_add(1);
    if *failures == 1 || failures.is_multiple_of(10) {
        let what = if error.contains("Consumer Deleted") {
            format!(
                "el durable `{durable}` se borró con el {} abierto (¿`flux state resync`?)",
                sink.label()
            )
        } else {
            format!("no se pudo pedir mensajes de `{durable}`: {error}")
        };
        bus.log(
            LogLevel::Warn,
            &format!("{what}: se vuelve a abrir el consumo cuando conteste"),
        );
    }
    let mut attempt: u32 = 0;
    let mut last_reason = String::new();
    while !*stop.borrow() {
        attempt = attempt.saturating_add(1);
        match sink.reopen().await {
            Ok(reopened) => {
                *consumer = reopened;
                if *failures == 1 || attempt > 1 {
                    bus.log(
                        LogLevel::Warn,
                        &format!("consumo de `{durable}` reabierto (intento {attempt})"),
                    );
                }
                return;
            }
            Err(e) => {
                // Se avisa la primera vez, cada 10 intentos y SIEMPRE que la causa cambia: un
                // durable recreado con otra configuración no es «aún no existe».
                let reason = crate::errors::describe(&e);
                if attempt == 1 || attempt.is_multiple_of(10) || reason != last_reason {
                    bus.log(
                        LogLevel::Warn,
                        &format!(
                            "no se pudo reabrir el consumo de `{durable}` (intento {attempt}): \
                             {reason}. Se reintenta"
                        ),
                    );
                    last_reason = reason;
                }
            }
        }
        tokio::select! {
            () = stopped(stop) => {}
            () = tokio::time::sleep(connect_backoff(attempt)) => {}
        }
    }
    bus.log(
        LogLevel::Warn,
        &format!(
            "el {} se detuvo sin haber podido reabrir el consumo de `{durable}`",
            sink.label()
        ),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn el_lote_cabe_en_un_segundo_de_trabajo() {
        let mut s = Sizer::default();
        assert_eq!(s.batch(), 1, "sin medida, de uno en uno");
        s.observe(Duration::from_micros(10));
        assert_eq!(s.batch(), 100, "nunca más de 100");
        s.observe(Duration::from_millis(250));
        assert_eq!(
            s.batch(),
            4,
            "un handler que se vuelve lento pesa enseguida"
        );
        s.observe(Duration::from_secs(8));
        assert_eq!(s.batch(), 1);
        for _ in 0..40 {
            s.observe(Duration::from_millis(100));
        }
        assert!((9..=10).contains(&s.batch()), "{}", s.batch());
    }
}
