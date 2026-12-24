//! El código del usuario que el SDK llama mientras resuelve un evento —métricas, avisos y reglas del clasificador— no decide qué pasa
//! con ese evento: si entra en pánico, se dice en el log y el evento sigue su curso — 04-errors.md §3.2.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::client::{ConnectOptions, LogFn, LogLevel};
use crate::metrics::{
    ConnectionState, ConsumeOutcome, DlqReasonLabel, MetricsSink, PublishOutcome, RpcClientOutcome,
    RpcRole, RpcServerOutcome, StateWriteOutcome,
};

struct Guard {
    logger: Option<LogFn>,
    panics: AtomicU64,
}

impl Guard {
    fn new(logger: Option<&LogFn>) -> Self {
        Self {
            logger: logger.cloned(),
            panics: AtomicU64::new(0),
        }
    }

    /// `None` si `f` entró en pánico: para una regla del clasificador, eso es ceder.
    fn run<R>(&self, name: &str, f: impl FnOnce() -> R) -> Option<R> {
        if let Ok(r) = catch_unwind(AssertUnwindSafe(f)) {
            return Some(r);
        }
        // Una métrica rota falla en cada evento: el primer aviso basta, y uno de cada mil recuerda que sigue rota.
        if self.panics.fetch_add(1, Ordering::Relaxed).rem_euclid(1000) == 0 {
            if let Some(logger) = &self.logger {
                logger(
                    LogLevel::Error,
                    &format!(
                        "[flux] {name} entró en pánico y se ignora (el evento sigue su curso)"
                    ),
                );
            }
        }
        None
    }
}

/// Aísla todo ese código, de una vez, al conectar.
pub(crate) fn isolate(opts: &mut ConnectOptions) {
    let logger = opts.logger.clone();
    if let Some(sink) = opts.metrics.take() {
        opts.metrics = Some(Arc::new(Metrics {
            sink,
            guard: Guard::new(logger.as_ref()),
        }));
    }
    if let Some(f) = opts.on_poison.take() {
        let guard = Guard::new(logger.as_ref());
        opts.on_poison = Some(Arc::new(move |i| {
            guard.run("on_poison", || f(i));
        }));
    }
    if let Some(f) = opts.on_dlq.take() {
        let guard = Guard::new(logger.as_ref());
        opts.on_dlq = Some(Arc::new(move |i| {
            guard.run("on_dlq", || f(i));
        }));
    }
    for (n, rule) in std::mem::take(&mut opts.classifier.rules)
        .into_iter()
        .enumerate()
    {
        let guard = Guard::new(logger.as_ref());
        opts.classifier.rules.push(Box::new(move |e| {
            guard
                .run(&format!("la regla {n} del clasificador"), || rule(e))
                .flatten()
        }));
    }
}

struct Metrics {
    sink: Arc<dyn MetricsSink>,
    guard: Guard,
}

impl Metrics {
    fn run(&self, name: &str, f: impl FnOnce(&dyn MetricsSink)) {
        self.guard.run(name, || f(self.sink.as_ref()));
    }
}

impl MetricsSink for Metrics {
    fn event_published(&self, subject: &str, outcome: PublishOutcome) {
        self.run("event_published", |m| m.event_published(subject, outcome));
    }
    fn event_consumed(&self, subject: &str, consumer: &str, outcome: ConsumeOutcome) {
        self.run("event_consumed", |m| {
            m.event_consumed(subject, consumer, outcome);
        });
    }
    fn handler_duration(&self, subject: &str, consumer: &str, seconds: f64) {
        self.run("handler_duration", |m| {
            m.handler_duration(subject, consumer, seconds);
        });
    }
    fn event_dlq(&self, subject: &str, consumer: &str, reason: DlqReasonLabel, code: &str) {
        self.run("event_dlq", |m| {
            m.event_dlq(subject, consumer, reason, code);
        });
    }
    fn event_retried(&self, subject: &str, consumer: &str, attempt: u32) {
        self.run("event_retried", |m| {
            m.event_retried(subject, consumer, attempt);
        });
    }
    fn consumer_pending(&self, subject: &str, consumer: &str, pending: u64) {
        self.run("consumer_pending", |m| {
            m.consumer_pending(subject, consumer, pending);
        });
    }
    fn connection_state(&self, state: ConnectionState) {
        self.run("connection_state", |m| m.connection_state(state));
    }
    fn state_write(&self, contract: &str, outcome: StateWriteOutcome) {
        self.run("state_write", |m| m.state_write(contract, outcome));
    }
    fn rpc_client_request(&self, operation: &str, outcome: RpcClientOutcome) {
        self.run("rpc_client_request", |m| {
            m.rpc_client_request(operation, outcome);
        });
    }
    fn rpc_server_request(&self, operation: &str, outcome: RpcServerOutcome) {
        self.run("rpc_server_request", |m| {
            m.rpc_server_request(operation, outcome);
        });
    }
    fn rpc_duration(&self, operation: &str, role: RpcRole, seconds: f64) {
        self.run("rpc_duration", |m| {
            m.rpc_duration(operation, role, seconds);
        });
    }
}
