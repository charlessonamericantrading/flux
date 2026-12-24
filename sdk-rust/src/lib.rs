//! Cliente Rust del **flux Event Protocol v1** — CloudEvents 1.0 sobre NATS JetStream.
//! Nivel de conformidad objetivo: **L2**.
//!
//! El contrato normativo vive en `specification/` del repositorio; si algo de esta
//! documentación diverge de la spec, manda la spec.
//!
//! # Publicar
//!
//! ```no_run
//! use serde::Serialize;
//!
//! #[derive(Serialize)]
//! #[serde(rename_all = "camelCase")]
//! struct PedidoCreado {
//!     pedido_id: String,
//!     aggregate_version: u64,
//!     total_cents: i64,
//!     moneda: String,
//! }
//!
//! # async fn ejemplo() -> Result<(), flux::FluxError> {
//! let bus = flux::connect(
//!     flux::ConnectOptions::new("nats://localhost:4222", "pedidos-api", "produccion", "3.4.1")
//!         .with_tenant_id("acme")
//!         .with_schema_base_url("https://schemas.internal"),
//! )
//! .await?;
//!
//! bus.publish_with(
//!     "pedidos.pedido.v1.creado",
//!     &PedidoCreado {
//!         pedido_id: "ped-123".into(),
//!         aggregate_version: 1,
//!         total_cents: 9990,
//!         moneda: "EUR".into(),
//!     },
//!     flux::PublishOptions::default().with_aggregate_id("ped-123"),
//! )
//! .await?;
//! # Ok(()) }
//! ```
//!
//! **Solo escribes subject, `data` y opcionalmente el `aggregate_id`.** El SDK rellena
//! `id` (UUIDv7), `source`, `time`, `specversion`, `type`, `dataschema`, `correlationid`,
//! `causationid`, `producerversion` y `traceparent`. Si tu código asigna alguno de esos a
//! mano, está mal — 01-envelope.md §5.
//!
//! # Consumir
//!
//! ```no_run
//! # async fn ejemplo(bus: flux::Bus) -> Result<(), flux::FluxError> {
//! # async fn ya_procesado(_: &str) -> bool { false }
//! # async fn hacer_el_trabajo() -> Result<(), std::io::Error> { Ok(()) }
//! let sub = bus
//!     .subscribe("pedidos.pedido.v1.creado", |evento: flux::Event, _entrega| async move {
//!         // Idempotencia: OBLIGATORIA. La garantía es at-least-once y los duplicados
//!         // llegan — no son un fallo (03-delivery.md §1).
//!         if ya_procesado(&evento.id).await {
//!             return Ok(());
//!         }
//!         hacer_el_trabajo()
//!             .await
//!             .map_err(|e| flux::FluxError::retryable("proveedor caído").with_source(e))?;
//!         Ok(()) // Ok(()) == ack explícito
//!     })
//!     .await?;
//!
//! sub.unsubscribe();
//! # Ok(()) }
//! ```
//!
//! # Estado replicado
//!
//! El **valor actual** de un agregado, que su dueño publica y los demás observan —sustituye a
//! `GET /clientes/123` y a la carga inicial—: [`Bus::state`], `put`, `delete`, `get` y `watch`.
//! Extensión opcional de v1.1; ver [`state`] y `specification/10-state.md`.
//!
//! # Petición/respuesta
//!
//! Una **orden** o un **cálculo** con respuesta inmediata entre dos servicios, por core NATS y sin
//! HTTP: [`Bus::request`] y [`Bus::respond`]. Un dato que guarda otro sistema **no** es esto: es
//! estado. Extensión opcional de v1.1; ver [`rpc`] y `specification/11-request-reply.md`.
//!
//! # Las cuatro reglas que no se negocian
//!
//! 1. **Nunca inventes un subject.** `<dominio>.<agregado>.v<major>.<evento>`, 4 tokens,
//!    minúsculas, evento en pasado — 02-naming.md §1.
//! 2. **Nunca escribas el envelope a mano.** Lo rellena el SDK — 01-envelope.md §5.
//! 3. **Todo consumidor DEBE ser idempotente.** Elige una de las tres estrategias de
//!    03-delivery.md §4.
//! 4. **Nunca asumas orden.** Incluye `aggregateVersion` en `data` y filtra con
//!    `WHERE aggregate_version < $n` — 03-delivery.md §5.

// `unsafe` no tiene ningún papel en un cliente de mensajería.
#![forbid(unsafe_code)]
// Todo elemento público del SDK documenta POR QUÉ existe, no solo qué hace.
#![deny(missing_docs)]
#![warn(clippy::pedantic)]
// Los mensajes de error del protocolo son largos a propósito: explican la trampa.
#![allow(clippy::doc_markdown, clippy::missing_errors_doc)]
// `deny(warnings)` a nivel de crate NO se usa a propósito: convierte cualquier lint nuevo
// del compilador en un build roto para quien compile con un toolchain más moderno, y este
// SDK lo consumen servicios que no controlan su versión de Rust. Los warnings se deniegan
// donde corresponde —en CI, con `cargo clippy -- -D warnings`—, que es el único sitio
// donde el toolchain está fijado.

mod canonical;
pub mod classify;
pub mod client;
pub mod context;
pub mod envelope;
pub mod errors;
pub mod metrics;
pub mod protocol;
mod pull;
pub mod security;
mod user_code;

/// Estado replicado — **extensión OPCIONAL** de v1.1 (capacidad `state`): `put`, `delete`,
/// `get` y `watch` sobre el valor **actual** de un agregado — `specification/10-state.md`.
///
/// No va detrás de una feature: no arrastra ninguna dependencia nueva y un servicio que no lo
/// use no paga nada por él.
pub mod state;

/// Petición/respuesta — **extensión OPCIONAL** de v1.1 (capacidad `rpc`): `request` y `respond`, una
/// orden o un cálculo con respuesta inmediata por core NATS — `specification/11-request-reply.md`.
///
/// No va detrás de una feature: no arrastra ninguna dependencia nueva y un servicio que no lo use no
/// paga nada por él.
pub mod rpc;

/// Firma Ed25519 de eventos — **extensión OPCIONAL**, detrás de la feature `signing`.
///
/// No se activa por defecto: un evento sin firma sigue siendo válido (07-signing.md), así
/// que imponer `ed25519-dalek` a todo el ecosistema sería cobrar a todos por lo que usan
/// unos pocos.
///
/// ```toml
/// flux = { path = "../sdk-rust", features = ["signing"] }
/// ```
#[cfg(feature = "signing")]
pub mod signing;

/// Validación del payload contra su JSON Schema — **nivel L3**, detrás de la feature
/// `validation`.
///
/// No se activa por defecto, igual que `signing` y por el mismo motivo: L3 es opt-in, así
/// que su coste también debe serlo. Un servicio que se conforma con L2 no debería arrastrar
/// un validador de JSON Schema que no va a ejecutar.
///
/// ```toml
/// flux = { path = "../sdk-rust", features = ["validation"] }
/// ```
#[cfg(feature = "validation")]
pub mod validation;

pub use classify::{Classifier, ClassifierOptions, HttpError, Rule, UnknownPolicy};
pub use client::{
    connect, Bus, ConnectOptions, Credentials, Delivery, DlqEventInfo, Handler, LogFn, LogLevel,
    PoisonInfo, PublishOptions, SubscribeOptions, Subscription, TenantIsolation, TraceparentFn,
};
pub use context::EventContext;
pub use envelope::{
    build_event, canonical_data, data_to_raw, format_time, parse_event, parse_instant, parse_time,
    serialize, strip_dlq_extensions, to_dlq_event, BuildEventInput, DataClassification, DlqInfo,
    DlqReason, Event, ALLOWED_ROOT_ATTRIBUTES,
};
pub use errors::{
    as_classified, describe, Classification, ConfigDifference, ErrorClass, Failure, FluxError,
    HandlerError, HandlerResult, RejectionReason, ResourceKind, SchemaNotFoundError,
    SchemaValidationError, CONNECTION_REJECTED_CODE, INVALID_CREDENTIALS_CODE,
    INVALID_RPC_CALL_CODE, INVALID_SCHEMA_CODE, INVALID_STATE_CONTRACT_CODE,
    INVALID_STATE_KEY_CODE, INVALID_TENANT_FOR_STATE_CODE, INVALID_TLS_OPTIONS_CODE,
    MISSING_AGGREGATE_VERSION_CODE, NOT_CONNECTED_CODE, NOT_PROVISIONED_CODE,
    PERMISSION_DENIED_CODE, PUBLISH_UNKNOWN_CODE, RESERVED_DOMAIN_CODE, RPC_INVALID_REPLY_CODE,
    RPC_MESSAGE_TOO_LARGE_CODE, RPC_TIMEOUT_CODE, RPC_UNAVAILABLE_CODE, SCHEMA_NOT_FOUND_CODE,
    STALE_REQUEST_CODE, STATE_CONFLICT_CODE, STATE_SUBJECT_MISMATCH_CODE,
};
pub use metrics::{
    ConnectionState, ConsumeOutcome, DlqReasonLabel, InMemoryMetrics, MetricsSink, NoMetrics,
    PublishOutcome, RpcClientOutcome, RpcRole, RpcServerOutcome, StateWriteOutcome,
    DURATION_BUCKETS,
};
pub use protocol::{
    dlq_stream_name, dlq_subject, durable_name, inbox_prefix, is_dlq_subject, is_reserved_domain,
    is_valid_subject, parse_subject, source_uri, state_stream_name, stream_name, subject_to_type,
    total_time_to_dlq, validate_service_name, ParsedSubject, CANONICAL_BACKOFF, CONFORMANCE_LEVEL,
    DATA_CONTENT_TYPE, DEFAULT_ACK_WAIT, DEFAULT_MAX_ACK_PENDING, DEFAULT_MAX_DELIVER,
    DLQ_STREAM_MAX_AGE, DUPLICATE_WINDOW, MAX_MESSAGE_BYTES, MAX_PUBLISH_BYTES, PROTOCOL_NAME,
    PROTOCOL_VERSION, RESERVED_DOMAINS, SPEC_VERSION, STREAM_MAX_AGE,
};
pub use rpc::{
    build_rpc_error, build_rpc_reply, build_rpc_request, parse_rpc_time, resolve_timeout_ms,
    rpc_dataschema, rpc_subject, ReplyTo, RequestOptions, RespondOptions, Responder, RpcContext,
    RpcErrorBody, RpcErrorInput, RpcHandler, RpcOperation, RpcReplyInput, RpcRequest,
    RpcRequestInput, RpcRequestRef, RpcSide, DEFAULT_TIMEOUT_MS, MAX_CONCURRENT_HANDLERS,
    MAX_TIMEOUT_MS, MIN_TIMEOUT_MS, RPC_ERROR_DATASCHEMA, RPC_ERROR_TYPE,
    STALE_REQUEST_WINDOW_SECS,
};
pub use security::TlsOptions;
#[cfg(feature = "signing")]
pub use signing::{generate_key_pair, Signer, SigningOptions, VerificationMode, Verifier};
pub use state::{
    aggregate_version_of, build_state_event, build_state_tombstone, state_dataschema,
    state_durable_name, state_subject, to_state_dlq_event, validate_state_key,
    validate_state_tenant, DeleteOptions, GetOptions, PutOptions, State, StateContract, StateEntry,
    StateEventInput, StateHandler, StateTombstoneInput, StateWatch, StateWrite, WatchOptions,
    WriteOutcome, MAX_AGGREGATE_VERSION, SEQUENCE_CONFLICT_CODES, STATE_KEY_MAX_LEN,
    STATE_MAX_ATTEMPTS, STATE_TENANT_MAX_LEN, TOMBSTONE_DATASCHEMA,
};
#[cfg(feature = "validation")]
pub use validation::{RpcSchemas, SchemaBundle, ValidationMode, ValidationOptions, Validator};
