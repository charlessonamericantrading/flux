//! Una prueba por cada pérdida silenciosa que se corrigió: cada una falla con el código de antes.
//!
//! Cada prueba arranca su propio `nats-server` (`NATS_SERVER`), en un puerto de
//! `FLUX_TEST_PORTS=desde-hasta`. Sin binario se saltan, salvo con `FLUX_REQUIRE_BROKER=1`.

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::{self, stream};
use flux::{
    connect, Bus, ConnectOptions, DataClassification, Delivery, Event, FluxError, LogFn,
    PublishOptions, StateEntry, SubscribeOptions, WatchOptions,
};
use serde_json::{json, Value};

// ─── El broker ───────────────────────────────────────────────────────────────

fn binario() -> Option<PathBuf> {
    let bin = std::env::var("NATS_SERVER")
        .map(PathBuf::from)
        .ok()
        .filter(|p| p.exists());
    if bin.is_none() {
        assert!(
            !std::env::var("FLUX_REQUIRE_BROKER").is_ok_and(|v| !v.is_empty() && v != "0"),
            "FLUX_REQUIRE_BROKER=1 y no hay nats-server: define NATS_SERVER"
        );
        eprintln!("saltado: define NATS_SERVER");
    }
    bin
}

/// Un puerto del rango que nadie esté usando ni haya pedido otra prueba de este proceso.
fn puerto() -> u16 {
    static SIGUIENTE: AtomicU32 = AtomicU32::new(0);
    let rango = std::env::var("FLUX_TEST_PORTS").unwrap_or_else(|_| "4850-4949".into());
    let (desde, hasta) = rango.split_once('-').expect("desde-hasta");
    let (desde, hasta): (u16, u16) = (desde.parse().unwrap(), hasta.parse().unwrap());
    let ancho = u32::from(hasta - desde) + 1;
    for _ in 0..ancho {
        let n = SIGUIENTE.fetch_add(1, Ordering::SeqCst) % ancho;
        let p = desde + u16::try_from(n).unwrap();
        if TcpListener::bind(("127.0.0.1", p)).is_ok() {
            return p;
        }
    }
    panic!("no queda ningún puerto libre en {rango}");
}

/// ¿Contesta un `nats-server` en `port`? Se exige su saludo: que la conexión se abra no prueba que sea él.
/// El sondeo de otra prueba puede seguir escuchando ahí un instante (lo hereda el proceso que está
/// lanzando) y entonces el primer cliente recibía «connection refused».
fn saluda(port: u16) -> bool {
    use std::io::Read;
    let plazo = Duration::from_millis(500);
    let Ok(mut c) = std::net::TcpStream::connect_timeout(&([127, 0, 0, 1], port).into(), plazo)
    else {
        return false;
    };
    let mut saludo = [0u8; 5];
    c.set_read_timeout(Some(plazo)).is_ok()
        && c.read_exact(&mut saludo).is_ok()
        && &saludo == b"INFO "
}

struct Broker {
    bin: PathBuf,
    port: u16,
    dir: PathBuf,
    args: Vec<String>,
    child: Option<Child>,
}

impl Broker {
    fn nuevo(args: &[&str]) -> Option<Self> {
        let bin = binario()?;
        let port = puerto();
        let dir = std::env::temp_dir().join(format!("flux-cor-{}-{port}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut broker = Self {
            bin,
            port,
            dir,
            args: args.iter().map(ToString::to_string).collect(),
            child: None,
        };
        broker.arranca();
        Some(broker)
    }

    fn arranca(&mut self) {
        let child = Command::new(&self.bin)
            .args([
                "-a",
                "127.0.0.1",
                "-p",
                &self.port.to_string(),
                "-js",
                "-sd",
            ])
            .arg(&self.dir)
            .args(&self.args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("arrancar nats-server");
        self.child = Some(child);
        for _ in 0..200 {
            if saluda(self.port) {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("el broker no abre el puerto {}", self.port);
    }

    fn mata(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    async fn js(&self) -> jetstream::Context {
        jetstream::new(
            async_nats::connect(self.url())
                .await
                .expect("conexión cruda"),
        )
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        self.mata();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

macro_rules! broker {
    () => {
        match Broker::nuevo(&[]) {
            Some(b) => b,
            None => return,
        }
    };
}

// ─── Ayudas ──────────────────────────────────────────────────────────────────

const SUBJECT: &str = "pedidos.pedido.v1.creado";
const DURABLE: &str = "facturacion-api__pedidos_pedido_v1_creado";
const CONTRATO: &str = "clientes.cliente.v1";

fn opciones(url: &str, servicio: &str) -> ConnectOptions {
    ConnectOptions::new(url, servicio, "test", "1.0.0")
        .with_schema_base_url("https://schemas.internal")
}

async fn bus(url: &str, servicio: &str) -> Bus {
    connect(opciones(url, servicio)).await.expect("conexión")
}

fn espia() -> (LogFn, Arc<Mutex<Vec<String>>>) {
    let lineas = Arc::new(Mutex::new(Vec::new()));
    let destino = Arc::clone(&lineas);
    let log: LogFn = Arc::new(move |_, m: &str| destino.lock().unwrap().push(m.to_string()));
    (log, lineas)
}

async fn espera(mut cond: impl FnMut() -> bool, hasta: u64, que: &str) {
    let limite = tokio::time::Instant::now() + Duration::from_secs(hasta);
    while !cond() {
        assert!(tokio::time::Instant::now() < limite, "{que}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn mensajes(js: &jetstream::Context, nombre: &str) -> u64 {
    match js.get_stream(nombre).await {
        Ok(s) => s.cached_info().state.messages,
        Err(_) => 0,
    }
}

async fn espera_mensajes(js: &jetstream::Context, nombre: &str, n: u64) {
    let limite = tokio::time::Instant::now() + Duration::from_secs(20);
    while mensajes(js, nombre).await < n {
        assert!(
            tokio::time::Instant::now() < limite,
            "`{nombre}` no llega a {n} mensajes"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn pendientes_sin_ack(js: &jetstream::Context, nombre: &str, durable: &str) -> usize {
    js.get_stream(nombre)
        .await
        .unwrap()
        .consumer_info(durable)
        .await
        .unwrap()
        .num_ack_pending
}

/// La cabecera de un mensaje guardado, si la lleva.
async fn cabecera(js: &jetstream::Context, nombre: &str, seq: u64, clave: &str) -> Option<String> {
    let m = js
        .get_stream(nombre)
        .await
        .unwrap()
        .get_raw_message(seq)
        .await
        .unwrap();
    m.headers.get(clave).map(ToString::to_string)
}

async fn evento_guardado(js: &jetstream::Context, nombre: &str, seq: u64) -> Event {
    let m = js
        .get_stream(nombre)
        .await
        .unwrap()
        .get_raw_message(seq)
        .await
        .unwrap();
    flux::parse_event(&m.payload).expect("evento")
}

async fn acepta(_: Event, _: Delivery) -> flux::HandlerResult {
    Ok(())
}

async fn rechaza(_: Event, _: Delivery) -> flux::HandlerResult {
    Err(Box::new(FluxError::permanent("no")) as flux::HandlerError)
}

/// El `STATE_CLIENTES` y el `DLQ_CLIENTES` que en producción crea `flux provision`.
async fn stream_de_estado(js: &jetstream::Context, dlq_subjects: &[&str]) {
    js.create_stream(stream::Config {
        name: "STATE_CLIENTES".into(),
        subjects: vec!["state.clientes.>".into()],
        max_messages_per_subject: 1,
        allow_direct: true,
        ..Default::default()
    })
    .await
    .expect("STATE_CLIENTES");
    js.create_stream(stream::Config {
        name: "DLQ_CLIENTES".into(),
        subjects: dlq_subjects.iter().map(ToString::to_string).collect(),
        ..Default::default()
    })
    .await
    .expect("DLQ_CLIENTES");
}

async fn escribe(dueno: &Bus, n: usize) {
    for i in 0..n {
        dueno
            .state()
            .put_with(
                CONTRATO,
                &format!("c{i}"),
                &json!({ "aggregateVersion": 1 }),
                flux::PutOptions::default().with_tenant_id("acme"),
            )
            .await
            .expect("put");
    }
}

// ─── 1. Prefetch ─────────────────────────────────────────────────────────────

/// Antes: `messages()` pedía 200 y el broker daba los 5 por entregados, con `ack_wait` corriendo.
#[tokio::test]
async fn solo_se_pide_lo_que_se_va_a_procesar() {
    let broker = broker!();
    let js = broker.js().await;
    let productor = bus(&broker.url(), "pedidos-api").await;
    for i in 0..5 {
        productor
            .publish(SUBJECT, &json!({ "n": i }))
            .await
            .unwrap();
    }
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor
        .subscribe(SUBJECT, |_, _| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(pendientes_sin_ack(&js, "EVT_PEDIDOS", DURABLE).await, 1);
}

/// Lo mismo en un `watch`: es el mismo bucle.
#[tokio::test]
async fn un_watch_solo_pide_lo_que_va_a_procesar() {
    let broker = broker!();
    let js = broker.js().await;
    stream_de_estado(&js, &["dlq.clientes.>", "dlq.state.clientes.>"]).await;
    escribe(&bus(&broker.url(), "clientes-api").await, 5).await;
    let observador = bus(&broker.url(), "tienda-web").await;
    let w = observador
        .state()
        .watch(CONTRATO, |_: StateEntry, _| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        pendientes_sin_ack(&js, "STATE_CLIENTES", &w.durable).await,
        1
    );
}

/// Un lote ya pedido tras handlers rápidos, y uno que de pronto tarda más que `ack_wait` (30 s).
/// Antes solo el que se ejecutaba recibía `WIP`: los otros se reentregaban con `attempt = 2`.
#[tokio::test]
async fn wip_para_todo_lo_que_se_tiene_en_la_mano() {
    let broker = broker!();
    let productor = bus(&broker.url(), "pedidos-api").await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    let intentos = Arc::new(Mutex::new(Vec::<u32>::new()));
    let visto = Arc::clone(&intentos);
    consumidor
        .subscribe(SUBJECT, move |e: Event, d: Delivery| {
            let visto = Arc::clone(&visto);
            async move {
                visto.lock().unwrap().push(d.attempt);
                if e.data.get().contains("\"n\":0") {
                    tokio::time::sleep(Duration::from_secs(33)).await;
                }
                Ok(())
            }
        })
        .await
        .unwrap();
    productor
        .publish(SUBJECT, &json!({ "n": "calentar" }))
        .await
        .unwrap();
    espera(|| intentos.lock().unwrap().len() == 1, 10, "calentamiento").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for i in 0..6 {
        productor
            .publish(SUBJECT, &json!({ "n": i }))
            .await
            .unwrap();
    }
    espera(
        || intentos.lock().unwrap().len() >= 7,
        60,
        "faltan entregas",
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(*intentos.lock().unwrap(), vec![1; 7]);
}

// ─── 2. El durable borrado ───────────────────────────────────────────────────

/// Antes: el flujo de `messages()` terminaba y el bucle salía sin decir nada.
#[tokio::test]
async fn un_durable_borrado_se_vuelve_a_abrir_y_se_avisa() {
    let broker = broker!();
    let js = broker.js().await;
    let (log, lineas) = espia();
    let consumidor = connect(opciones(&broker.url(), "facturacion-api").with_logger(log))
        .await
        .unwrap();
    let recibidos = Arc::new(AtomicUsize::new(0));
    let n = Arc::clone(&recibidos);
    consumidor
        .subscribe(SUBJECT, move |_, _| {
            n.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .await
        .unwrap();
    let productor = bus(&broker.url(), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    espera(|| recibidos.load(Ordering::SeqCst) == 1, 10, "primero").await;

    let stream = js.get_stream("EVT_PEDIDOS").await.unwrap();
    let mut consumer: jetstream::consumer::Consumer<jetstream::consumer::pull::Config> =
        stream.get_consumer(DURABLE).await.unwrap();
    let config = consumer.info().await.unwrap().config.clone();
    stream.delete_consumer(DURABLE).await.unwrap();
    espera(
        || {
            lineas
                .lock()
                .unwrap()
                .iter()
                .any(|l| l.contains("se borró") || l.contains("no se pudo pedir mensajes"))
        },
        20, // el latido, si el borrado coincide con una petición nueva (A-285)
        "no avisó",
    )
    .await;
    js.create_consumer_on_stream(config, "EVT_PEDIDOS")
        .await
        .unwrap();
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    // El durable recreado entrega la historia: el primero otra vez y el nuevo.
    espera(
        || recibidos.load(Ordering::SeqCst) >= 3,
        20,
        "no volvió a consumir",
    )
    .await;
}

// ─── 3. Un `Err` de publish significa que no se ha publicado ─────────────────

/// Antes: `Err` por timeout y, al volver el broker, el mensaje encolado se publicaba.
#[tokio::test]
async fn publish_sin_broker_falla_y_no_publica_despues() {
    use futures::StreamExt;
    let mut broker = broker!();
    let productor = bus(&broker.url(), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    broker.mata();
    espera(|| !productor.is_connected(), 10, "no detecta la caída").await;
    let err = productor.publish(SUBJECT, &json!({})).await.unwrap_err();
    assert_eq!(err.code(), Some("NOT_CONNECTED"), "{err}");
    // Una petición que se da por perdida tampoco se ejecuta cuando el broker vuelve.
    let peticion = productor
        .request_with(
            "pedidos.pedido.v1.obtener",
            &json!({}),
            flux::RequestOptions::default().with_timeout(Duration::from_millis(300)),
        )
        .await
        .unwrap_err();
    assert_eq!(peticion.code(), Some("RPC_TIMEOUT"), "{peticion}");
    broker.arranca();
    let oyente = async_nats::connect(broker.url()).await.unwrap();
    let mut tarde = oyente.subscribe("rpc.>").await.unwrap();
    oyente.flush().await.unwrap();
    espera(|| productor.is_connected(), 20, "no reconecta").await;
    assert!(
        tokio::time::timeout(Duration::from_millis(800), tarde.next())
            .await
            .is_err(),
        "la petición llegó después de darse por perdida"
    );
    assert_eq!(mensajes(&broker.js().await, "EVT_PEDIDOS").await, 1);
}

/// Un corte más corto que la espera no le cuesta nada a quien publica.
#[tokio::test]
async fn publish_espera_a_una_conexion_que_vuelve_pronto() {
    let mut broker = broker!();
    let productor = bus(&broker.url(), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    broker.mata();
    espera(|| !productor.is_connected(), 10, "no detecta la caída").await;
    let vacio = json!({});
    let (envio, ()) = tokio::join!(productor.publish(SUBJECT, &vacio), async {
        broker.arranca();
    });
    envio.unwrap();
    assert_eq!(mensajes(&broker.js().await, "EVT_PEDIDOS").await, 2);
}

/// Un intermediario que puede tragarse lo que contesta el broker y cortar las conexiones.
struct Proxy {
    port: u16,
    mudo: Arc<AtomicBool>,
    /// Milisegundos que tarda en llegar al cliente lo que envía el broker.
    retraso: Arc<AtomicU32>,
    corte: tokio::sync::watch::Sender<u32>,
}

impl Proxy {
    async fn nuevo(destino: u16) -> Self {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let port = puerto();
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .unwrap();
        let mudo = Arc::new(AtomicBool::new(false));
        let retraso = Arc::new(AtomicU32::new(0));
        let corte = tokio::sync::watch::Sender::new(0);
        let (m, r, c) = (Arc::clone(&mudo), Arc::clone(&retraso), corte.clone());
        tokio::spawn(async move {
            while let Ok((cliente, _)) = listener.accept().await {
                let broker = tokio::net::TcpStream::connect(("127.0.0.1", destino))
                    .await
                    .unwrap();
                let (mut cr, mut cw) = cliente.into_split();
                let (mut br, mut bw) = broker.into_split();
                let mut cortado = c.subscribe();
                let (m, r) = (Arc::clone(&m), Arc::clone(&r));
                tokio::spawn(async move {
                    let subida = tokio::io::copy(&mut cr, &mut bw);
                    // Un retraso, no un cuello de botella: cada trozo sale a su hora.
                    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                    let lee = async move {
                        let mut buf = [0u8; 8192];
                        while let Ok(n @ 1..) = br.read(&mut buf).await {
                            let retraso = Duration::from_millis(r.load(Ordering::SeqCst).into());
                            let hora = tokio::time::Instant::now() + retraso;
                            let _ = tx.send((hora, buf[..n].to_vec()));
                        }
                    };
                    let escribe = async {
                        while let Some((hora, trozo)) = rx.recv().await {
                            tokio::time::sleep_until(hora).await;
                            if !m.load(Ordering::SeqCst) && cw.write_all(&trozo).await.is_err() {
                                break;
                            }
                        }
                    };
                    let bajada = async {
                        tokio::join!(lee, escribe);
                    };
                    tokio::select! {
                        _ = subida => {}
                        () = bajada => {}
                        _ = cortado.changed() => {}
                    }
                });
            }
        });
        Self {
            port,
            mudo,
            retraso,
            corte,
        }
    }
}

/// El acuse se pierde: el mensaje está guardado. Antes: `Err` con 1 copia en el stream, y el
/// reintento de la aplicación creaba un segundo hecho con otro `id`.
#[tokio::test]
async fn un_acuse_perdido_lo_resuelve_publish_repitiendo_el_mismo_id() {
    let broker = broker!();
    let proxy = Proxy::nuevo(broker.port).await;
    let productor = bus(&format!("nats://127.0.0.1:{}", proxy.port), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    proxy.mudo.store(true, Ordering::SeqCst);
    let p = productor.clone();
    let envio = tokio::spawn(async move { p.publish(SUBJECT, &json!({})).await });
    tokio::time::sleep(Duration::from_secs(7)).await;
    proxy.mudo.store(false, Ordering::SeqCst);
    proxy.corte.send_modify(|n| *n += 1);
    let resultado = tokio::time::timeout(Duration::from_secs(30), envio)
        .await
        .expect("publish no termina")
        .unwrap();
    assert!(resultado.is_ok(), "{resultado:?}");
    assert_eq!(mensajes(&broker.js().await, "EVT_PEDIDOS").await, 2);
}

// ─── 4. La DLQ en la última entrega ──────────────────────────────────────────

/// Antes: un evento de más de 1 040 384 bytes se publicaba y luego no cabía en la DLQ.
#[tokio::test]
async fn publish_deja_sitio_para_la_dlq() {
    let broker = broker!();
    let productor = bus(&broker.url(), "pedidos-api").await;
    let grande = json!({ "x": "a".repeat(1_041_000) });
    let err = productor.publish(SUBJECT, &grande).await.unwrap_err();
    assert!(err.to_string().contains("1040384"), "{err}");
    productor
        .publish(SUBJECT, &json!({ "x": "a".repeat(1_030_000) }))
        .await
        .expect("cabe");
}

fn evento_ajeno(data: &Value, dataschema: &str) -> Event {
    flux::build_event(flux::BuildEventInput {
        subject: SUBJECT.to_string(),
        data: flux::data_to_raw(data).unwrap(),
        id: "01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55".to_string(),
        source: "/test/otro".to_string(),
        producerversion: "1.0.0".to_string(),
        tenantid: "acme".to_string(),
        dataclassification: DataClassification::Internal,
        dataschema: dataschema.to_string(),
        correlationid: "01924f8e-7c3a-7b2d-9e14-3f8a1c9d0e55".to_string(),
        time: None,
        aggregate_id: None,
        causationid: None,
        partitionkey: None,
        traceparent: None,
        tracestate: None,
    })
    .unwrap()
}

/// De otro productor, un evento que cabe en el stream pero no con las extensiones `dlq*`. Antes:
/// no se guardaba nunca.
#[tokio::test]
async fn un_evento_que_no_cabe_en_la_dlq_se_guarda_sin_su_data() {
    let broker = broker!();
    let js = broker.js().await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor.subscribe(SUBJECT, rechaza).await.unwrap();
    let base = evento_ajeno(&json!({ "x": "" }), "https://schemas.internal/x/1.0.0.json");
    let hueco = flux::MAX_MESSAGE_BYTES - flux::serialize(&base).unwrap().len();
    let lleno = evento_ajeno(
        &json!({ "x": "a".repeat(hueco) }),
        "https://schemas.internal/x/1.0.0.json",
    );
    let bytes = flux::serialize(&lleno).unwrap();
    js.publish(SUBJECT, bytes.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 1).await;
    let guardado = evento_guardado(&js, "DLQ_PEDIDOS", 1).await;
    let data: Value = serde_json::from_str(guardado.data.get()).unwrap();
    assert_eq!(
        data,
        json!({ "omitido": "data", "stream": "EVT_PEDIDOS", "seq": 1, "bytes": lleno.data.get().len() })
    );
    // …y eso no se puede reproducir como si fuera el hecho.
    assert!(consumidor.replay_from_dlq(guardado.clone()).await.is_err());

    // El broker cuenta también las cabeceras, y el `Nats-Msg-Id` lleva el `id` y el durable: con uno
    // largo, una copia que cabe por 300 bytes no cabe (A-278).
    let copia_sin_data = flux::serialize(&guardado).unwrap().len() - guardado.data.get().len();
    let id = "i".repeat(300);
    let relleno = flux::MAX_MESSAGE_BYTES - 300 - (copia_sin_data - guardado.id.len() + id.len());
    let mut justo = evento_ajeno(
        &json!({ "x": "a".repeat(relleno - r#"{"x":""}"#.len()) }),
        "https://schemas.internal/x/1.0.0.json",
    );
    justo.id = id;
    let ack = js.publish(SUBJECT, flux::serialize(&justo).unwrap().into());
    ack.await.unwrap().await.unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 2).await;
    let guardado = evento_guardado(&js, "DLQ_PEDIDOS", 2).await;
    assert!(guardado.data.get().contains("omitido"));
}

/// En la sexta entrega no hay séptima. Antes: la DLQ fallaba una vez, el log decía «se
/// reentregará» y el evento no quedaba en ningún sitio.
#[tokio::test]
async fn la_ultima_entrega_insiste_con_la_dlq() {
    use async_nats::jetstream::AckKind;
    use futures::StreamExt;
    let broker = broker!();
    let js = broker.js().await;
    let (log, lineas) = espia();
    // El primer bus crea el durable canónico y para; las cinco primeras entregas se gastan a mano.
    let primero = bus(&broker.url(), "facturacion-api").await;
    primero.subscribe(SUBJECT, acepta).await.unwrap();
    primero.close().await.unwrap();
    let productor = bus(&broker.url(), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    let consumer: jetstream::consumer::Consumer<jetstream::consumer::pull::Config> = js
        .get_stream("EVT_PEDIDOS")
        .await
        .unwrap()
        .get_consumer(DURABLE)
        .await
        .unwrap();
    for _ in 0..5 {
        let mut lote = consumer.fetch().max_messages(1).messages().await.unwrap();
        let mut m = lote.next().await;
        while m.is_none() {
            lote = consumer.fetch().max_messages(1).messages().await.unwrap();
            m = lote.next().await;
        }
        m.unwrap()
            .unwrap()
            .ack_with(AckKind::Nak(None))
            .await
            .unwrap();
    }
    js.delete_stream("DLQ_PEDIDOS").await.unwrap();

    let consumidor = connect(opciones(&broker.url(), "facturacion-api").with_logger(log))
        .await
        .unwrap();
    let intentos = Arc::new(AtomicU32::new(0));
    let visto = Arc::clone(&intentos);
    consumidor
        .subscribe(SUBJECT, move |e: Event, d: Delivery| {
            visto.store(d.attempt, Ordering::SeqCst);
            rechaza(e, d)
        })
        .await
        .unwrap();
    // `subscribe` vuelve a crear la DLQ: se borra otra vez antes de que el handler falle.
    let _ = js.delete_stream("DLQ_PEDIDOS").await;
    espera(
        || {
            lineas
                .lock()
                .unwrap()
                .iter()
                .any(|l| l.contains("Última entrega"))
        },
        20,
        "no dice que es la última",
    )
    .await;
    assert_eq!(intentos.load(Ordering::SeqCst), 6);
    tokio::time::sleep(Duration::from_secs(2)).await;
    js.create_stream(stream::Config {
        name: "DLQ_PEDIDOS".into(),
        subjects: vec!["dlq.pedidos.>".into()],
        ..Default::default()
    })
    .await
    .unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 1).await;
}

struct Rotas;

impl flux::MetricsSink for Rotas {
    fn event_published(&self, _: &str, _: flux::PublishOutcome) {
        panic!("métricas rotas");
    }
    fn event_consumed(&self, _: &str, _: &str, _: flux::ConsumeOutcome) {
        panic!("métricas rotas");
    }
    fn handler_duration(&self, _: &str, _: &str, _: f64) {
        panic!("métricas rotas");
    }
    fn event_dlq(&self, _: &str, _: &str, _: flux::DlqReasonLabel, _: &str) {
        panic!("métricas rotas");
    }
    fn event_retried(&self, _: &str, _: &str, _: u32) {
        panic!("métricas rotas");
    }
    fn consumer_pending(&self, _: &str, _: &str, _: u64) {
        panic!("métricas rotas");
    }
    fn connection_state(&self, _: flux::ConnectionState) {
        panic!("métricas rotas");
    }
}

/// Métricas, avisos y reglas que entran en pánico no cambian qué pasa con un evento (A-288). Antes, el ilegible y el que una regla
/// no sabía clasificar se perdían al agotar las entregas, sin pasar por la DLQ.
#[tokio::test]
async fn el_codigo_del_usuario_que_falla_no_decide_que_pasa_con_el_evento() {
    let broker = broker!();
    let js = broker.js().await;
    stream_de_estado(&js, &["dlq.clientes.>", "dlq.state.clientes.>"]).await;
    let dueno = connect(opciones(&broker.url(), "crm-api").with_tenant_id("acme"))
        .await
        .unwrap();
    escribe(&dueno, 1).await;
    let (log, lineas) = espia();
    let mut opts = opciones(&broker.url(), "facturacion-api")
        .with_logger(log)
        .with_metrics(Arc::new(Rotas));
    opts.on_poison = Some(Arc::new(|_| panic!("aviso roto")));
    opts.on_dlq = Some(Arc::new(|_| panic!("aviso roto")));
    opts.classifier.unknown_policy = flux::UnknownPolicy::Permanent;
    opts.classifier.rules = vec![Box::new(|_| panic!("regla rota"))];
    let bus = connect(opts).await.unwrap();
    let veces = Arc::new(Mutex::new(std::collections::BTreeMap::<String, u32>::new()));
    let visto = Arc::clone(&veces);
    bus.subscribe(SUBJECT, move |e: Event, _: Delivery| {
        let datos: Value = serde_json::from_str(e.data.get()).unwrap();
        let caso = datos["caso"].as_str().unwrap().to_string();
        let n = {
            let mut v = visto.lock().unwrap();
            let n = v.entry(caso.clone()).or_default();
            *n += 1;
            *n
        };
        async move {
            match caso.as_str() {
                "permanente" => Err(Box::new(FluxError::permanent("no")) as flux::HandlerError),
                "desconocido" => Err(Box::new(std::fmt::Error) as flux::HandlerError),
                "reintento" if n == 1 => Err(Box::new(
                    FluxError::retryable("ocupado").with_retry_after(Duration::from_millis(500)),
                ) as flux::HandlerError),
                _ => Ok(()),
            }
        }
    })
    .await
    .unwrap();
    bus.state()
        .watch(CONTRATO, |_: StateEntry, _: Delivery| async {
            Err(Box::new(FluxError::permanent("no")) as flux::HandlerError)
        })
        .await
        .unwrap();
    for caso in ["bien", "permanente", "desconocido", "reintento"] {
        bus.publish(SUBJECT, &json!({ "caso": caso }))
            .await
            .expect("una métrica rota no hace fallar a publish");
    }
    js.publish(SUBJECT, "esto no es un evento".into())
        .await
        .unwrap()
        .await
        .unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 3).await;
    espera_mensajes(&js, "DLQ_CLIENTES", 1).await;
    espera(
        || veces.lock().unwrap().values().sum::<u32>() == 5,
        10,
        "el reintento no llegó a los 500 ms",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(pendientes_sin_ack(&js, "EVT_PEDIDOS", DURABLE).await, 0);
    assert_eq!(
        *veces.lock().unwrap(),
        [
            ("bien", 1),
            ("desconocido", 1),
            ("permanente", 1),
            ("reintento", 2)
        ]
        .map(|(k, n)| (k.to_string(), n))
        .into()
    );
    assert!(lineas
        .lock()
        .unwrap()
        .iter()
        .any(|l| l.contains("on_poison entró en pánico")));
}

/// Antes: la DLQ de estado que solo capturaba eventos pasaba la comprobación.
#[tokio::test]
async fn una_dlq_sin_el_subject_de_estado_se_dice_al_abrir_el_watch() {
    let broker = broker!();
    let js = broker.js().await;
    stream_de_estado(&js, &["dlq.clientes.>"]).await;
    let observador = bus(&broker.url(), "tienda-web").await;
    let err = observador
        .state()
        .watch(CONTRATO, |_: StateEntry, _| async { Ok(()) })
        .await
        .unwrap_err();
    assert!(err.to_string().contains("dlq.state.clientes.>"), "{err}");
}

// ─── 5. Un durable, un subject ───────────────────────────────────────────────

/// Antes: el segundo `subscribe` se quedaba con el durable del primero y recibía sus eventos.
#[tokio::test]
async fn un_durable_de_otro_subject_se_rechaza() {
    let broker = broker!();
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    let opts = || SubscribeOptions::default().with_durable("facturacion-api__compartido");
    consumidor
        .subscribe_with(SUBJECT, acepta, opts())
        .await
        .unwrap();
    let err = consumidor
        .subscribe_with("pedidos.pedido.v1.cancelado", acepta, opts())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("filter_subject"), "{err}");
}

// ─── 6. Replay ───────────────────────────────────────────────────────────────

/// Antes: `Nats-Msg-Id` = `id`, el broker lo descartaba por duplicado y `replay` decía `Ok`. Y la
/// segunda entrada de DLQ se perdía por el mismo motivo.
#[tokio::test]
async fn un_replay_inmediato_llega_y_su_segundo_fallo_queda() {
    let broker = broker!();
    let js = broker.js().await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor.subscribe(SUBJECT, rechaza).await.unwrap();
    let productor = bus(&broker.url(), "pedidos-api").await;
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 1).await;
    let muerto = evento_guardado(&js, "DLQ_PEDIDOS", 1).await;

    productor.replay_from_dlq(muerto.clone()).await.unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 2).await;
    assert_eq!(mensajes(&js, "EVT_PEDIDOS").await, 2);

    productor
        .replay_from_dlq_at(muerto.clone(), 1)
        .await
        .unwrap();
    assert_eq!(
        cabecera(&js, "EVT_PEDIDOS", 3, "Nats-Msg-Id").await,
        Some(format!("replay-1-{}", muerto.id))
    );
    let repetido = productor.replay_from_dlq_at(muerto, 1).await.unwrap_err();
    assert!(
        format!("{repetido:?}").contains("duplicado"),
        "{repetido:?}"
    );
}

#[tokio::test]
async fn un_poison_no_se_puede_reproducir() {
    let broker = broker!();
    let js = broker.js().await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor.subscribe(SUBJECT, acepta).await.unwrap();
    js.publish(SUBJECT, "basura".into())
        .await
        .unwrap()
        .await
        .unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 1).await;
    let poison = evento_guardado(&js, "DLQ_PEDIDOS", 1).await;
    let err = consumidor.replay_from_dlq(poison).await.unwrap_err();
    assert_eq!(err.code(), Some("RESERVED_DOMAIN"), "{err}");
}

// ─── 7. on_synced con otra copia ─────────────────────────────────────────────

/// Antes: la copia nueva no recibía ninguna entrega con `pending == 0` y esperaba para siempre.
#[tokio::test]
async fn on_synced_aunque_lo_pendiente_lo_termine_otra_copia() {
    let broker = broker!();
    let js = broker.js().await;
    stream_de_estado(&js, &["dlq.clientes.>", "dlq.state.clientes.>"]).await;
    escribe(&bus(&broker.url(), "clientes-api").await, 1).await;
    let soltar = Arc::new(tokio::sync::Notify::new());
    let empezado = Arc::new(AtomicBool::new(false));
    let (s, e) = (Arc::clone(&soltar), Arc::clone(&empezado));
    let a = bus(&broker.url(), "tienda-web").await;
    a.state()
        .watch(CONTRATO, move |_: StateEntry, _| {
            let (s, e) = (Arc::clone(&s), Arc::clone(&e));
            async move {
                e.store(true, Ordering::SeqCst);
                s.notified().await;
                Ok(())
            }
        })
        .await
        .unwrap();
    espera(|| empezado.load(Ordering::SeqCst), 10, "A no empieza").await;
    let b = bus(&broker.url(), "tienda-web").await;
    let w = b
        .state()
        .watch(CONTRATO, |_: StateEntry, _| async { Ok(()) })
        .await
        .unwrap();
    assert!(!w.is_synced());
    soltar.notify_one();
    tokio::time::timeout(Duration::from_secs(10), w.wait_synced())
        .await
        .expect("la copia B nunca se sincroniza");
}

// ─── 8. Parada ordenada ──────────────────────────────────────────────────────

/// Antes: `close()` volvía al instante, el handler en curso se quedaba sin `ack` y lo pedido sin
/// empezar no volvía hasta `ack_wait`.
#[tokio::test]
async fn close_espera_al_handler_y_devuelve_lo_no_empezado() {
    let broker = broker!();
    let js = broker.js().await;
    let productor = bus(&broker.url(), "pedidos-api").await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    let empezados = Arc::new(AtomicUsize::new(0));
    let terminados = Arc::new(AtomicUsize::new(0));
    let (e, t) = (Arc::clone(&empezados), Arc::clone(&terminados));
    consumidor
        .subscribe(SUBJECT, move |ev: Event, _| {
            let (e, t) = (Arc::clone(&e), Arc::clone(&t));
            async move {
                e.fetch_add(1, Ordering::SeqCst);
                if ev.data.get().contains("lento") {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                t.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await
        .unwrap();
    productor.publish(SUBJECT, &json!({})).await.unwrap();
    espera(|| terminados.load(Ordering::SeqCst) == 1, 10, "calentar").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    for _ in 0..3 {
        productor
            .publish(SUBJECT, &json!({ "v": "lento" }))
            .await
            .unwrap();
    }
    espera(|| empezados.load(Ordering::SeqCst) == 2, 10, "no empieza").await;
    consumidor.close().await.unwrap();
    assert_eq!(terminados.load(Ordering::SeqCst), 2, "no esperó al handler");
    assert_eq!(empezados.load(Ordering::SeqCst), 2, "empezó otro al parar");

    // Otra copia toma los dos restantes enseguida, no a los 30 s.
    let otra = bus(&broker.url(), "facturacion-api").await;
    let tomados = Arc::new(AtomicUsize::new(0));
    let n = Arc::clone(&tomados);
    otra.subscribe(SUBJECT, move |_, _| {
        n.fetch_add(1, Ordering::SeqCst);
        async { Ok(()) }
    })
    .await
    .unwrap();
    espera(|| tomados.load(Ordering::SeqCst) == 2, 10, "no volvieron").await;
    assert_eq!(pendientes_sin_ack(&js, "EVT_PEDIDOS", DURABLE).await, 0);
}

// ─── 9. Credenciales ─────────────────────────────────────────────────────────

/// Lo que el broker ya envió a una copia que se cierra lo toma otra enseguida. Antes: 30 s.
#[tokio::test]
async fn lo_que_viaja_hacia_una_copia_que_se_cierra_lo_toma_otra_ya() {
    let broker = broker!();
    let proxy = Proxy::nuevo(broker.port).await;
    let productor = bus(&broker.url(), "pedidos-api").await;
    let copia = bus(
        &format!("nats://127.0.0.1:{}", proxy.port),
        "facturacion-api",
    )
    .await;
    let vistos = Arc::new(AtomicUsize::new(0));
    let v = Arc::clone(&vistos);
    let sub = copia
        .subscribe(SUBJECT, move |_: Event, _: Delivery| {
            let v = Arc::clone(&v);
            async move {
                v.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await
        .unwrap();
    // Un calentamiento rápido hace que se pidan lotes grandes.
    for i in 0..30 {
        productor
            .publish(SUBJECT, &json!({ "i": i }))
            .await
            .unwrap();
    }
    espera(|| vistos.load(Ordering::SeqCst) == 30, 10, "calentamiento").await;
    let js = broker.js().await;
    let durable = sub.durable.clone();
    while pendientes_sin_ack(&js, "EVT_PEDIDOS", &durable).await > 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    proxy.retraso.store(400, Ordering::SeqCst);
    for i in 100..110 {
        productor
            .publish(SUBJECT, &json!({ "i": i }))
            .await
            .unwrap();
    }
    assert!(pendientes_sin_ack(&js, "EVT_PEDIDOS", &durable).await > 0);
    copia.close().await.unwrap();

    let faltan = 40 - vistos.load(Ordering::SeqCst);
    assert!(faltan > 0, "no había nada en camino");
    let otra = bus(&broker.url(), "facturacion-api").await;
    let resto = Arc::new(AtomicUsize::new(0));
    let r = Arc::clone(&resto);
    otra.subscribe(SUBJECT, move |_: Event, _: Delivery| {
        let r = Arc::clone(&r);
        async move {
            r.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    })
    .await
    .unwrap();
    espera(
        || resto.load(Ordering::SeqCst) >= faltan,
        5,
        "los que viajaban",
    )
    .await;
}

#[tokio::test]
async fn close_con_el_broker_caido_termina() {
    let mut broker = broker!();
    let servicio = bus(&broker.url(), "facturacion-api").await;
    servicio.subscribe(SUBJECT, acepta).await.unwrap();
    broker.mata();
    espera(|| !servicio.is_connected(), 10, "no detecta la caída").await;
    let _ = tokio::time::timeout(Duration::from_secs(5), servicio.close())
        .await
        .expect("close no termina con el broker caído");
}

/// Antes: la clave de la URL salía en `Debug`, en el log de reintento y en el error.
#[tokio::test]
async fn la_clave_de_la_url_no_sale_en_ningun_sitio() {
    const CLAVE: &str = "s3cr3to-muy-largo";
    let Some(broker) = Broker::nuevo(&["--user", "u", "--pass", "la-buena"]) else {
        return;
    };
    let url = format!("nats://u:{CLAVE}@127.0.0.1:{}", broker.port);
    let opts = opciones(&url, "pedidos-api");
    assert!(!format!("{opts:?}").contains(CLAVE), "{opts:?}");
    let err = connect(opts).await.unwrap_err();
    assert_eq!(err.code(), Some("CONNECTION_REJECTED"), "{err}");
    assert!(!format!("{err} {err:?}").contains(CLAVE), "{err:?}");

    let (log, lineas) = espia();
    let sin_nadie = format!("nats://u:{CLAVE}@127.0.0.1:{}", puerto());
    let intento = connect(opciones(&sin_nadie, "pedidos-api").with_logger(log));
    let _ = tokio::time::timeout(Duration::from_secs(1), intento).await;
    let lineas = lineas.lock().unwrap();
    assert!(!lineas.is_empty());
    assert!(lineas.iter().all(|l| !l.contains(CLAVE)), "{lineas:?}");
}

// ─── 10. Estado de conexión ──────────────────────────────────────────────────

/// Antes: `flux_connection_state` seguía en 1 con el broker muerto y nadie lo decía.
#[tokio::test]
async fn la_caida_y_la_vuelta_se_ven() {
    let mut broker = broker!();
    let metrics = Arc::new(flux::InMemoryMetrics::new());
    let (log, lineas) = espia();
    let bus = connect(
        opciones(&broker.url(), "pedidos-api")
            .with_metrics(metrics.clone())
            .with_logger(log),
    )
    .await
    .unwrap();
    broker.mata();
    espera(
        || metrics.render().contains("flux_connection_state 2"),
        10,
        "la métrica no cambia al caer",
    )
    .await;
    assert!(!bus.is_connected());
    broker.arranca();
    espera(
        || metrics.render().contains("flux_connection_state 1"),
        20,
        "la métrica no vuelve",
    )
    .await;
    let l = lineas.lock().unwrap();
    assert!(
        l.iter().any(|m| m.contains("se perdió la conexión")),
        "{l:?}"
    );
    assert!(l.iter().any(|m| m.contains("restablecida")), "{l:?}");
}

// ─── 11. Tenant y réplica ────────────────────────────────────────────────────

/// Antes: las dos copias compartían durable y cada una confirmaba y tiraba lo de la otra.
#[tokio::test]
async fn cada_tenant_tiene_su_durable_y_no_pierde_nada() {
    let broker = broker!();
    let mut cuentas = Vec::new();
    for tenant in ["acme", "globex-sa"] {
        let copia = connect(opciones(&broker.url(), "facturacion-api").with_tenant_id(tenant))
            .await
            .unwrap();
        let n = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&n);
        let sub = copia
            .subscribe(SUBJECT, move |_, _| {
                c.fetch_add(1, Ordering::SeqCst);
                async { Ok(()) }
            })
            .await
            .unwrap();
        assert_eq!(
            sub.durable,
            format!("{DURABLE}__{}", tenant.replace('-', "_"))
        );
        cuentas.push((n, copia));
    }
    let productor = bus(&broker.url(), "pedidos-api").await;
    for i in 0..20 {
        let tenant = if i % 2 == 0 { "acme" } else { "globex-sa" };
        productor
            .publish_with(
                SUBJECT,
                &json!({}),
                PublishOptions::default().with_tenant_id(tenant),
            )
            .await
            .unwrap();
    }
    espera(
        || cuentas.iter().all(|(n, _)| n.load(Ordering::SeqCst) == 10),
        15,
        "cada copia debe procesar sus 10",
    )
    .await;
    let mal = cuentas[0]
        .1
        .subscribe_with(
            SUBJECT,
            acepta,
            SubscribeOptions::default().with_tenant_filter("Acme.Corp"),
        )
        .await;
    assert!(matches!(mal, Err(FluxError::Config(_))), "{mal:?}");
}

#[tokio::test]
async fn cada_replica_de_un_watch_recibe_todas_las_claves() {
    let broker = broker!();
    let js = broker.js().await;
    stream_de_estado(&js, &["dlq.clientes.>", "dlq.state.clientes.>"]).await;
    escribe(&bus(&broker.url(), "clientes-api").await, 10).await;
    let mut vivas = Vec::new();
    for n in 0..2 {
        let copia = bus(&broker.url(), "tienda-web").await;
        let claves = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&claves);
        let w = copia
            .state()
            .watch_with(
                CONTRATO,
                move |_: StateEntry, _| {
                    c.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }
                },
                WatchOptions::default().with_replica(n),
            )
            .await
            .unwrap();
        assert!(w.durable.ends_with(&format!("__R{n}")), "{}", w.durable);
        vivas.push((claves, copia, w));
    }
    espera(
        || vivas.iter().all(|v| v.0.load(Ordering::SeqCst) == 10),
        15,
        "cada réplica recibe las 10",
    )
    .await;
    let mal = vivas[0]
        .1
        .state()
        .watch_with(
            CONTRATO,
            |_: StateEntry, _| async { Ok(()) },
            WatchOptions::default().with_replica(1000),
        )
        .await;
    assert!(matches!(mal, Err(FluxError::Config(_))), "{mal:?}");
}

// ─── 12. Modo lector ─────────────────────────────────────────────────────────

/// Antes: un 1.1.0 compatible iba entero a la DLQ en quien seguía en 1.0.0.
#[cfg(feature = "validation")]
#[tokio::test]
async fn un_minor_desconocido_se_lee_en_modo_lector() {
    use flux::validation::{SchemaBundle, ValidationOptions};
    let broker = broker!();
    let js = broker.js().await;
    let v1 = "https://schemas.internal/pedidos/pedido/creado/1.0.0.json";
    let v11 = "https://schemas.internal/pedidos/pedido/creado/1.1.0.json";
    let bundle = SchemaBundle::from_json(
        &json!({
            "subjects": { SUBJECT: v1 },
            "schemas": { v1: {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "additionalProperties": false,
                "required": ["canal"],
                "properties": { "canal": {
                    "type": "string", "enum": ["web"], "x-extensible-enum": true
                } }
            } }
        })
        .to_string(),
    )
    .unwrap();
    let consumidor = connect(
        opciones(&broker.url(), "facturacion-api")
            .with_validation(ValidationOptions::strict(bundle).with_on_consume(true)),
    )
    .await
    .unwrap();
    let recibidos = Arc::new(AtomicUsize::new(0));
    let n = Arc::clone(&recibidos);
    consumidor
        .subscribe(SUBJECT, move |_, _| {
            n.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .await
        .unwrap();
    let nuevo = evento_ajeno(&json!({ "canal": "voz", "nuevo": 1 }), v11);
    js.publish(SUBJECT, flux::serialize(&nuevo).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    espera(|| recibidos.load(Ordering::SeqCst) == 1, 10, "se rechazó").await;
    // Lo obligatorio se sigue exigiendo.
    let malo = evento_ajeno(&json!({ "nuevo": 1 }), v11);
    js.publish(SUBJECT, flux::serialize(&malo).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    espera_mensajes(&js, "DLQ_PEDIDOS", 1).await;
    assert_eq!(recibidos.load(Ordering::SeqCst), 1);
}

// ─── 13. Retención ───────────────────────────────────────────────────────────

/// Antes: nada llevaba `Nats-TTL` y un `confidential` se guardaba 30 días, 90 en la DLQ.
#[tokio::test]
async fn confidential_y_restricted_llevan_ttl_tambien_en_la_dlq() {
    let broker = broker!();
    let js = broker.js().await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor.subscribe(SUBJECT, rechaza).await.unwrap();
    let productor = bus(&broker.url(), "pedidos-api").await;
    let casos = [
        (DataClassification::Confidential, Some("604800")),
        (DataClassification::Restricted, Some("86400")),
        (DataClassification::Internal, None),
    ];
    for (i, (clase, ttl)) in casos.into_iter().enumerate() {
        productor
            .publish_with(
                SUBJECT,
                &json!({}),
                PublishOptions::default().with_classification(clase),
            )
            .await
            .unwrap();
        let seq = i as u64 + 1;
        espera_mensajes(&js, "DLQ_PEDIDOS", seq).await;
        for nombre in ["EVT_PEDIDOS", "DLQ_PEDIDOS"] {
            assert_eq!(
                cabecera(&js, nombre, seq, "Nats-TTL").await.as_deref(),
                ttl,
                "{nombre} {clase:?}"
            );
        }
    }
}

#[tokio::test]
async fn sin_allow_msg_ttl_no_se_publica_y_se_dice_como_arreglarlo() {
    let broker = broker!();
    let js = broker.js().await;
    js.create_stream(stream::Config {
        name: "EVT_PEDIDOS".into(),
        subjects: vec!["pedidos.>".into()],
        ..Default::default()
    })
    .await
    .unwrap();
    let productor = bus(&broker.url(), "pedidos-api").await;
    let err = productor
        .publish_with(
            SUBJECT,
            &json!({}),
            PublishOptions::default().with_classification(DataClassification::Confidential),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("NOT_PROVISIONED"), "{err}");
    assert!(err.to_string().contains("flux provision"), "{err}");
    assert_eq!(mensajes(&js, "EVT_PEDIDOS").await, 0);
}

/// El POISON se guarda con el cuerpo entero: sin una clasificación legible, es `confidential` y
/// caduca. Antes iba como `internal`, sin caducidad.
#[tokio::test]
async fn un_poison_caduca_segun_lo_que_declare_su_cuerpo() {
    let broker = broker!();
    let js = broker.js().await;
    let consumidor = bus(&broker.url(), "facturacion-api").await;
    consumidor.subscribe(SUBJECT, acepta).await.unwrap();
    let cuerpos = [
        ("basura", Some("604800")),
        (r#"{"dataclassification":"restricted"}"#, Some("86400")),
        (r#"{"dataclassification":"internal"}"#, None),
    ];
    for (i, (cuerpo, ttl)) in cuerpos.into_iter().enumerate() {
        js.publish(SUBJECT, cuerpo.into())
            .await
            .unwrap()
            .await
            .unwrap();
        let seq = i as u64 + 1;
        espera_mensajes(&js, "DLQ_PEDIDOS", seq).await;
        assert_eq!(
            cabecera(&js, "DLQ_PEDIDOS", seq, "Nats-TTL")
                .await
                .as_deref(),
            ttl,
            "{cuerpo}"
        );
    }
}

// ─── El durable por tenant bajo una ACL que no lo conoce ─────────────────────

/// Un broker en el que `u` no puede publicar en `denegado`, y el error de suscribirse con tenant.
async fn suscripcion_denegada(denegado: &str) -> Option<FluxError> {
    static N: AtomicU32 = AtomicU32::new(0);
    let conf = std::env::temp_dir().join(format!(
        "flux-cor-acl-{}-{}.conf",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::write(
        &conf,
        format!(
            "authorization {{ users = [ {{ user: u, password: p, \
             permissions: {{ publish: {{ deny: [\"{denegado}\"] }} }} }} ] }}\n"
        ),
    )
    .unwrap();
    let broker = Broker::nuevo(&["-c", conf.to_str().unwrap()])?;
    let consumidor = connect(
        opciones(&broker.url(), "facturacion-api")
            .with_tenant_id("acme")
            .with_credentials(flux::Credentials::UserPassword {
                user: "u".into(),
                password: "p".into(),
            }),
    )
    .await
    .unwrap();
    let err = consumidor.subscribe(SUBJECT, acepta).await.unwrap_err();
    let _ = std::fs::remove_file(conf);
    Some(err)
}

fn dice_como_arreglarlo(err: &FluxError) {
    let texto = err.to_string();
    for trozo in [
        "filtra por el tenant \"acme\"",
        r#""consumes": [{ "subject": "pedidos.pedido.v1.creado", "tenants": ["acme"] }]"#,
        "flux provision",
        "no debe conectar con un tenant",
    ] {
        assert!(texto.contains(trozo), "falta `{trozo}`: {texto}");
    }
}

#[tokio::test]
async fn permiso_denegado_del_durable_por_tenant_dice_como_arreglarlo() {
    let Some(err) = suscripcion_denegada("$JS.API.CONSUMER.INFO.>").await else {
        return;
    };
    assert_eq!(err.code(), Some("PERMISSION_DENIED"), "{err}");
    dice_como_arreglarlo(&err);
}

#[tokio::test]
async fn durable_por_tenant_sin_aprovisionar_dice_como_arreglarlo() {
    let Some(err) = suscripcion_denegada("$JS.API.CONSUMER.CREATE.>").await else {
        return;
    };
    assert_eq!(err.code(), Some("NOT_PROVISIONED"), "{err}");
    dice_como_arreglarlo(&err);
}

/// `system` es la ausencia de tenant: conectar con él no filtra ni cambia el durable.
#[tokio::test]
async fn conectar_como_system_usa_el_durable_sin_tenant() {
    let broker = broker!();
    let consumidor = connect(opciones(&broker.url(), "facturacion-api").with_tenant_id("system"))
        .await
        .unwrap();
    let sub = consumidor.subscribe(SUBJECT, acepta).await.unwrap();
    assert_eq!(sub.durable, DURABLE);
}
