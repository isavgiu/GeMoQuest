//! Modello A: server WebSocket con il filtro AoI sul server.
//!
//! Questo file contiene solo la parte di rete: TLS, connessioni WebSocket, canali verso
//! i client e timer del tick. La tabella dei bot e la scelta dei bot da mandare stanno
//! nel modulo `aoi` della libreria (src/aoi.rs), lo stesso usato dal modello B.
//!
//! Sullo stesso indirizzo arrivano due tipi di connessione:
//! - `/publish`: i bot del generatore, che mandano solo la loro posizione;
//! - `/`: il client simulato, che manda la sua posizione e riceve uno snapshot a ogni tick.
//!
//! Quando una connessione si chiude, i bot che ci passavano o il client escono dal gioco: il
//! modulo `aoi` li toglie e manda la voce di rimozione a chi li aveva ricevuti.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use moq_game::aoi::{AoiServer, SnapshotSink, TickLog, Variant, positions, removal_entry};
use moq_game::{SERVER_TICK, host};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

/// Porta su cui il server accetta le connessioni (WebSocket su TLS).
const PORT: u16 = 80;

/// Cartella con il certificato TLS (`fullchain.pem` e `privkey.pem`), dalla variabile `CERT_DIR`.
/// Se manca si usa la cartella di Let's Encrypt per l'indirizzo dell'host.
fn cert_dir() -> String {
	std::env::var("CERT_DIR").unwrap_or_else(|_| format!("/etc/letsencrypt/live/{}", host()))
}

/// La parte di trasporto di un client WebSocket: il canale verso il task che scrive sul socket.
struct WsClient {
	tx: mpsc::UnboundedSender<Message>,
}

impl SnapshotSink for WsClient {
	/// In A lo snapshot è un solo messaggio di testo con l'array JSON di tutte le voci, seguite
	/// dalle eventuali voci di rimozione `[id]`. Il numero del tick non serve: con TCP i
	/// messaggi arrivano già in ordine e nessuno va perso.
	fn send(&mut self, _tick: u64, entries: &[&str], removed: &[String]) {
		let mut items: Vec<String> = entries.iter().map(|entry| entry.to_string()).collect();
		items.extend(removed.iter().map(|id| removal_entry(id)));
		let _ = self.tx.send(Message::text(format!("[{}]", items.join(","))));
	}
}

/// Stato condiviso tra i task: la logica comune e il contatore per numerare i client.
struct State {
	aoi: AoiServer<u64, WsClient>,
	next_client_id: u64,
}

/// Lo stato con il lucchetto, da clonare in ogni task che lo usa.
type Shared = Arc<Mutex<State>>;

/// Gestisce una connessione: handshake TLS e WebSocket, poi, a seconda del percorso, legge
/// le posizioni di un gruppo di bot oppure fa da client (posizione in arrivo, snapshot in
/// uscita) finché la connessione resta aperta.
///
/// L'allow serve per clippy, che considera troppo grande l'errore della funzione passata
/// all'handshake (una risposta HTTP intera). Qui non conta: capita una volta per connessione.
#[allow(clippy::result_large_err)]
async fn handle(shared: Shared, acceptor: TlsAcceptor, stream: TcpStream) -> anyhow::Result<()> {
	let tls = acceptor.accept(stream).await?;
	// Il percorso della richiesta dice se si collega un bot o il client.
	let mut path = String::new();
	let ws = tokio_tungstenite::accept_hdr_async(tls, |request: &Request, response: Response| {
		path = request.uri().path().to_string();
		Ok(response)
	})
	.await?;
	let (mut sink, mut source) = ws.split();

	// Bot: ogni messaggio contiene posizioni da salvare nella tabella. Più bot condividono la
	// stessa connessione, per cui si ricorda quali sono passati di qui: quando la connessione si
	// chiude escono tutti dal gioco.
	if path == "/publish" {
		let mut bots = HashSet::new();
		while let Some(Ok(message)) = source.next().await {
			let Message::Text(text) = message else { continue };
			let mut state = shared.lock().unwrap();
			for position in positions(text.as_bytes()) {
				if let Some(index) = state.aoi.store_bot(position) {
					bots.insert(index);
				}
			}
		}
		let mut state = shared.lock().unwrap();
		for index in bots {
			state.aoi.remove_bot(index);
		}
		return Ok(());
	}

	// Client: gli snapshot passano da un canale a un task che li scrive sul socket,
	// così il tick non aspetta mai la rete.
	let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
	let key = {
		let mut state = shared.lock().unwrap();
		let key = state.next_client_id;
		state.next_client_id += 1;
		state.aoi.connect(key, WsClient { tx });
		key
	};
	let writer = tokio::spawn(async move {
		while let Some(message) = rx.recv().await {
			if sink.send(message).await.is_err() {
				break;
			}
		}
	});

	// Ogni messaggio del client è la sua posizione. Si esce quando la connessione si chiude.
	while let Some(Ok(message)) = source.next().await {
		let Message::Text(text) = message else { continue };
		let mut state = shared.lock().unwrap();
		if !state.aoi.contains(&key) {
			break;
		}
		for position in positions(text.as_bytes()) {
			state.aoi.move_client(&key, position);
		}
	}

	shared.lock().unwrap().aoi.disconnect(&key);
	writer.abort();
	Ok(())
}

/// Legge il certificato, apre la porta, avvia il timer del tick e accetta le connessioni,
/// ognuna in un task a parte.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
	let variant = Variant::from_env().unwrap_or_else(|err| {
		eprintln!("{err}");
		std::process::exit(1)
	});
	// Libreria crittografica usata da TLS.
	let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
	let dir = cert_dir();
	let certs: Vec<CertificateDer<'static>> = match CertificateDer::pem_file_iter(format!("{dir}/fullchain.pem")) {
		Ok(iter) => iter.collect::<Result<_, _>>()?,
		Err(err) => {
			eprintln!("Impossibile leggere il certificato TLS: {err}");
			eprintln!("Verifica che {dir} esista su questa macchina (va eseguito sulla VM, non sul PC).");
			std::process::exit(1);
		}
	};
	let key = PrivateKeyDer::from_pem_file(format!("{dir}/privkey.pem"))?;
	let config = rustls::ServerConfig::builder().with_no_client_auth().with_single_cert(certs, key)?;
	let acceptor = TlsAcceptor::from(Arc::new(config));

	let listener = match TcpListener::bind(("0.0.0.0", PORT)).await {
		Ok(listener) => listener,
		Err(err) => {
			eprintln!("La porta TCP {PORT} non e' disponibile: {err}");
			eprintln!("Liberala con: sudo fuser -k {PORT}/tcp  e poi riavvia il server.");
			std::process::exit(1);
		}
	};

	let mut aoi = AoiServer::new(variant);
	// Registro dei tick, solo se richiesto con REGISTRO_TICK (vedi TickLog in src/aoi.rs).
	let log = TickLog::from_env()?;
	let log_path = log.as_ref().map(|(_, path)| path.clone());
	if let Some((log, _)) = log {
		aoi.set_tick_log(log);
	}
	let shared: Shared = Arc::new(Mutex::new(State { aoi, next_client_id: 0 }));
	// Ogni 50 ms il tick prepara gli snapshot e li manda a tutti i client.
	let ticker = shared.clone();
	tokio::spawn(async move {
		let mut interval = tokio::time::interval(SERVER_TICK);
		loop {
			interval.tick().await;
			ticker.lock().unwrap().aoi.tick();
		}
	});

	println!("Server WebSocket in ascolto su wss://{}:{PORT}", host());
	// banco.sh aspetta la riga della variante per sapere che l'immagine Docker è aggiornata.
	println!("  Variante: {}", variant.name());
	println!("  Invio: {}", variant.description());
	println!("  Client (posizione, snapshot dei vicini ogni 50 ms): /");
	println!("  Bot (posizione):                                    /publish");
	if let Some(path) = log_path {
		println!("  Registro dei tick: {path}");
	}
	println!("Ctrl+C per fermare.");

	loop {
		let (stream, _) = listener.accept().await?;
		// Senza l'algoritmo di Nagle i messaggi piccoli partono subito, invece di aspettare
		// di essere raggruppati con i successivi.
		let _ = stream.set_nodelay(true);
		let shared = shared.clone();
		let acceptor = acceptor.clone();
		tokio::spawn(async move {
			let _ = handle(shared, acceptor, stream).await;
		});
	}
}
