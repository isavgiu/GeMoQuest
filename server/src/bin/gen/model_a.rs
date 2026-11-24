//! Bot del modello A: WebSocket verso il server di gioco.

use std::sync::Arc;

use futures_util::SinkExt;
use moq_game::{host, position_message};
use tokio::sync::mpsc;
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::Message;

use crate::transport::{CONNECT_TIMEOUT, Transport};

/// Bot del modello A: mandano la posizione come messaggio di testo su una connessione
/// WebSocket sicura (wss) verso il server WebSocket.
pub(crate) struct WebSocketA {
	url: String,
	/// Configurazione TLS con i certificati di sistema, per verificare quello del server.
	connector: Connector,
}

impl Transport for WebSocketA {
	/// Il lato che scrive di un canale: i bot ci mettono i messaggi e un task li manda sul WebSocket.
	type Connection = mpsc::UnboundedSender<String>;

	const LABEL: &'static str = "Generatore A";
	const KIND: &'static str = "WebSocket";
	const SERVER: &'static str = "il server WebSocket";

	/// Server WebSocket sulla porta 80, percorso /publish (quello dei bot).
	fn url() -> String {
		format!("wss://{}:80/publish", host())
	}

	/// Configurazione TLS con i certificati delle autorità installati nel sistema.
	fn new(url: &str) -> Self {
		let mut roots = rustls::RootCertStore::empty();
		for cert in rustls_native_certs::load_native_certs().certs {
			let _ = roots.add(cert);
		}
		let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
		Self { url: url.to_string(), connector: Connector::Rustls(Arc::new(config)) }
	}

	/// Apre il WebSocket e avvia un task che manda, uno dopo l'altro, i messaggi messi nel
	/// canale dai bot del gruppo. Così i 40 bot non scrivono sul WebSocket nello stesso momento.
	/// Se il WebSocket si chiude il task finisce e gli invii successivi falliscono.
	async fn connect(&self) -> anyhow::Result<Self::Connection> {
		let (mut ws, _) = tokio::time::timeout(
			CONNECT_TIMEOUT,
			tokio_tungstenite::connect_async_tls_with_config(
				self.url.as_str(),
				None,
				true,
				Some(self.connector.clone()),
			),
		)
		.await??;
		let (tx, mut rx) = mpsc::unbounded_channel::<String>();
		tokio::spawn(async move {
			while let Some(text) = rx.recv().await {
				if ws.send(Message::text(text)).await.is_err() {
					break;
				}
			}
		});
		Ok(tx)
	}

	/// Ogni invio mette nel canale il messaggio con la posizione del bot.
	fn bot(
		&self,
		connection: &Self::Connection,
		id: String,
	) -> anyhow::Result<impl FnMut(f64, f64) -> bool + Send + 'static> {
		let tx = connection.clone();
		Ok(move |x, y| tx.send(position_message(&id, x, y)).is_ok())
	}
}
