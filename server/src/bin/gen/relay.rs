//! Parte comune dei modelli B e C: client MoQ e connessione QUIC al relay.

use moq_game::host;
use moq_net::origin;

use crate::transport::CONNECT_TIMEOUT;

/// Crea un client MoQ per collegarsi al relay: una sola connessione, senza ricollegarsi da
/// solo se cade (`once`), solo QUIC come nel browser (WebSocket spento) e porta locale scelta
/// dal sistema.
fn moq_client() -> anyhow::Result<moq_tokio::Client> {
	let mut config = moq_tokio::connect::Config::default();
	config.once = Some(true);
	config.websocket.enabled = Some(false);
	config.bind = Some("0.0.0.0:0".parse()?);
	Ok(config.init(Default::default())?)
}

/// Client MoQ e indirizzo del relay, usati sia dal modello B sia dal modello C.
pub(crate) struct Relay {
	client: moq_tokio::Client,
	url: url::Url,
}

/// Una connessione al relay: la sessione QUIC e l'origine su cui il gruppo pubblica le tracce.
pub(crate) struct MoqConnection {
	/// Non si usa direttamente, ma tenerla qui mantiene aperta la sessione.
	_session: moq_tokio::Connection,
	pub(crate) origin: origin::Producer,
}

impl Relay {
	/// Indirizzo del relay: porta 4443, o quella nella variabile MOQ_PORT.
	pub(crate) fn url() -> String {
		let port: u16 = std::env::var("MOQ_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(4443);
		format!("https://{}:{port}/anon", host())
	}

	/// Crea il client MoQ; se non ci riesce il programma si ferma.
	pub(crate) fn new(url: &str) -> Self {
		let client = match moq_client() {
			Ok(client) => client,
			Err(err) => {
				eprintln!("Impossibile creare il client MoQ: {err:#}");
				std::process::exit(1);
			}
		};
		Self { client, url: url.parse().expect("url valido") }
	}

	/// Apre una sessione con il relay. L'origine è l'elenco delle tracce che questa sessione
	/// pubblica: ogni traccia aggiunta dopo viene annunciata al relay.
	pub(crate) async fn connect(&self) -> anyhow::Result<MoqConnection> {
		let origin = moq_tokio::origin::spawn();
		let session = self.client.clone().with_publisher(origin.consume()).connect(self.url.clone());
		let session = tokio::time::timeout(CONNECT_TIMEOUT, session.established()).await??;
		Ok(MoqConnection { _session: session, origin })
	}
}
