//! Bot del modello B: MoQ con il modulo AoI nel relay.

use moq_game::position_message;
use moq_net::Timestamp;

use crate::relay::{MoqConnection, Relay};
use crate::transport::Transport;

/// Bot del modello B: ognuno pubblica la traccia `pos` nel broadcast `aoi/entity/{id}`, che
/// il modulo AoI del relay legge. Ogni posizione è un datagramma QUIC.
pub(crate) struct MoqB {
	relay: Relay,
}

impl Transport for MoqB {
	type Connection = MoqConnection;

	const LABEL: &'static str = "Generatore B";
	const KIND: &'static str = "QUIC";
	const SERVER: &'static str = "il relay";

	/// Il relay, come per il modello C.
	fn url() -> String {
		Relay::url()
	}

	/// Crea il client MoQ.
	fn new(url: &str) -> Self {
		Self { relay: Relay::new(url) }
	}

	/// Apre una sessione con il relay.
	async fn connect(&self) -> anyhow::Result<Self::Connection> {
		self.relay.connect().await
	}

	/// Pubblica il broadcast del bot una volta sola; ogni invio aggiunge un datagramma alla traccia.
	fn bot(
		&self,
		connection: &Self::Connection,
		id: String,
	) -> anyhow::Result<impl FnMut(f64, f64) -> bool + Send + 'static> {
		let broadcast = connection.origin.publish(format!("aoi/entity/{id}").as_str(), Default::default())?;
		let mut track = broadcast.create_track("pos", None)?;
		Ok(move |x, y| {
			// Il broadcast va tenuto dentro la funzione: se venisse chiuso, il relay
			// smetterebbe di ricevere la traccia.
			let _keep = &broadcast;
			track.append_datagram(Timestamp::now(), position_message(&id, x, y).into_bytes()).is_ok()
		})
	}
}
