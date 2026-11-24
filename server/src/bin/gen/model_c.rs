//! Bot del modello C: MoQ ad aree, relay senza modifiche.

use moq_game::publication::PendingPosition;
use moq_game::spatial::Geometry;
use moq_game::{CELL_SUB_CELL_SIZE, DEFAULT_ROOM_ID, position_entry, wall_now};
use moq_net::{Timestamp, broadcast, origin, track};

use crate::relay::{MoqConnection, Relay};
use crate::transport::Transport;

/// Bot del modello C: ognuno pubblica la sua posizione nel broadcast della cella in cui si
/// trova, `spatial/{stanza}/cell-X-Y/{id}` con i quadrati o `hex-Q-R` con gli
/// esagoni (vedi src/spatial.rs). Quando cambia cella apre il broadcast della cella nuova e,
/// se l'apertura riesce, chiude quello vecchio, così i client iscritti alla cella nuova
/// cominciano a riceverlo. In entrambe le varianti ogni campionamento è inviato una sola
/// volta, tramite il buffer dell'ultima posizione (flag to_send).
pub(crate) struct MoqC {
	geometry: Geometry,
	relay: Relay,
	room: String,
}

/// Broadcast e traccia di un bot del modello C nella cella in cui si trova adesso.
struct CellTrack {
	id: String,
	/// Nome della cella attuale (None prima del primo invio).
	cell: Option<String>,
	broadcast: Option<broadcast::Producer>,
	track: Option<track::Producer>,
	/// Ultima posizione in attesa di invio, in entrambe le varianti; il relay non mantiene
	/// questo stato.
	pending: PendingPosition,
}

impl CellTrack {
	/// Manda la posizione (x, y). Se il bot è entrato in un'altra cella, prima pubblica il
	/// broadcast della cella nuova e, se ci riesce, chiude quello della cella vecchia; se non ci
	/// riesce resta nella cella vecchia e ritenta all'invio successivo.
	/// Restituisce true quando il datagramma è stato mandato.
	fn write(&mut self, origin: &origin::Producer, room: &str, geometry: Geometry, x: f64, y: f64) -> bool {
		let t = wall_now();
		let payload = format!("[{}]", position_entry(&self.id, x, y, t));
		self.pending.receive(t, payload);
		let cell = geometry.cell(x, y, CELL_SUB_CELL_SIZE);
		if self.cell.as_deref() != Some(cell.as_str()) {
			let Ok(broadcast) =
				origin.publish(format!("spatial/{room}/{cell}/{}", self.id).as_str(), Default::default())
			else {
				return false;
			};
			let Ok(track) = broadcast.create_track("position", None) else {
				return false;
			};
			if let Some(old) = self.broadcast.take() {
				old.close();
			}
			self.broadcast = Some(broadcast);
			self.track = Some(track);
			self.cell = Some(cell);
			self.pending.republish();
		}
		let Some(track) = self.track.as_mut() else { return false };
		let Some(data) = self.pending.pending() else { return false };
		let sent = track.append_datagram(Timestamp::now(), data.as_bytes().to_vec()).is_ok();
		if sent {
			self.pending.mark_sent();
		}
		sent
	}
}

impl Transport for MoqC {
	type Connection = MoqConnection;

	const LABEL: &'static str = "Generatore C";
	const KIND: &'static str = "QUIC";
	const SERVER: &'static str = "il relay";

	/// Il relay, come per il modello B.
	fn url() -> String {
		Relay::url()
	}

	/// Le prove del modello C usano una stanza separata da quella del gioco.
	fn new(url: &str) -> Self {
		let geometry = Geometry::from_env().unwrap_or_else(|err| {
			eprintln!("{err}");
			std::process::exit(1)
		});
		let suffix = if geometry == Geometry::Hex { "-esagoni" } else { "" };
		Self { relay: Relay::new(url), room: format!("{DEFAULT_ROOM_ID}-bench{suffix}"), geometry }
	}

	/// Apre una sessione con il relay.
	async fn connect(&self) -> anyhow::Result<Self::Connection> {
		self.relay.connect().await
	}

	/// Il broadcast si apre al primo invio, quando si sa in quale cella si trova il bot.
	fn bot(
		&self,
		connection: &Self::Connection,
		id: String,
	) -> anyhow::Result<impl FnMut(f64, f64) -> bool + Send + 'static> {
		let origin = connection.origin.clone();
		let room = self.room.clone();
		let geometry = self.geometry;
		let mut cell = CellTrack { id, cell: None, broadcast: None, track: None, pending: PendingPosition::default() };
		Ok(move |x, y| cell.write(&origin, &room, geometry, x, y))
	}
}
