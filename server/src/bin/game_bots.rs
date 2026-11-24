//! Programma del gioco GeMoQuest sulla macchina dei server: `MOQ_HOST=<indirizzo> game-bots`.
//!
//! Il gioco non ha un server che simula la partita: ogni browser muove il proprio giocatore,
//! calcola le guardie dall'orario e controlla da solo se viene avvistato. Questo programma è un
//! publisher MoQ come gli altri e si occupa soltanto delle gemme:
//!
//! - a ogni partita sceglie cinque gemme in punti casuali e pubblica la posizione di ognuna una
//!   volta sola, in un frame della traccia `position` del broadcast
//!   `spatial/{stanza}/cell-X-Y/gem-{partita}-{i}`, nella cella che la contiene. Il relay
//!   consegna l'ultimo frame anche a chi si iscrive dopo;
//! - segue le raccolte dei giocatori. Ogni client pubblica `spatial/{stanza}/collections/{id}`,
//!   traccia `collection`, con un frame `["gem-…","player-…"]` per ogni gemma che tocca. Tutti i
//!   frame stanno in un solo gruppo: i frame di un gruppo arrivano tutti e in ordine, mentre un
//!   gruppo superato da uno più recente può essere saltato;
//! - tiene il registro della partita. Per ogni gemma vale la prima raccolta che riceve: chiude
//!   il broadcast della gemma, che sparisce dalle mappe, e pubblica lo stato aggiornato in
//!   `spatial/{stanza}/match`, traccia `state`. Il registro serve perché un giocatore può
//!   essere eliminato o cadere, e chi entra dopo deve sapere quali gemme sono già state prese
//!   e da chi;
//! - quando tutte le gemme sono state raccolte la partita è finita per tutti. Dopo `PAUSE` ne
//!   comincia una nuova, con gemme nuove.
//!
//! Lo stato è un oggetto JSON con il numero della partita, le gemme, le raccolte (gemma →
//! giocatore) e se la partita è finita. Ogni client lo legge per il contatore, la classifica e
//! la fine della partita.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use moq_game::{DEFAULT_ROOM_ID, host, json_number};
use moq_net::{Timestamp, broadcast, origin, track};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

/// Numero di gemme di una partita.
const GEM_COUNT: usize = 5;
/// Mappa del gioco, con le stesse misure delle prove: 1000×1000 pixel.
const WORLD_W: f64 = 1000.0;
const WORLD_H: f64 = 1000.0;
/// Distanza minima delle gemme dal bordo della mappa.
const GEM_BORDER: f64 = 60.0;
/// Lato delle celle del gioco, uguale a DEFAULT_CELL_SIZE in client/src/network/cells.ts e al
/// lato delle celle quadrate del modello C.
const CELL_SIZE: f64 = 140.0;
/// Attesa tra la fine di una partita e l'inizio della successiva.
const PAUSE: Duration = Duration::from_secs(5);
/// Tempo massimo per collegarsi al relay.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Generatore pseudocasuale xorshift. Il seme viene dall'ora, per cui le gemme sono in punti
/// diversi a ogni avvio.
struct Random(u64);

impl Random {
	/// Seme preso dall'ora attuale; `| 1` evita il seme 0, da cui xorshift darebbe solo zeri.
	fn new() -> Self {
		let seed = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(1);
		Self(seed | 1)
	}

	/// Prossimo numero della sequenza, scalato nell'intervallo [min, max).
	fn range(&mut self, min: f64, max: f64) -> f64 {
		self.0 ^= self.0 << 13;
		self.0 ^= self.0 >> 7;
		self.0 ^= self.0 << 17;
		min + (self.0 >> 11) as f64 / (1u64 << 53) as f64 * (max - min)
	}
}

/// Una gemma della partita: identificativo e posizione, che non cambia.
struct Gem {
	id: String,
	x: f64,
	y: f64,
}

/// Il registro di una partita: le gemme e, per ognuna, chi l'ha raccolta.
struct Round {
	number: u64,
	gems: Vec<Gem>,
	collected: Vec<Option<String>>,
}

impl Round {
	/// Partita `number` con cinque gemme in punti casuali, lontane dal bordo.
	fn new(number: u64, rng: &mut Random) -> Self {
		let gems: Vec<Gem> = (0..GEM_COUNT)
			.map(|i| Gem {
				id: format!("gem-{number}-{i}"),
				x: rng.range(GEM_BORDER, WORLD_W - GEM_BORDER),
				y: rng.range(GEM_BORDER, WORLD_H - GEM_BORDER),
			})
			.collect();
		Self { number, collected: vec![None; gems.len()], gems }
	}

	/// Raccolta della gemma `gem` da parte di `player`. Restituisce l'indice della gemma se la
	/// raccolta vale, cioè se la gemma è di questa partita e nessuno l'ha ancora presa.
	fn claim(&mut self, gem: &str, player: &str) -> Option<usize> {
		let index = self.gems.iter().position(|g| g.id == gem)?;
		if self.collected[index].is_some() {
			return None;
		}
		self.collected[index] = Some(player.to_string());
		Some(index)
	}

	/// Vero quando tutte le gemme sono state raccolte.
	fn finished(&self) -> bool {
		self.collected.iter().all(Option::is_some)
	}

	/// Stato della partita in JSON, letto da ogni client.
	fn state(&self) -> String {
		let mut collected = Map::new();
		for (gem, player) in self.gems.iter().zip(&self.collected) {
			if let Some(player) = player {
				collected.insert(gem.id.clone(), Value::from(player.as_str()));
			}
		}
		json!({
			"round": self.number,
			"gems": self.gems.iter().map(|g| g.id.as_str()).collect::<Vec<_>>(),
			"collected": collected,
			"finished": self.finished(),
		})
		.to_string()
	}
}

/// Pubblicazione di una gemma. Broadcast e traccia vanno tenuti in vita: la traccia conserva
/// l'unico frame per chi si iscrive dopo, e chiudere il broadcast toglie la gemma dalle mappe.
struct GemPublication {
	broadcast: broadcast::Producer,
	_track: track::Producer,
}

/// Pubblica la posizione di una gemma, una volta sola, nella cella che la contiene.
fn publish_gem(origin: &origin::Producer, gem: &Gem) -> Option<GemPublication> {
	let (cx, cy) = ((gem.x / CELL_SIZE).floor() as i64, (gem.y / CELL_SIZE).floor() as i64);
	let path = format!("spatial/{DEFAULT_ROOM_ID}/cell-{cx}-{cy}/{}", gem.id);
	let broadcast = origin.publish(path.as_str(), Default::default()).ok()?;
	let mut track = broadcast.create_track("position", None).ok()?;
	// Gli id sono gem-N-I, per cui si possono scrivere tra virgolette così come sono.
	let state = format!("[{{\"id\":\"{}\",\"x\":{},\"y\":{}}}]", gem.id, json_number(gem.x), json_number(gem.y));
	track.write_frame(Timestamp::now(), state.into_bytes()).ok()?;
	Some(GemPublication { broadcast, _track: track })
}

/// Legge una raccolta `["gem-…","player-…"]`. Vale solo se il giocatore del messaggio è chi
/// pubblica il broadcast, così nessuno può raccogliere a nome di un altro.
fn parse_claim(payload: &[u8], publisher: &str) -> Option<String> {
	let value: Value = serde_json::from_slice(payload).ok()?;
	let [gem, player] = value.as_array()?.as_slice() else { return None };
	if player.as_str()? != publisher {
		return None;
	}
	Some(gem.as_str()?.to_string())
}

/// Legge le raccolte di un giocatore e le passa al ciclo principale.
async fn read_claims(
	consumer: origin::Consumer,
	path: String,
	player: String,
	claims: mpsc::UnboundedSender<(String, String)>,
) -> anyhow::Result<()> {
	let broadcast = consumer.request_broadcast(path.as_str()).await?;
	// Il client scrive tutte le raccolte nello stesso gruppo; se si ricollega ne apre uno nuovo.
	let mut subscriber = broadcast.track("collection")?.subscribe(None).await?.ordered();
	while let Some(mut group) = subscriber.next_group().await? {
		while let Some(frame) = group.read_frame().await? {
			if let Some(gem) = parse_claim(&frame.payload, &player) {
				let _ = claims.send((gem, player.clone()));
			}
		}
	}
	Ok(())
}

/// Segue gli annunci dei broadcast delle raccolte e avvia un lettore per ogni giocatore.
fn watch_claims(consumer: origin::Consumer, claims: mpsc::UnboundedSender<(String, String)>) {
	let prefix = format!("spatial/{DEFAULT_ROOM_ID}/collections/");
	tokio::spawn(async move {
		let mut announced = consumer.announced();
		while let Some(update) = announced.next().await {
			if !update.kind.is_active() {
				continue;
			}
			let path = update.prefix.as_str().to_string();
			let Some(player) = path.strip_prefix(&prefix) else { continue };
			if player.is_empty() || player.contains('/') {
				continue;
			}
			tokio::spawn(read_claims(consumer.clone(), path.clone(), player.to_string(), claims.clone()));
		}
	});
}

/// Si collega al relay del gioco (porta 443 di MOQ_HOST): pubblica le gemme e lo stato e riceve
/// gli annunci delle raccolte.
async fn connect(origin: &origin::Producer) -> anyhow::Result<moq_tokio::Connection> {
	let mut config = moq_tokio::connect::Config::default();
	config.websocket.enabled = Some(false);
	config.bind = Some("0.0.0.0:0".parse()?);
	let client = config.init(Default::default())?;
	let url: url::Url = format!("https://{}/anon", host()).parse()?;
	let session = client.with_origin(origin.clone()).connect(url);
	Ok(tokio::time::timeout(CONNECT_TIMEOUT, session.established()).await??)
}

/// Comincia la partita `number`: gemme nuove pubblicate nelle loro celle e stato iniziale.
fn start_round(
	number: u64,
	rng: &mut Random,
	origin: &origin::Producer,
	state: &mut track::Producer,
) -> (Round, Vec<Option<GemPublication>>) {
	let round = Round::new(number, rng);
	let gems = round.gems.iter().map(|gem| publish_gem(origin, gem)).collect();
	let _ = state.write_frame(Timestamp::now(), round.state().into_bytes());
	println!("Partita {number}: {GEM_COUNT} gemme pubblicate.");
	(round, gems)
}

#[tokio::main]
async fn main() {
	// Libreria crittografica usata da QUIC.
	moq_tokio::crypto::install_default().expect("failed to install default crypto provider");
	let mut rng = Random::new();

	// L'origine raccoglie i broadcast di questo programma e quelli annunciati dal relay; la
	// sessione va tenuta viva fino alla fine.
	let origin = moq_tokio::origin::spawn();
	let _session = match connect(&origin).await {
		Ok(session) => session,
		Err(err) => {
			eprintln!("Connessione al relay non riuscita: {err}");
			std::process::exit(1);
		}
	};

	let (claims_tx, mut claims) = mpsc::unbounded_channel();
	watch_claims(origin.consume(), claims_tx);

	let state_path = format!("spatial/{DEFAULT_ROOM_ID}/match");
	let Ok(state_broadcast) = origin.publish(state_path.as_str(), Default::default()) else {
		eprintln!("Pubblicazione dello stato non riuscita");
		std::process::exit(1);
	};
	let Ok(mut state) = state_broadcast.create_track("state", None) else {
		eprintln!("Traccia dello stato non creata");
		std::process::exit(1);
	};
	println!("Stanza \"{DEFAULT_ROOM_ID}\", celle da {CELL_SIZE} px. Ctrl+C per fermare.");

	let (mut round, mut gems) = start_round(1, &mut rng, &origin, &mut state);
	let mut next_round: Option<tokio::time::Instant> = None;
	loop {
		tokio::select! {
			Some((gem, player)) = claims.recv() => {
				let Some(index) = round.claim(&gem, &player) else { continue };
				// La gemma raccolta sparisce dalle mappe: il relay ritira il suo annuncio.
				if let Some(publication) = gems[index].take() {
					publication.broadcast.close();
				}
				let _ = state.write_frame(Timestamp::now(), round.state().into_bytes());
				println!("Partita {}: {gem} raccolta da {player}.", round.number);
				if round.finished() {
					println!("Partita {} finita.", round.number);
					next_round = Some(tokio::time::Instant::now() + PAUSE);
				}
			}
			_ = tokio::time::sleep_until(next_round.unwrap_or_else(tokio::time::Instant::now)), if next_round.is_some() => {
				next_round = None;
				(round, gems) = start_round(round.number + 1, &mut rng, &origin, &mut state);
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	// Per ogni gemma vale la prima raccolta; le altre, e quelle di gemme che non sono della
	// partita, non cambiano niente.
	#[test]
	fn the_first_claim_of_a_gem_wins() {
		let mut round = Round::new(3, &mut Random(7));
		assert_eq!(round.claim("gem-3-1", "player-a"), Some(1));
		assert_eq!(round.claim("gem-3-1", "player-b"), None);
		assert_eq!(round.claim("gem-2-1", "player-b"), None);
		assert_eq!(round.claim("gem-3-9", "player-b"), None);
		assert!(!round.finished());
		let state: Value = serde_json::from_str(&round.state()).unwrap();
		assert_eq!(state["round"], 3);
		assert_eq!(state["collected"], json!({"gem-3-1": "player-a"}));
		assert_eq!(state["finished"], false);
		assert_eq!(state["gems"].as_array().unwrap().len(), GEM_COUNT);
	}

	// La partita finisce quando sono state raccolte tutte le gemme, anche da giocatori diversi.
	#[test]
	fn the_round_ends_when_every_gem_is_collected() {
		let mut round = Round::new(1, &mut Random(11));
		for i in 0..GEM_COUNT {
			let player = if i % 2 == 0 { "player-a" } else { "player-b" };
			round.claim(&format!("gem-1-{i}"), player);
		}
		assert!(round.finished());
		let state: Value = serde_json::from_str(&round.state()).unwrap();
		assert_eq!(state["finished"], true);
		assert_eq!(state["collected"].as_object().unwrap().len(), GEM_COUNT);
	}

	// Le gemme stanno dentro la mappa, lontane dal bordo.
	#[test]
	fn gems_lie_inside_the_map() {
		let mut rng = Random(5);
		for number in 0..200 {
			for gem in Round::new(number, &mut rng).gems {
				assert!((GEM_BORDER..WORLD_W - GEM_BORDER).contains(&gem.x));
				assert!((GEM_BORDER..WORLD_H - GEM_BORDER).contains(&gem.y));
			}
		}
	}

	// Una raccolta vale solo se il giocatore del messaggio è chi la pubblica.
	#[test]
	fn a_claim_must_come_from_its_player() {
		assert_eq!(parse_claim(br#"["gem-1-0","player-a"]"#, "player-a"), Some("gem-1-0".to_string()));
		assert_eq!(parse_claim(br#"["gem-1-0","player-b"]"#, "player-a"), None);
		assert_eq!(parse_claim(br#"["gem-1-0"]"#, "player-a"), None);
		assert_eq!(parse_claim(b"rotto", "player-a"), None);
	}
}
