//! Modello B: relay MoQ (moq-relay 0.15.8) con dentro il modulo AoI.
//!
//! Il relay inoltra i dati come sempre; in più questo modulo si comporta da server di gioco:
//! - legge le tracce `aoi/entity/{id}/pos` dei bot e salva l'ultima posizione di ognuno;
//! - legge la traccia `aoi/viewer/{id}/pos` di ogni client;
//! - a ogni tick pubblica sulla traccia `aoi/nearby/{id}/state` lo snapshot del client,
//!   diviso in datagrammi QUIC da al massimo 1100 byte, tutti con il numero del tick;
//! - quando finisce la traccia di un bot o di un client, lo toglie e lo comunica ai client che
//!   lo avevano ricevuto sulla traccia `aoi/nearby/{id}/removed`. Questa traccia usa gli stream
//!   e non i datagrammi: una rimozione non si ripete, per cui non deve andare persa.
//!
//! Qui c'è solo la parte MoQ. La tabella dei bot e la scelta dei bot da mandare stanno
//! nel modulo `aoi` della libreria (src/aoi.rs), lo stesso usato dal server WebSocket del modello A.

use std::sync::{Arc, Mutex};

use moq_game::SERVER_TICK;
use moq_game::aoi::{AoiServer, Position, SnapshotSink, TickLog, Variant, bot_index, positions, removal_entry};
use moq_net::{Timestamp, broadcast, origin, track};
use moq_relay::{Config, Relay};

/// Dimensione massima di un datagramma dello snapshot. Un datagramma QUIC non può superare
/// circa 1200 byte e una parte serve alle intestazioni di QUIC e di MoQ.
const MAX_CHUNK_BYTES: usize = 1100;

/// La parte di trasporto di un client nel modello B: le tracce su cui escono i suoi snapshot e
/// le rimozioni.
struct Viewer {
	state: track::Producer,
	removed: track::Producer,
	/// Non viene mai letto, ma va tenuto: finché esiste il broadcast resta annunciato.
	_broadcast: broadcast::Producer,
}

impl SnapshotSink for Viewer {
	/// Tutti i datagrammi dello stesso snapshot hanno come numero di sequenza il tick,
	/// così il client sa quali pezzi vanno messi insieme.
	///
	/// Le rimozioni partono invece in un frame della traccia `removed`, in un gruppo nuovo, cioè
	/// su uno stream QUIC: se un pacchetto va perso, QUIC lo ritrasmette.
	fn send(&mut self, tick: u64, entries: &[&str], removed: &[String]) {
		let payloads = chunks(entries);
		let now = Timestamp::now();
		for payload in payloads {
			let _ = self.state.insert_datagram(tick, now, payload.into_bytes());
		}
		if !removed.is_empty() {
			let items: Vec<String> = removed.iter().map(|id| removal_entry(id)).collect();
			let _ = self.removed.write_frame(now, format!("[{}]", items.join(",")).into_bytes());
		}
	}
}

/// Stato condiviso tra i task del modulo: la logica comune, con i client indicati per id.
type Shared = Arc<Mutex<AoiServer<String, Viewer>>>;

/// Si iscrive alla traccia `pos` del broadcast indicato e passa ogni datagramma,
/// già trasformato in posizioni, alla funzione ricevuta. Finisce quando la traccia si chiude.
async fn read_track(
	consumer: origin::Consumer,
	path: String,
	mut on_positions: impl FnMut(Vec<Position>),
) -> anyhow::Result<()> {
	let broadcast = consumer.request_broadcast(path.as_str()).await?;
	let mut subscriber = broadcast.track("pos")?.subscribe(None).await?;
	while let Some(datagram) = subscriber.recv_datagram().await? {
		on_positions(positions(&datagram.payload));
	}
	Ok(())
}

/// Un task per ogni bot annunciato: le sue posizioni finiscono nella tabella. Quando la sua
/// traccia finisce, perché il bot ha chiuso la pubblicazione o la sua sessione è caduta, il bot
/// esce dal gioco.
fn run_entity(shared: Shared, consumer: origin::Consumer, path: String, id: String) {
	tokio::spawn(async move {
		let reader = shared.clone();
		let _ = read_track(consumer, path, move |positions| {
			let mut aoi = reader.lock().unwrap();
			for position in positions {
				aoi.store_bot(position);
			}
		})
		.await;
		if let Some(index) = bot_index(&id) {
			shared.lock().unwrap().remove_bot(index);
		}
	});
}

/// Per ogni client annunciato crea la sua traccia di uscita, lo registra nel modulo
/// e poi legge la sua posizione finché il client resta collegato. Quando la traccia del
/// client si chiude, il client viene tolto dal modulo.
fn run_viewer(
	shared: Shared,
	producer: origin::Producer,
	consumer: origin::Consumer,
	root: String,
	path: String,
	id: String,
) {
	// Un client già registrato può essere annunciato di nuovo: lo si ignora.
	if shared.lock().unwrap().contains(&id) {
		return;
	}
	// Broadcast `aoi/nearby/{id}` con la traccia `state`, a cui il client si iscrive per ricevere gli snapshot.
	let nearby_path = format!("{root}/aoi/nearby/{id}");
	let Ok(nearby) = producer.create_broadcast(nearby_path.as_str()) else {
		return;
	};
	if nearby.announce(Default::default()).is_err() {
		return;
	}
	let Ok(state) = nearby.create_track("state", None) else {
		return;
	};
	let Ok(removed) = nearby.create_track("removed", None) else {
		return;
	};
	shared.lock().unwrap().connect(id.clone(), Viewer { state, removed, _broadcast: nearby });
	tokio::spawn(async move {
		let reader = shared.clone();
		let key = id.clone();
		let _ = read_track(consumer, path, move |positions| {
			let mut aoi = reader.lock().unwrap();
			if !aoi.contains(&key) {
				return;
			}
			for position in positions {
				aoi.move_client(&key, position);
			}
		})
		.await;
		shared.lock().unwrap().disconnect(&id);
	});
}

/// Divide le voci di uno snapshot in array JSON da al massimo MAX_CHUNK_BYTES byte,
/// perché un datagramma QUIC non può superare circa 1200 byte. Una voce non viene mai
/// spezzata: se non ci sta, chiude il pezzo corrente e ne apre uno nuovo.
/// Senza voci non c'è nessun pezzo (il modulo non manda snapshot vuoti).
fn chunks(entries: &[&str]) -> Vec<String> {
	let mut chunks = Vec::new();
	let mut current = String::from("[");
	for entry in entries {
		if current.len() > 1 && current.len() + 1 + entry.len() + 1 > MAX_CHUNK_BYTES {
			current.push(']');
			chunks.push(std::mem::replace(&mut current, String::from("[")));
		}
		if current.len() > 1 {
			current.push(',');
		}
		current.push_str(entry);
	}
	if current.len() > 1 {
		current.push(']');
		chunks.push(current);
	}
	chunks
}

/// Avvia il modulo: il timer del tick e il task che guarda gli annunci sotto la radice
/// per capire quando si collegano bot e client.
fn spawn_aoi(producer: origin::Producer, root: String, variant: Variant, log: Option<TickLog>) {
	let mut aoi = AoiServer::new(variant);
	if let Some(log) = log {
		aoi.set_tick_log(log);
	}
	let shared: Shared = Arc::new(Mutex::new(aoi));
	let consumer = producer.consume();
	let entity_prefix = format!("{root}/aoi/entity/");
	let viewer_prefix = format!("{root}/aoi/viewer/");

	let ticker = shared.clone();
	tokio::spawn(async move {
		let mut interval = tokio::time::interval(SERVER_TICK);
		loop {
			interval.tick().await;
			ticker.lock().unwrap().tick();
		}
	});

	// Il relay avvisa di ogni broadcast annunciato o ritirato. Interessano solo gli annunci
	// del tipo aoi/entity/{id} (un bot) e aoi/viewer/{id} (un client).
	tokio::spawn(async move {
		let mut announced = consumer.announced();
		while let Some(update) = announced.next().await {
			if !update.kind.is_active() {
				continue;
			}
			let path = update.prefix.as_str().to_string();
			if let Some(id) = path.strip_prefix(&entity_prefix) {
				if !id.is_empty() && !id.contains('/') {
					run_entity(shared.clone(), consumer.consume(), path.clone(), id.to_string());
				}
			} else if let Some(id) = path.strip_prefix(&viewer_prefix)
				&& !id.is_empty()
				&& !id.contains('/')
			{
				run_viewer(
					shared.clone(),
					producer.clone(),
					consumer.consume(),
					root.clone(),
					path.clone(),
					id.to_string(),
				);
			}
		}
	});
}

/// Avvia il relay con le stesse opzioni di moq-relay (porta, certificato, permessi) e il
/// modulo AoI sull'origine del relay, cioè l'insieme dei broadcast annunciati da tutte le
/// sessioni collegate.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
	// Libreria crittografica usata da QUIC.
	let variant = Variant::from_env().unwrap_or_else(|err| {
		eprintln!("{err}");
		std::process::exit(1)
	});
	moq_tokio::crypto::install_default().expect("failed to install default crypto provider");
	// Radice sotto cui il modulo cerca le tracce: "anon", il percorso a cui si collegano bot e client.
	let root = std::env::var("AOI_ROOT").unwrap_or_else(|_| "anon".to_string());
	// Registro dei tick, solo se richiesto con REGISTRO_TICK (vedi TickLog in src/aoi.rs).
	let log = TickLog::from_env()?;
	let log_path = log.as_ref().map(|(_, path)| path.clone());
	let relay = Relay::load(Config::load()?).await?;
	spawn_aoi(relay.cluster().origin.clone(), root.clone(), variant, log.map(|(log, _)| log));
	println!(
		"Relay con server AoI (moq-relay 0.15.8) in ascolto su {}, radice {root}, snapshot ogni 50 ms in datagrammi da al massimo {MAX_CHUNK_BYTES} byte",
		relay.quic_addr()?
	);
	// banco.sh aspetta la riga della variante per sapere che l'immagine Docker è aggiornata.
	println!("Variante: {}", variant.name());
	println!("Invio: {}", variant.description());
	if let Some(path) = log_path {
		println!("Registro dei tick: {path}");
	}
	relay.run().await
}

#[cfg(test)]
mod tests {
	use super::*;

	// Anche senza bot vicini il client deve ricevere qualcosa a ogni tick.
	#[test]
	fn no_entries_no_datagrams() {
		assert!(chunks(&[]).is_empty());
		assert_eq!(chunks(&[r#"["e0",1,2,3]"#]), vec![r#"[["e0",1,2,3]]"#.to_string()]);
	}

	// 300 voci non stanno in un datagramma: ogni pezzo deve restare sotto il limite e,
	// rimettendo insieme i pezzi, devono tornare tutte le voci nello stesso ordine.
	#[test]
	fn chunks_stay_under_the_limit_and_keep_every_entry_in_order() {
		let owned: Vec<String> =
			(0..300).map(|i| format!(r#"["e{i}",{}.25,{}.5,1762460000123.4]"#, i * 3, i * 7)).collect();
		let entries: Vec<&str> = owned.iter().map(String::as_str).collect();
		let payloads = chunks(&entries);
		assert!(payloads.len() > 1);
		let mut rebuilt = Vec::new();
		for payload in &payloads {
			assert!(payload.len() <= MAX_CHUNK_BYTES);
			// Ogni pezzo deve essere un array JSON valido: lo rileggo con la stessa funzione del modulo.
			rebuilt.extend(positions(payload.as_bytes()).into_iter().map(|p| p.entry));
		}
		assert_eq!(rebuilt, owned);
	}
}
