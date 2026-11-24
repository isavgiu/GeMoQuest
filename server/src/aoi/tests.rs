//! Test della logica comune di A e B: lettura dei messaggi, tabella dei bot e snapshot del
//! server nelle varianti to_send e griglia.

use super::*;

mod variant_tests {
	use super::*;

	#[test]
	fn reads_the_variant_name() {
		assert_eq!(Variant::parse(""), Ok(Variant::ToSend));
		assert_eq!(Variant::parse("to_send"), Ok(Variant::ToSend));
		assert_eq!(Variant::parse("griglia"), Ok(Variant::Grid));
		assert!(Variant::parse("base").is_err());
		assert_eq!(Variant::Grid.name(), "griglia");
	}
}

mod message_tests {
	use super::*;

	#[test]
	fn reads_every_position_in_the_message() {
		let read = positions(br#"[["e3",10.5,20,1762460000123.4],["client-ws",1,2,3]]"#);
		assert_eq!(read.len(), 2);
		assert_eq!(read[0].id, "e3");
		assert_eq!((read[0].x, read[0].y, read[0].t), (10.5, 20.0, 1762460000123.4));
		assert_eq!(read[0].entry, r#"["e3",10.5,20,1762460000123.4]"#);
		assert_eq!(read[1].entry, r#"["client-ws",1,2,3]"#);
	}

	// Si saltano le voci con tre elementi, con x scritta come testo, con l'id che non è un
	// testo, con un elemento in più o nel vecchio formato a oggetto; le altre restano.
	#[test]
	fn skips_items_that_are_not_four_element_arrays() {
		let read = positions(
			br#"[["e1",1,2],["e2","1",2,3],[5,1,2,3],["e4",4,5,6,7],{"id":"e6","x":1,"y":2,"t":3},["e8",8,9,10]]"#,
		);
		assert_eq!(read.len(), 1);
		assert_eq!(read[0].entry, r#"["e8",8,9,10]"#);
	}

	#[test]
	fn invalid_message_gives_empty_list() {
		assert!(positions(b"non json").is_empty());
		assert!(positions(br#"["e1",1,2,3]"#).is_empty());
		assert!(positions(b"").is_empty());
	}

	#[test]
	fn index_only_for_bot_ids() {
		assert_eq!(bot_index("e0"), Some(0));
		assert_eq!(bot_index("e12"), Some(12));
		assert_eq!(bot_index("client-ws"), None);
		assert_eq!(bot_index("e"), None);
		assert_eq!(bot_index("12"), None);
	}
}

mod table_tests {
	use super::*;

	fn bot(id: &str, x: f64, y: f64, t: f64) -> Position {
		positions(format!(r#"[["{id}",{x},{y},{t}]]"#).as_bytes()).remove(0)
	}

	#[test]
	fn grows_to_the_highest_index_and_keeps_the_last_position() {
		let mut table = BotTable::default();
		assert_eq!(table.store(bot("e4", 10.0, 20.0, 1.0)), Some(4));
		assert_eq!(table.len(), 5);
		assert_eq!(table.entry(2), None);
		assert_eq!(table.store(bot("e4", 30.0, 40.0, 2.0)), Some(4));
		assert_eq!((table.x(4), table.y(4)), (30.0, 40.0));
		assert_eq!(table.entry(4), Some(r#"["e4",30,40,2]"#));
	}

	#[test]
	fn an_older_position_is_ignored() {
		let mut table = BotTable::default();
		table.store(bot("e1", 10.0, 20.0, 5.0));
		assert_eq!(table.store(bot("e1", 99.0, 99.0, 4.0)), None);
		assert_eq!((table.x(1), table.y(1)), (10.0, 20.0));
	}

	#[test]
	fn ignores_positions_that_are_not_from_bots() {
		let mut table = BotTable::default();
		assert!(table.store(bot("client-ws", 10.0, 20.0, 1.0)).is_none());
		assert!(table.is_empty());
	}
}

mod server_tests {
	use std::cell::RefCell;
	use std::rc::Rc;

	use super::*;

	// Ogni snapshot ricevuto con almeno una posizione: numero del tick e voci.
	type Sent = Rc<RefCell<Vec<(u64, Vec<String>)>>>;

	// Il primo campo raccoglie gli snapshot con almeno una posizione, il secondo le rimozioni
	// (numero del tick e id delle entità tolte).
	#[derive(Clone, Default)]
	struct Recorder(Sent, Sent);

	impl SnapshotSink for Recorder {
		fn send(&mut self, tick: u64, entries: &[&str], removed: &[String]) {
			if !entries.is_empty() {
				self.0.borrow_mut().push((tick, entries.iter().map(|e| e.to_string()).collect()));
			}
			if !removed.is_empty() {
				self.1.borrow_mut().push((tick, removed.to_vec()));
			}
		}
	}

	// Tutte le rimozioni ricevute, nell'ordine.
	fn removals(recorder: &Recorder) -> Vec<String> {
		recorder.1.borrow().iter().flat_map(|(_, ids)| ids.clone()).collect()
	}

	// Generatore pseudocasuale semplice, così ogni esecuzione dei test usa gli stessi dati.
	struct Lcg(u64);

	impl Lcg {
		fn next(&mut self) -> f64 {
			self.0 = (self.0 * 1664525 + 1013904223) % 4294967296;
			self.0 as f64 / 4294967296.0
		}

		fn below(&mut self, n: usize) -> usize {
			(self.next() * n as f64) as usize
		}
	}

	fn position(id: &str, x: f64, y: f64, t: f64) -> Position {
		positions(format!(r#"[["{id}",{x},{y},{t}]]"#).as_bytes()).remove(0)
	}

	fn ids(entries: &[String]) -> Vec<String> {
		entries.iter().map(|e| positions(format!("[{e}]").as_bytes()).remove(0).id).collect()
	}

	// Id delle voci dell'ultimo snapshot ricevuto.
	fn last_ids(recorder: &Recorder) -> Vec<String> {
		ids(&recorder.0.borrow().last().unwrap().1)
	}

	// Numero di snapshot ricevuti.
	fn count(recorder: &Recorder) -> usize {
		recorder.0.borrow().len()
	}

	// Calcolo di riferimento scritto nel modo più diretto, senza AoiServer: per ogni client si
	// scorrono tutti i bot e tutti gli altri client e si tengono quelli entro il raggio. Al primo
	// tick AoiServer non ha ancora mandato niente a nessuno, per cui deve dare esattamente gli
	// stessi snapshot.
	#[derive(Default)]
	struct Reference {
		xs: Vec<f64>,
		ys: Vec<f64>,
		entries: Vec<Option<String>>,
		clients: HashMap<u64, ReferenceClient>,
	}

	struct ReferenceClient {
		x: f64,
		y: f64,
		radius: f64,
		entry: Option<String>,
	}

	fn reference_store(state: &mut Reference, position: Position) {
		let Some(index) = bot_index(&position.id) else { return };
		if state.xs.len() <= index {
			state.xs.resize(index + 1, 0.0);
			state.ys.resize(index + 1, 0.0);
			state.entries.resize(index + 1, None);
		}
		state.xs[index] = position.x;
		state.ys[index] = position.y;
		state.entries[index] = Some(position.entry);
	}

	fn reference_snapshot(state: &Reference, key: u64, client: &ReferenceClient) -> Vec<String> {
		let mut entries = Vec::new();
		for (index, entry) in state.entries.iter().enumerate() {
			if let Some(entry) = entry
				&& (state.xs[index] - client.x).hypot(state.ys[index] - client.y) <= client.radius
			{
				entries.push(entry.clone());
			}
		}
		for (other_key, other) in &state.clients {
			if *other_key != key
				&& let Some(entry) = &other.entry
				&& (other.x - client.x).hypot(other.y - client.y) <= client.radius
			{
				entries.push(entry.clone());
			}
		}
		entries
	}

	// Riempie con gli stessi dati casuali il server e il riferimento: fino a 400 bot
	// (alcuni indici vuoti, alcuni bot con due posizioni) e i client indicati, ognuno in un
	// punto a caso o ancora nella posizione di partenza.
	fn fill(rng: &mut Lcg, clients: u64) -> (AoiServer<u64, Recorder>, Reference, Vec<Recorder>) {
		let mut server = AoiServer::new(Variant::ToSend);
		let mut reference = Reference::default();
		for step in 0..rng.below(400) {
			let id = format!("e{}", rng.below(400));
			let (x, y, t) = (rng.next() * 1000.0, rng.next() * 1000.0, 1762460000000.0 + step as f64);
			server.store_bot(position(&id, x, y, t));
			reference_store(&mut reference, position(&id, x, y, t));
		}
		let recorders: Vec<Recorder> = (0..clients).map(|_| Recorder::default()).collect();
		for (key, recorder) in recorders.iter().enumerate() {
			let key = key as u64;
			server.connect(key, recorder.clone());
			let mut client = ReferenceClient { x: START_X, y: START_Y, radius: VIEW_RADIUS, entry: None };
			if rng.next() < 0.8 {
				let moved =
					position(&format!("client-{key}"), 200.0 + rng.next() * 600.0, 200.0 + rng.next() * 600.0, 5.0);
				(client.x, client.y, client.entry) = (moved.x, moved.y, Some(moved.entry.clone()));
				server.move_client(&key, moved);
			}
			reference.clients.insert(key, client);
		}
		(server, reference, recorders)
	}

	// In 300 situazioni casuali con un client e 100 con quattro, il primo snapshot deve essere
	// identico a quello del riferimento; quando sarebbe vuoto non parte niente.
	#[test]
	fn first_snapshot_matches_the_reference() {
		let mut rng = Lcg(7);
		for (clients, cases) in [(1, 300), (4, 100)] {
			for _ in 0..cases {
				let (mut server, reference, recorders) = fill(&mut rng, clients);
				server.tick();
				for (key, recorder) in recorders.iter().enumerate() {
					let sent = recorder.0.borrow();
					let mut expected = reference_snapshot(&reference, key as u64, &reference.clients[&(key as u64)]);
					if expected.is_empty() {
						assert!(sent.is_empty());
						continue;
					}
					assert_eq!(sent.len(), 1);
					let mut got = sent[0].1.clone();
					// Con più client l'ordine degli altri client dipende dalla HashMap.
					if clients > 1 {
						got.sort();
						expected.sort();
					}
					assert_eq!(got, expected);
				}
			}
		}
	}

	// Senza niente nel raggio non parte niente; i tick si contano lo stesso (il primo snapshot
	// arriva al tick 2) e un client scollegato non riceve più niente.
	#[test]
	fn nothing_is_sent_without_positions_or_after_disconnection() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(1, recorder.clone());
		server.tick();
		server.tick();
		assert_eq!(count(&recorder), 0);
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.disconnect(&1);
		server.store_bot(position("e0", START_X + 1.0, START_Y, 2.0));
		server.tick();
		let sent = recorder.0.borrow();
		assert_eq!(sent.iter().map(|(t, _)| *t).collect::<Vec<_>>(), vec![2]);
		assert!(!server.contains(&1));
	}

	// e1 non ha mai mandato una posizione, e2 è a 100 dal client, e3 a 141.
	#[test]
	fn only_bots_within_the_radius_are_sent() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.move_client(&0, position("client-0", 500.0, 500.0, 1.0));
		for (id, x) in [("e0", 500.0), ("e2", 600.0), ("e3", 641.0)] {
			server.store_bot(position(id, x, 500.0, 1.0));
		}
		server.tick();
		assert_eq!(last_ids(&recorder), vec!["e0", "e2"]);
	}

	#[test]
	fn with_to_send_a_position_is_sent_once() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.store_bot(position("e1", START_X + 10.0, START_Y, 1.0));
		server.tick();
		assert_eq!(last_ids(&recorder), vec!["e0", "e1"]);
		server.tick();
		assert_eq!(count(&recorder), 1);
		server.store_bot(position("e1", START_X + 11.0, START_Y, 2.0));
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert_eq!(last_ids(&recorder), vec!["e1"]);
	}

	// Un bot che non manda niente di nuovo non viene rimandato; un messaggio nuovo sì, anche
	// con le stesse coordinate (il bot è fermo ma ha mandato di nuovo la sua posizione).
	#[test]
	fn with_to_send_only_new_messages_are_sent() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		for _ in 0..10 {
			server.tick();
		}
		assert_eq!(count(&recorder), 1);
		server.store_bot(position("e0", START_X, START_Y, 2.0));
		server.tick();
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert_eq!(recorder.0.borrow()[1].1, vec![r#"["e0",400,250,2]"#.to_string()]);
	}

	// Un client che si collega dopo riceve subito l'ultima posizione di un bot che non manda
	// niente di nuovo, anche se è già stata mandata a un altro client.
	#[test]
	fn with_to_send_a_new_client_gets_a_still_bot() {
		let first = Recorder::default();
		let late = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, first.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.connect(1, late.clone());
		server.tick();
		assert_eq!(count(&first), 1);
		assert_eq!(count(&late), 1);
		assert_eq!(last_ids(&late), vec!["e0"]);
	}

	// Se il client si allontana e poi torna, riceve di nuovo l'ultima posizione del bot.
	#[test]
	fn with_to_send_a_bot_that_comes_back_in_range_is_sent_again() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.move_client(&0, position("client-0", 900.0, 900.0, 2.0));
		server.tick();
		assert_eq!(count(&recorder), 1);
		server.move_client(&0, position("client-0", START_X, START_Y, 3.0));
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert_eq!(last_ids(&recorder), vec!["e0"]);
	}

	#[test]
	fn with_to_send_two_clients_near_the_same_bot_both_receive_it() {
		let first = Recorder::default();
		let second = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, first.clone());
		server.connect(1, second.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		assert_eq!(last_ids(&first), vec!["e0"]);
		assert_eq!(last_ids(&second), vec!["e0"]);
	}

	// Anche le posizioni degli altri client seguono to_send.
	#[test]
	fn with_to_send_client_positions_are_sent_once() {
		let first = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, first.clone());
		server.connect(1, Recorder::default());
		server.move_client(&1, position("client-1", START_X + 5.0, START_Y, 1.0));
		server.tick();
		assert_eq!(last_ids(&first), vec!["client-1"]);
		server.tick();
		assert_eq!(count(&first), 1);
	}

	// La voce di rimozione ha il solo id e la lettura delle posizioni la salta.
	#[test]
	fn a_removal_entry_holds_only_the_id() {
		assert_eq!(removal_entry("e3"), r#"["e3"]"#);
		assert_eq!(removal_entry("client-\"x\""), r#"["client-\"x\""]"#);
		assert!(positions(format!("[{}]", removal_entry("e3")).as_bytes()).is_empty());
	}

	// Un bot che esce dal gioco viene tolto una volta sola a chi lo ha ricevuto e poi non viene
	// più mandato.
	#[test]
	fn a_bot_that_leaves_is_removed_for_who_received_it() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.store_bot(position("e1", START_X + 10.0, START_Y, 1.0));
		server.tick();
		server.remove_bot(0);
		server.tick();
		server.tick();
		assert_eq!(removals(&recorder), vec!["e0"]);
		assert_eq!(recorder.1.borrow()[0].0, 1);
		assert!(recorder.0.borrow().iter().skip(1).all(|(_, entries)| !ids(entries).contains(&"e0".to_string())));
	}

	// Il caso del fantasma: il client riceve il bot, il bot esce dal suo raggio e poi dal gioco.
	// Il client conserva ancora la sua ultima posizione, per cui la rimozione gli va mandata
	// lo stesso, e quando il client torna in quel punto il bot non viene più mandato.
	#[test]
	fn a_bot_out_of_range_is_still_removed() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.move_client(&0, position("client-0", 900.0, 900.0, 2.0));
		server.tick();
		server.remove_bot(0);
		server.tick();
		server.move_client(&0, position("client-0", START_X, START_Y, 3.0));
		server.tick();
		assert_eq!(removals(&recorder), vec!["e0"]);
		assert_eq!(count(&recorder), 1);
	}

	// Chi non ha mai ricevuto il bot non riceve la sua rimozione.
	#[test]
	fn a_bot_never_received_is_not_removed() {
		let near = Recorder::default();
		let far = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, near.clone());
		server.connect(1, far.clone());
		server.move_client(&1, position("client-1", 900.0, 900.0, 1.0));
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.remove_bot(0);
		server.remove_bot(7);
		server.tick();
		assert_eq!(removals(&near), vec!["e0"]);
		assert!(removals(&far).is_empty());
	}

	// Un bot tolto che torna nel gioco con una posizione più recente viene mandato di nuovo;
	// un datagramma in ritardo con una posizione più vecchia non lo riporta in vita.
	#[test]
	fn a_removed_bot_that_comes_back_is_sent_again() {
		let recorder = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 5.0));
		server.tick();
		server.remove_bot(0);
		server.store_bot(position("e0", START_X, START_Y, 4.0));
		server.tick();
		assert_eq!(count(&recorder), 1);
		server.store_bot(position("e0", START_X, START_Y, 6.0));
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert_eq!(last_ids(&recorder), vec!["e0"]);
		server.remove_bot(0);
		server.tick();
		assert_eq!(removals(&recorder), vec!["e0", "e0"]);
	}

	// Un client che si scollega viene tolto, con il suo id, agli altri client che lo avevano
	// ricevuto, anche se nel frattempo si sono allontanati.
	#[test]
	fn a_disconnected_client_is_removed_for_the_others() {
		let first = Recorder::default();
		let second = Recorder::default();
		let far = Recorder::default();
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		server.connect(0, first.clone());
		server.connect(1, second.clone());
		server.connect(2, far.clone());
		server.move_client(&1, position("client-1", START_X + 5.0, START_Y, 1.0));
		server.move_client(&2, position("client-2", 900.0, 900.0, 1.0));
		server.tick();
		assert_eq!(last_ids(&first), vec!["client-1"]);
		server.move_client(&0, position("client-0", 100.0, 900.0, 2.0));
		server.tick();
		server.disconnect(&1);
		server.tick();
		assert_eq!(removals(&first), vec!["client-1"]);
		assert!(removals(&far).is_empty());
		assert!(removals(&second).is_empty());
	}

	// 600 bot e tre client in orbita: con to_send ogni client deve ricevere a ogni tick
	// esattamente i bot nel suo raggio da cui è arrivato un messaggio dopo l'ultimo invio a quel
	// client, e niente quando non ce ne sono. Il risultato atteso si calcola qui, senza
	// AoiServer. Un bot su cinque è fermo ma continua a mandare messaggi (vanno mandati), e ogni
	// bot salta qualche invio (in quei tick va saltato).
	#[test]
	fn to_send_matches_a_brute_force_reference() {
		let mut rng = Lcg(3);
		let mut server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
		let recorders: Vec<Recorder> = (0..3).map(|_| Recorder::default()).collect();
		for (key, recorder) in recorders.iter().enumerate() {
			server.connect(key as u64, recorder.clone());
		}
		let n = 600;
		let mut bots: Vec<(f64, f64)> = (0..n).map(|_| (rng.next() * 1000.0, rng.next() * 1000.0)).collect();
		// Ultima posizione salvata di ogni bot (x, y, t) e, per ogni client, l'istante dell'ultima
		// posizione ricevuta di ogni bot nel raggio.
		let mut stored: Vec<Option<(f64, f64, f64)>> = vec![None; n];
		let mut known: Vec<HashMap<usize, f64>> = vec![HashMap::new(); 3];
		let (mut received, mut skipped) = (0, 0);
		for step in 0..400 {
			for (i, (x, y)) in bots.iter_mut().enumerate() {
				if i % 5 != 0 {
					*x = (*x + (rng.next() - 0.5) * 80.0).clamp(0.0, 999.9);
					*y = (*y + (rng.next() - 0.5) * 80.0).clamp(0.0, 999.9);
				}
				if rng.next() < 0.7 {
					// Le coordinate attese sono quelle lette dal messaggio, come le legge il server.
					let bot = position(&format!("e{i}"), *x, *y, 1762460000000.0 + step as f64);
					stored[i] = Some((bot.x, bot.y, bot.t));
					server.store_bot(bot);
				}
			}
			let mut viewers = Vec::new();
			for key in 0..3u64 {
				let angle = step as f64 / 50.0 + key as f64 * 2.0;
				let viewer =
					position(&format!("client-{key}"), 500.0 + 300.0 * angle.cos(), 500.0 + 300.0 * angle.sin(), 1.0);
				viewers.push((viewer.x, viewer.y));
				server.move_client(&key, viewer);
			}
			server.tick();
			for (c, (recorder, &(vx, vy))) in recorders.iter().zip(&viewers).enumerate() {
				let mut visible = HashMap::new();
				let mut expected = Vec::new();
				for (i, at) in stored.iter().enumerate() {
					let Some((x, y, t)) = *at else { continue };
					if (x - vx).hypot(y - vy) > VIEW_RADIUS {
						continue;
					}
					visible.insert(i, t);
					if known[c].get(&i) == Some(&t) {
						skipped += 1;
					} else {
						expected.push(format!("e{i}"));
						received += 1;
					}
				}
				known[c] = visible;
				// I tre client sono sempre lontani tra loro più del raggio: nello snapshot ci sono solo bot.
				// Lo snapshot di questo tick, se è partito.
				let mut got =
					recorder.0.borrow().iter().find(|(tick, _)| *tick == step).map(|(_, e)| ids(e)).unwrap_or_default();
				got.sort();
				expected.sort();
				assert_eq!(got, expected, "tick {step}, client {c}");
			}
		}
		assert!(received > 10_000);
		assert!(skipped > received / 10);
	}

	// -----------------------------------------------------------------------------------------
	// Variante griglia
	// -----------------------------------------------------------------------------------------

	fn grid_server() -> AoiServer<u64, Recorder> {
		AoiServer::new(Variant::Grid)
	}

	fn sorted(mut ids: Vec<String>) -> Vec<String> {
		ids.sort();
		ids
	}

	// Il cerchio di raggio 140 tocca da 7 a 9 celle esagonali, in media circa 8,6, ovunque sia
	// il client.
	#[test]
	fn grid_looks_at_7_to_9_cells() {
		let mut rng = Lcg(5);
		let mut total = 0;
		for _ in 0..2000 {
			let client = Client {
				x: rng.next() * 1000.0,
				y: rng.next() * 1000.0,
				t: 0.0,
				radius: VIEW_RADIUS,
				id: None,
				entry: None,
				received: 0.0,
			};
			let cells = nearby_cells(&client).len();
			assert!((7..=9).contains(&cells));
			total += cells;
		}
		let mean = total as f64 / 2000.0;
		assert!((8.4..8.8).contains(&mean), "media {mean}");
	}

	// Client in (500, 500): e1, e2, e3 ed e4 sono tutti a 200 pixel, ma si mandano solo e1 ed e2,
	// che stanno in celle toccate dal cerchio; e5 è a 145 pixel, fuori dal raggio ma in una cella
	// toccata. Conta la cella, non la distanza.
	#[test]
	fn grid_sends_the_touched_cells_without_distance() {
		let recorder = Recorder::default();
		let mut server = grid_server();
		server.connect(0, recorder.clone());
		server.move_client(&0, position("client-0", 500.0, 500.0, 1.0));
		for (id, x, y) in [
			("e0", 500.0, 500.0),
			("e1", 500.0, 700.0),
			("e2", 300.0, 500.0),
			("e3", 500.0, 300.0),
			("e4", 700.0, 500.0),
			("e5", 645.0, 500.0),
		] {
			server.store_bot(position(id, x, y, 1.0));
		}
		server.tick();
		assert_eq!(sorted(last_ids(&recorder)), vec!["e0", "e1", "e2", "e5"]);
	}

	// to_send separato per ogni client: ognuno riceve la posizione una volta, anche chi si
	// collega dopo, e di nuovo quando arriva un messaggio nuovo.
	#[test]
	fn grid_with_to_send_each_client_gets_a_position_once() {
		let first = Recorder::default();
		let late = Recorder::default();
		let mut server = grid_server();
		server.connect(0, first.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.connect(1, late.clone());
		server.tick();
		server.tick();
		assert_eq!((count(&first), count(&late)), (1, 1));
		server.store_bot(position("e0", START_X, START_Y, 2.0));
		server.tick();
		assert_eq!((count(&first), count(&late)), (2, 2));
		assert_eq!(last_ids(&late), vec!["e0"]);
	}

	// Un bot che cambia cella passa da una cella all'altra della tabella. Fuori dalle celle
	// vicine non si manda e non si toglie; quando torna vicino si manda di nuovo.
	#[test]
	fn grid_a_bot_that_changes_cell_moves_in_the_table() {
		let recorder = Recorder::default();
		let mut server = grid_server();
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.store_bot(position("e0", 900.0, 900.0, 2.0));
		let grid = server.grid.as_ref().unwrap();
		assert_eq!(grid.bot_cells[&0], (7, 3));
		assert!(!grid.cells.contains_key(&cell_of(START_X, START_Y)));
		server.tick();
		assert_eq!(count(&recorder), 1);
		server.store_bot(position("e0", START_X + 5.0, START_Y, 3.0));
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert!(removals(&recorder).is_empty());
	}

	// Il client si allontana e torna: riceve di nuovo l'ultima posizione di un bot fermo,
	// perché fuori dalle celle vicine era stato dimenticato.
	#[test]
	fn grid_a_still_bot_is_sent_again_when_the_client_comes_back() {
		let recorder = Recorder::default();
		let mut server = grid_server();
		server.connect(0, recorder.clone());
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.move_client(&0, position("client-0", 900.0, 900.0, 2.0));
		server.tick();
		server.move_client(&0, position("client-0", START_X, START_Y, 3.0));
		server.tick();
		assert_eq!(count(&recorder), 2);
		assert_eq!(last_ids(&recorder), vec!["e0"]);
	}

	// Gli altri client si scelgono con le celle, senza distanza: client-1 e client-2 sono
	// entrambi a 200 pixel, ma solo client-1 sta in una cella toccata dal cerchio.
	#[test]
	fn grid_other_clients_are_chosen_by_cell() {
		let first = Recorder::default();
		let mut server = grid_server();
		server.connect(0, first.clone());
		server.connect(1, Recorder::default());
		server.connect(2, Recorder::default());
		server.move_client(&0, position("client-0", 500.0, 500.0, 1.0));
		server.move_client(&1, position("client-1", 500.0, 700.0, 1.0));
		server.move_client(&2, position("client-2", 700.0, 500.0, 1.0));
		server.tick();
		assert_eq!(last_ids(&first), vec!["client-1"]);
		server.tick();
		assert_eq!(count(&first), 1);
	}

	// Un bot che esce dal gioco si toglie dalla sua cella e chi lo aveva ricevuto riceve la
	// rimozione, anche se nel frattempo si è allontanato; lo stesso per un client scollegato.
	#[test]
	fn grid_bots_and_clients_that_leave_are_removed() {
		let first = Recorder::default();
		let second = Recorder::default();
		let mut server = grid_server();
		server.connect(0, first.clone());
		server.connect(1, second.clone());
		server.move_client(&1, position("client-1", START_X + 5.0, START_Y, 1.0));
		server.store_bot(position("e0", START_X, START_Y, 1.0));
		server.tick();
		server.move_client(&0, position("client-0", 900.0, 900.0, 2.0));
		server.tick();
		server.remove_bot(0);
		server.disconnect(&1);
		server.tick();
		assert!(server.grid.as_ref().unwrap().bot_cells.is_empty());
		assert_eq!(sorted(removals(&first)), vec!["client-1", "e0"]);
		server.move_client(&0, position("client-0", START_X, START_Y, 3.0));
		server.tick();
		assert_eq!(count(&first), 1);
	}

	// Con dati casuali la griglia manda esattamente i bot delle celle toccate dal cerchio,
	// calcolati qui senza AoiServer, e tra questi ci sono sempre tutti quelli entro il raggio.
	#[test]
	fn grid_matches_the_cells_and_never_loses_a_bot_in_radius() {
		let mut rng = Lcg(11);
		let mut outside_radius = 0;
		for _ in 0..300 {
			let grid = Recorder::default();
			let radius = Recorder::default();
			let mut grid_server = grid_server();
			let mut radius_server: AoiServer<u64, Recorder> = AoiServer::new(Variant::ToSend);
			grid_server.connect(0, grid.clone());
			radius_server.connect(0, radius.clone());
			let (vx, vy) = (rng.next() * 1000.0, rng.next() * 1000.0);
			let viewer = position("client-0", vx, vy, 1.0);
			let cells = hex_cells_in_radius(viewer.x, viewer.y, VIEW_RADIUS, CELL_SUB_CELL_SIZE);
			grid_server.move_client(&0, position("client-0", vx, vy, 1.0));
			radius_server.move_client(&0, viewer);
			let mut expected = Vec::new();
			for i in 0..200 {
				let bot = position(&format!("e{i}"), rng.next() * 1000.0, rng.next() * 1000.0, 1.0);
				if cells.contains(&cell_of(bot.x, bot.y)) {
					expected.push(bot.id.clone());
				}
				grid_server.store_bot(position(&bot.id, bot.x, bot.y, 1.0));
				radius_server.store_bot(bot);
			}
			grid_server.tick();
			radius_server.tick();
			let got: Vec<String> = grid.0.borrow().first().map(|(_, e)| ids(e)).unwrap_or_default();
			let in_radius: Vec<String> = radius.0.borrow().first().map(|(_, e)| ids(e)).unwrap_or_default();
			assert_eq!(sorted(got.clone()), sorted(expected));
			assert!(in_radius.iter().all(|id| got.contains(id)));
			outside_radius += got.len() - in_radius.len();
		}
		assert!(outside_radius > 1000);
	}
}

mod tick_log_tests {
	use super::*;

	fn position(id: &str, x: f64, y: f64, t: f64) -> Position {
		positions(format!(r#"[["{id}",{x},{y},{t}]]"#).as_bytes()).remove(0)
	}

	struct Discard;

	impl SnapshotSink for Discard {
		fn send(&mut self, _tick: u64, _entries: &[&str], _removed: &[String]) {}
	}

	// Ogni voce mandata ha una riga con tick, client, istante di invio, id, t e ricezione; un
	// tick senza voci non scrive niente. Gli istanti di ricezione e di invio sono dell'orologio
	// dell'host, per cui la ricezione non viene dopo l'invio.
	#[test]
	fn every_sent_entry_has_a_line() {
		let path = std::env::temp_dir().join(format!("registro_tick_{}.csv", std::process::id()));
		let mut server: AoiServer<u64, Discard> = AoiServer::new(Variant::ToSend);
		server.set_tick_log(TickLog::create(path.to_str().unwrap()).unwrap());
		server.connect(7, Discard);
		server.move_client(&7, position("client-7", 500.0, 500.0, 1.0));
		server.tick();
		server.store_bot(position("e3", 510.0, 500.0, 1762460000123.4));
		server.store_bot(position("e4", 900.0, 900.0, 1762460000124.5));
		server.tick();
		server.tick();
		let text = std::fs::read_to_string(&path).unwrap();
		let _ = std::fs::remove_file(&path);
		let lines: Vec<&str> = text.lines().collect();
		assert_eq!(lines[0], "tick,client,invio_ms,id,t_ms,ricezione_ms");
		assert_eq!(lines.len(), 2);
		let fields: Vec<&str> = lines[1].split(',').collect();
		assert_eq!((fields[0], fields[1], fields[3], fields[4]), ("1", "7", "e3", "1762460000123.4"));
		let (sent, received): (f64, f64) = (fields[2].parse().unwrap(), fields[5].parse().unwrap());
		assert!(received > 0.0 && received <= sent);
	}
}
