//! Logica comune ai modelli A e B, senza codice di rete.
//!
//! Il server WebSocket (A) e il modulo AoI dentro il relay (B) usano entrambi `AoiServer` e
//! cambiano solo nel trasporto: ognuno implementa `SnapshotSink`, che spedisce lo snapshot di
//! un client. A ogni tick (50 ms) ogni client riceve uno snapshot con i bot e gli altri client
//! vicini; se non c'è niente da mandare, lo snapshot non parte.
//!
//! Chi è vicino dipende dalla variante, scelta all'avvio con `VARIANTE`:
//! - `to_send`: i bot e i client entro il raggio, controllando la distanza di ognuno;
//! - `griglia`: i bot e i client delle celle esagonali toccate dal cerchio del client, senza
//!   calcolare la distanza di ognuno. Le celle sono gli esagoni del modello C (centri a 140
//!   pixel) e il server tiene una tabella dalla cella ai bot che ci stanno, aggiornata quando
//!   arriva la posizione di un bot.
//!
//! In entrambe lo snapshot contiene solo le posizioni arrivate dopo l'ultimo invio a quel
//! client (to_send). Un bot che non ha mandato niente di nuovo non viene rimandato a chi ha già
//! la sua ultima posizione; un client appena collegato, o un bot che torna vicino, riceve subito
//! l'ultima posizione nota. Conta l'arrivo di un messaggio nuovo, non le coordinate: un
//! messaggio nuovo con le stesse coordinate si manda.
//!
//! Ogni posizione è un array JSON `[id, x, y, t]`, dove `t` è l'istante di invio in millisecondi.
//!
//! Come in un gioco reale, un bot o un client che esce dal gioco viene tolto: in A quando si
//! chiude la sua connessione, in B quando finisce la sua traccia. Al tick successivo il server
//! manda a ogni client che ne ha ricevuto almeno una posizione la voce di rimozione `[id]`, con
//! il solo identificativo, e il client lo cancella dalla mappa. Il server ricorda per ogni client
//! le entità che gli ha mandato, anche quelle che non sono più vicine, perché il client conserva
//! l'ultima posizione di tutte. Nelle prove nessuna entità esce durante la misura, per cui le
//! voci di rimozione non cambiano il traffico misurato.
//!
//! Con la variabile `REGISTRO_TICK` il server scrive in quel file una riga per ogni voce
//! mandata a un client: tick, client, istante di invio dello snapshot, id e istante `t` della
//! posizione e istante in cui il server l'ha ricevuta (vedi `TickLog`). Serve all'analisi per
//! dividere la latenza nel tragitto dal bot al server, nell'attesa del tick e nel tragitto dal
//! server al client.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Display;
use std::fs::File;
use std::hash::Hash;
use std::io::{BufWriter, Write};

use serde_json::Value;

use crate::spatial::{hex_cells_in_radius, hex_coordinates};
use crate::{CELL_SUB_CELL_SIZE, VIEW_RADIUS, wall_now};

// ---------------------------------------------------------------------------------------------
// Varianti
// ---------------------------------------------------------------------------------------------

/// Come il server sceglie i vicini di un client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Variant {
	/// Bot e client entro il raggio, con il calcolo della distanza.
	ToSend,
	/// Bot e client delle celle esagonali toccate dal raggio, senza calcolo della distanza.
	Grid,
}

impl Variant {
	/// Variante indicata in `VARIANTE`; senza la variabile, to_send.
	pub fn from_env() -> Result<Self, String> {
		Self::parse(&std::env::var("VARIANTE").unwrap_or_default())
	}

	/// Variante dal suo nome (to_send o griglia); il nome vuoto vale to_send.
	pub fn parse(name: &str) -> Result<Self, String> {
		match name {
			"" | "to_send" => Ok(Self::ToSend),
			"griglia" => Ok(Self::Grid),
			other => Err(format!("VARIANTE={other} non valida per A e B: usa to_send o griglia")),
		}
	}

	/// Nome usato in VARIANTE, in banco.sh e nei nomi dei CSV.
	pub fn name(self) -> &'static str {
		match self {
			Self::ToSend => "to_send",
			Self::Grid => "griglia",
		}
	}

	/// Descrizione dell'invio, stampata dai server all'avvio.
	pub fn description(self) -> &'static str {
		match self {
			Self::ToSend => "solo le posizioni nuove (to_send) entro il raggio, con rimozione delle entità uscite",
			Self::Grid => {
				"solo le posizioni nuove (to_send) delle celle esagonali toccate dal raggio, senza distanza, con rimozione delle entità uscite"
			}
		}
	}
}

// ---------------------------------------------------------------------------------------------
// Messaggi di posizione
// ---------------------------------------------------------------------------------------------

/// Una posizione letta da un messaggio di un bot o di un client.
pub struct Position {
	/// `e<numero>` per i bot, un nome qualsiasi per i client.
	pub id: String,
	pub x: f64,
	pub y: f64,
	/// Istante di invio in millisecondi.
	pub t: f64,
	/// La voce JSON `[id, x, y, t]` già pronta da mettere negli snapshot.
	pub entry: String,
	/// Istante in millisecondi in cui il server ha letto il messaggio, con l'orologio dell'host.
	pub received: f64,
}

// Un numero della voce due volte: come f64 per i calcoli e come testo per riscriverlo nella
// voce senza perdere cifre.
fn number(value: &Value) -> Option<(f64, String)> {
	let n = value.as_number()?;
	Some((n.as_f64()?, n.to_string()))
}

/// Le posizioni di un messaggio, che è un array di voci `[id, x, y, t]`. Un messaggio che non è
/// un array dà una lista vuota; una voce che non è `[testo, numero, numero, numero]` si salta.
/// Tutte le posizioni del messaggio hanno come istante di ricezione quello della lettura.
pub fn positions(payload: &[u8]) -> Vec<Position> {
	let received = wall_now();
	let Ok(Value::Array(items)) = serde_json::from_slice::<Value>(payload) else { return Vec::new() };
	items
		.iter()
		.filter_map(|item| {
			let [id, x, y, t] = item.as_array()?.as_slice() else { return None };
			let id = id.as_str()?.to_owned();
			let ((x, rx), (y, ry), (t, rt)) = (number(x)?, number(y)?, number(t)?);
			let entry = format!("[{},{rx},{ry},{rt}]", serde_json::to_string(&id).ok()?);
			Some(Position { id, x, y, t, entry, received })
		})
		.collect()
}

/// Indice di un bot nella tabella: `e12` diventa 12. None per gli id dei client.
pub fn bot_index(id: &str) -> Option<usize> {
	id.strip_prefix('e')?.parse().ok()
}

/// Voce di rimozione `[id]`: l'entità è uscita dal gioco e il client la deve togliere. Ha un
/// solo elemento, per cui `positions` la salta.
pub fn removal_entry(id: &str) -> String {
	format!("[{}]", Value::from(id))
}

// ---------------------------------------------------------------------------------------------
// Tabella dei bot
// ---------------------------------------------------------------------------------------------

/// Ultima posizione di ogni bot. Il numero dell'id è direttamente l'indice nei vettori, così
/// salvare una posizione costa O(1).
#[derive(Default)]
pub struct BotTable {
	xs: Vec<f64>,
	ys: Vec<f64>,
	ts: Vec<f64>,
	entries: Vec<Option<String>>,
	received: Vec<f64>,
}

impl BotTable {
	pub fn len(&self) -> usize {
		self.entries.len()
	}

	pub fn is_empty(&self) -> bool {
		self.entries.iter().all(Option::is_none)
	}

	pub fn x(&self, index: usize) -> f64 {
		self.xs[index]
	}

	pub fn y(&self, index: usize) -> f64 {
		self.ys[index]
	}

	/// Istante di invio dell'ultima posizione salvata: identifica il messaggio da cui viene.
	pub fn t(&self, index: usize) -> f64 {
		self.ts[index]
	}

	/// Voce JSON dell'ultima posizione, None se il bot non ne ha ancora mandata una.
	pub fn entry(&self, index: usize) -> Option<&str> {
		self.entries[index].as_deref()
	}

	/// Istante in cui il server ha ricevuto l'ultima posizione salvata.
	pub fn received(&self, index: usize) -> f64 {
		self.received[index]
	}

	/// Toglie il bot dalla tabella, che non lo manda più a nessuno. L'istante dell'ultima
	/// posizione resta, così un datagramma in ritardo dello stesso bot viene scartato; una
	/// posizione più recente lo rimette nella tabella.
	pub fn remove(&mut self, index: usize) -> bool {
		self.entries.get_mut(index).and_then(Option::take).is_some()
	}

	/// Salva la posizione di un bot al posto della precedente e restituisce l'indice del bot.
	/// Una posizione più vecchia di quella salvata (un datagramma arrivato in ritardo) si scarta,
	/// così un bot non torna indietro. Le posizioni dei client vengono ignorate.
	pub fn store(&mut self, position: Position) -> Option<usize> {
		let index = bot_index(&position.id)?;
		if self.entries.len() <= index {
			self.xs.resize(index + 1, 0.0);
			self.ys.resize(index + 1, 0.0);
			self.ts.resize(index + 1, f64::NEG_INFINITY);
			self.entries.resize(index + 1, None);
			self.received.resize(index + 1, f64::NEG_INFINITY);
		}
		if position.t < self.ts[index] {
			return None;
		}
		self.xs[index] = position.x;
		self.ys[index] = position.y;
		self.ts[index] = position.t;
		self.entries[index] = Some(position.entry);
		self.received[index] = position.received;
		Some(index)
	}
}

// ---------------------------------------------------------------------------------------------
// Tabella delle celle (variante griglia)
// ---------------------------------------------------------------------------------------------

/// Cella esagonale che contiene (x, y), come nel modello C.
fn cell_of(x: f64, y: f64) -> (i64, i64) {
	hex_coordinates(x, y, CELL_SUB_CELL_SIZE)
}

/// Celle esagonali che il cerchio del client tocca, come quelle a cui si iscrive il client di C
/// esagoni: da 7 a 9, così nessun bot entro il raggio resta fuori. Ai bordi della mappa alcune
/// celle sono vuote.
fn nearby_cells(client: &Client) -> Vec<(i64, i64)> {
	hex_cells_in_radius(client.x, client.y, client.radius, CELL_SUB_CELL_SIZE)
}

/// Tabella dalla cella agli indici dei bot che ci stanno.
#[derive(Default)]
struct Grid {
	cells: HashMap<(i64, i64), BTreeSet<usize>>,
	/// Cella attuale di ogni bot, per toglierlo da lì quando cambia cella o esce dal gioco.
	bot_cells: HashMap<usize, (i64, i64)>,
}

impl Grid {
	/// Mette il bot nella cella che contiene (x, y); se era in un'altra cella, lo toglie da lì.
	fn place(&mut self, index: usize, x: f64, y: f64) {
		let cell = cell_of(x, y);
		match self.bot_cells.insert(index, cell) {
			Some(old) if old == cell => return,
			Some(old) => self.take_from(old, index),
			None => {}
		}
		self.cells.entry(cell).or_default().insert(index);
	}

	/// Toglie il bot dalla sua cella.
	fn remove(&mut self, index: usize) {
		if let Some(cell) = self.bot_cells.remove(&index) {
			self.take_from(cell, index);
		}
	}

	fn take_from(&mut self, cell: (i64, i64), index: usize) {
		if let Some(bots) = self.cells.get_mut(&cell) {
			bots.remove(&index);
			if bots.is_empty() {
				self.cells.remove(&cell);
			}
		}
	}

	/// Indici dei bot che stanno nelle celle indicate.
	fn bots_in<'a>(&'a self, cells: &'a [(i64, i64)]) -> impl Iterator<Item = usize> + 'a {
		cells.iter().filter_map(|cell| self.cells.get(cell)).flat_map(|bots| bots.iter().copied())
	}
}

// ---------------------------------------------------------------------------------------------
// Server: client collegati e snapshot a ogni tick
// ---------------------------------------------------------------------------------------------

// Posizione di un client appena collegato, finché non manda la sua.
const START_X: f64 = 400.0;
const START_Y: f64 = 250.0;

/// Parte di trasporto di un client: A manda lo snapshot in un messaggio WebSocket, B lo divide
/// in datagrammi sulla traccia del client. `removed` contiene gli id delle entità uscite dal
/// gioco dopo il tick precedente; di solito è vuoto.
pub trait SnapshotSink {
	fn send(&mut self, tick: u64, entries: &[&str], removed: &[String]);
}

struct Client {
	x: f64,
	y: f64,
	t: f64,
	radius: f64,
	/// Id con cui gli altri client conoscono questo client, preso dalla sua posizione.
	id: Option<String>,
	/// Voce JSON dell'ultima posizione, None finché il client non ne manda una.
	entry: Option<String>,
	/// Istante in cui il server ha ricevuto l'ultima posizione.
	received: f64,
}

/// Quello che un client ha già ricevuto.
///
/// `bots` e `clients` servono a mandare solo le posizioni nuove: per ogni bot e per ogni altro
/// client vicino, l'istante di invio dell'ultima posizione mandata. Ogni messaggio ha un istante
/// diverso, per cui lo stesso istante vuol dire che non è arrivato niente di nuovo. Chi non è
/// più vicino (fuori dal raggio o dalle celle vicine) viene dimenticato, così quando torna
/// vicino il client riceve di nuovo la sua ultima posizione.
///
/// `known_bots` e `known_clients` sono le entità di cui il client ha ricevuto almeno una
/// posizione e che non sono state tolte, anche se ora non sono più vicine. Quando una di queste
/// esce dal gioco, il suo id finisce in `removed` e parte al tick successivo.
struct Delivered<K> {
	bots: HashMap<usize, f64>,
	clients: HashMap<K, f64>,
	/// Serve a riconciliare l'AoI se si muove l'osservatore, anche senza nuovi dati dei bot.
	view: Option<(f64, f64)>,
	known_bots: HashSet<usize>,
	known_clients: HashSet<K>,
	removed: Vec<String>,
}

impl<K> Default for Delivered<K> {
	fn default() -> Self {
		Self {
			bots: HashMap::new(),
			clients: HashMap::new(),
			view: None,
			known_bots: HashSet::new(),
			known_clients: HashSet::new(),
			removed: Vec::new(),
		}
	}
}

/// `K` è la chiave di un client (un numero in A, l'id della traccia in B), `S` il suo trasporto.
pub struct AoiServer<K, S> {
	bots: BotTable,
	clients: HashMap<K, Client>,
	// Sink e posizioni già mandate stanno in mappe separate dai client: nel tick si leggono le
	// posizioni di tutti i client mentre si scrive sui dati di uno solo.
	sinks: HashMap<K, S>,
	delivered: HashMap<K, Delivered<K>>,
	/// Tabella delle celle, solo nella variante griglia.
	grid: Option<Grid>,
	tick: u64,
	/// Registro dei tick, solo se richiesto con REGISTRO_TICK.
	log: Option<TickLog>,
}

impl<K: Eq + Hash + Clone + Display, S: SnapshotSink> Default for AoiServer<K, S> {
	fn default() -> Self {
		Self::new(Variant::ToSend)
	}
}

impl<K: Eq + Hash + Clone + Display, S: SnapshotSink> AoiServer<K, S> {
	pub fn new(variant: Variant) -> Self {
		Self {
			bots: BotTable::default(),
			clients: HashMap::new(),
			sinks: HashMap::new(),
			delivered: HashMap::new(),
			grid: (variant == Variant::Grid).then(Grid::default),
			tick: 0,
			log: None,
		}
	}

	/// Da qui in poi ogni voce mandata finisce anche nel registro dei tick.
	pub fn set_tick_log(&mut self, log: TickLog) {
		self.log = Some(log);
	}

	/// Salva la posizione di un bot e restituisce il suo indice (None se è stata scartata).
	/// Nella variante griglia il bot passa anche nella cella della nuova posizione.
	pub fn store_bot(&mut self, position: Position) -> Option<usize> {
		let index = self.bots.store(position)?;
		if let Some(grid) = &mut self.grid {
			grid.place(index, self.bots.x(index), self.bots.y(index));
		}
		Some(index)
	}

	/// Il bot `index` è uscito dal gioco: si toglie dalla tabella e ogni client che ne ha
	/// ricevuto una posizione riceverà al tick successivo la voce di rimozione.
	pub fn remove_bot(&mut self, index: usize) {
		if !self.bots.remove(index) {
			return;
		}
		if let Some(grid) = &mut self.grid {
			grid.remove(index);
		}
		for delivered in self.delivered.values_mut() {
			delivered.bots.remove(&index);
			if delivered.known_bots.remove(&index) {
				delivered.removed.push(format!("e{index}"));
			}
		}
	}

	pub fn connect(&mut self, key: K, sink: S) {
		let client = Client {
			x: START_X,
			y: START_Y,
			t: f64::NEG_INFINITY,
			radius: VIEW_RADIUS,
			id: None,
			entry: None,
			received: f64::NEG_INFINITY,
		};
		self.clients.insert(key.clone(), client);
		self.delivered.insert(key.clone(), Delivered::default());
		self.sinks.insert(key, sink);
	}

	pub fn contains(&self, key: &K) -> bool {
		self.clients.contains_key(key)
	}

	/// Aggiorna la posizione di un client; una posizione più vecchia dell'ultima si scarta.
	pub fn move_client(&mut self, key: &K, position: Position) {
		if let Some(client) = self.clients.get_mut(key)
			&& position.t >= client.t
		{
			client.x = position.x;
			client.y = position.y;
			client.t = position.t;
			client.id = Some(position.id);
			client.entry = Some(position.entry);
			client.received = position.received;
		}
	}

	/// Il client `key` si è scollegato: non riceve più niente e chi lo conosceva riceverà al
	/// tick successivo la voce di rimozione.
	pub fn disconnect(&mut self, key: &K) {
		let id = self.clients.remove(key).and_then(|client| client.id);
		self.sinks.remove(key);
		self.delivered.remove(key);
		for delivered in self.delivered.values_mut() {
			delivered.clients.remove(key);
			if delivered.known_clients.remove(key)
				&& let Some(id) = &id
			{
				delivered.removed.push(id.clone());
			}
		}
	}

	/// Costruisce e manda lo snapshot di ogni client: prima i bot vicini, poi gli altri client
	/// vicini, insieme alle rimozioni in attesa. Uno snapshot vuoto e senza rimozioni non si
	/// manda. Una posizione già mandata a quel client (stesso istante di invio) si salta: dal bot
	/// non è arrivato niente di nuovo e il client tiene quella che ha.
	pub fn tick(&mut self) {
		let tick = self.tick;
		self.tick += 1;
		for (key, client) in &self.clients {
			let Some(sink) = self.sinks.get_mut(key) else { continue };
			let Some(delivered) = self.delivered.get_mut(key) else { continue };
			let selected = match &self.grid {
				None => select_in_radius(&self.bots, &self.clients, key, client, delivered),
				Some(grid) => select_in_cells(&self.bots, grid, &self.clients, key, client, delivered),
			};
			let removed = std::mem::take(&mut delivered.removed);
			if !selected.is_empty() || !removed.is_empty() {
				let entries: Vec<&str> = selected.iter().map(|s| s.entry).collect();
				// L'istante si legge solo se c'è il registro, subito prima di passare lo
				// snapshot al trasporto.
				let sent_at = self.log.as_ref().map(|_| wall_now());
				sink.send(tick, &entries, &removed);
				if let (Some(log), Some(sent_at)) = (&mut self.log, sent_at) {
					log.record(tick, key, sent_at, &selected);
				}
			}
		}
		if let Some(log) = &mut self.log {
			log.flush();
		}
	}
}

/// Variante to_send: bot in ordine di indice e altri client entro il raggio del client.
///
/// Il controllo di to_send è separato per ogni client ed eseguito prima della distanza: una
/// posizione già mandata non entra nel payload e, solo se si è mosso l'osservatore, serve
/// ancora verificare l'uscita dal raggio, per rimandarla a un futuro rientro.
fn select_in_radius<'a, K: Eq + Hash + Clone>(
	bots: &'a BotTable,
	clients: &'a HashMap<K, Client>,
	key: &K,
	client: &Client,
	delivered: &mut Delivered<K>,
) -> Vec<Selected<'a>> {
	let view = (client.x, client.y);
	let observer_moved = delivered.view != Some(view);
	let mut entries = Vec::new();
	for index in 0..bots.len() {
		let Some(entry) = bots.entry(index) else { continue };
		let sent_at = bots.t(index);
		if delivered.bots.get(&index) == Some(&sent_at) {
			if observer_moved && (bots.x(index) - client.x).hypot(bots.y(index) - client.y) > client.radius {
				delivered.bots.remove(&index);
			}
			continue;
		}
		let at = (bots.x(index), bots.y(index));
		if (at.0 - client.x).hypot(at.1 - client.y) > client.radius {
			delivered.bots.remove(&index);
			continue;
		}
		delivered.bots.insert(index, sent_at);
		delivered.known_bots.insert(index);
		entries.push(Selected::bot(bots, index, entry));
	}
	for (other_key, other) in clients {
		let Some(entry) = &other.entry else { continue };
		if other_key == key {
			continue;
		}
		if delivered.clients.get(other_key) == Some(&other.t) {
			if observer_moved && (other.x - client.x).hypot(other.y - client.y) > client.radius {
				delivered.clients.remove(other_key);
			}
			continue;
		}
		let at = (other.x, other.y);
		if (at.0 - client.x).hypot(at.1 - client.y) > client.radius {
			delivered.clients.remove(other_key);
			continue;
		}
		delivered.clients.insert(other_key.clone(), other.t);
		delivered.known_clients.insert(other_key.clone());
		entries.push(Selected::client(other, entry));
	}
	delivered.view = Some(view);
	entries
}

/// Variante griglia: bot e altri client delle celle toccate dal cerchio del client, senza
/// calcolare la distanza di ognuno. I bot si leggono dalla tabella delle celle; per gli altri
/// client basta la cella della loro ultima posizione.
///
/// Le mappe delle posizioni mandate si rifanno con le sole entità vicine, così chi non è più
/// nelle celle vicine viene dimenticato.
fn select_in_cells<'a, K: Eq + Hash + Clone>(
	bots: &'a BotTable,
	grid: &Grid,
	clients: &'a HashMap<K, Client>,
	key: &K,
	client: &Client,
	delivered: &mut Delivered<K>,
) -> Vec<Selected<'a>> {
	let cells = nearby_cells(client);
	let mut entries = Vec::new();
	let mut nearby_bots = HashMap::new();
	for index in grid.bots_in(&cells) {
		let Some(entry) = bots.entry(index) else { continue };
		let sent_at = bots.t(index);
		if delivered.bots.get(&index) != Some(&sent_at) {
			delivered.known_bots.insert(index);
			entries.push(Selected::bot(bots, index, entry));
		}
		nearby_bots.insert(index, sent_at);
	}
	delivered.bots = nearby_bots;
	let mut nearby_clients = HashMap::new();
	for (other_key, other) in clients {
		let Some(entry) = &other.entry else { continue };
		if other_key == key || !cells.contains(&cell_of(other.x, other.y)) {
			continue;
		}
		if delivered.clients.get(other_key) != Some(&other.t) {
			delivered.known_clients.insert(other_key.clone());
			entries.push(Selected::client(other, entry));
		}
		nearby_clients.insert(other_key.clone(), other.t);
	}
	delivered.clients = nearby_clients;
	entries
}

// ---------------------------------------------------------------------------------------------
// Registro dei tick
// ---------------------------------------------------------------------------------------------

/// Una voce scelta per lo snapshot di un client, con i dati che servono al registro dei tick.
struct Selected<'a> {
	entry: &'a str,
	/// Indice del bot, oppure None per un client.
	bot: Option<usize>,
	/// Id del client (vuoto per un bot, che si scrive come `e<indice>`).
	client_id: &'a str,
	t: f64,
	received: f64,
}

impl<'a> Selected<'a> {
	fn bot(bots: &BotTable, index: usize, entry: &'a str) -> Self {
		Self { entry, bot: Some(index), client_id: "", t: bots.t(index), received: bots.received(index) }
	}

	fn client(other: &'a Client, entry: &'a str) -> Self {
		Self { entry, bot: None, client_id: other.id.as_deref().unwrap_or(""), t: other.t, received: other.received }
	}
}

/// Registro dei tick: un file CSV con una riga per ogni voce mandata a un client.
///
/// Colonne: numero del tick, chiave del client, istante in cui lo snapshot passa al trasporto
/// (`invio_ms`), id e istante `t` della posizione (come nella voce) e istante in cui il server
/// l'ha ricevuta (`ricezione_ms`). Gli istanti sono in millisecondi con l'orologio dell'host,
/// lo stesso dei bot, che girano sulla stessa macchina. Le righe di un tick si scrivono sul
/// file alla fine del tick.
pub struct TickLog {
	out: BufWriter<File>,
}

impl TickLog {
	/// Variabile d'ambiente con il percorso del registro.
	pub const VARIABLE: &'static str = "REGISTRO_TICK";

	/// Crea il file e scrive l'intestazione.
	pub fn create(path: &str) -> std::io::Result<Self> {
		let mut out = BufWriter::new(File::create(path)?);
		writeln!(out, "tick,client,invio_ms,id,t_ms,ricezione_ms")?;
		out.flush()?;
		Ok(Self { out })
	}

	/// Il registro indicato in REGISTRO_TICK con il suo percorso, None se la variabile manca.
	pub fn from_env() -> std::io::Result<Option<(Self, String)>> {
		match std::env::var(Self::VARIABLE) {
			Ok(path) if !path.is_empty() => Ok(Some((Self::create(&path)?, path))),
			_ => Ok(None),
		}
	}

	fn record<K: Display>(&mut self, tick: u64, client: &K, sent_at: f64, selected: &[Selected]) {
		for s in selected {
			let written = match s.bot {
				Some(index) => writeln!(self.out, "{tick},{client},{sent_at:.3},e{index},{},{:.3}", s.t, s.received),
				None => writeln!(self.out, "{tick},{client},{sent_at:.3},{},{},{:.3}", s.client_id, s.t, s.received),
			};
			// Un errore di scrittura non deve fermare il server: il registro resta incompleto.
			if written.is_err() {
				return;
			}
		}
	}

	fn flush(&mut self) {
		let _ = self.out.flush();
	}
}

#[cfg(test)]
mod tests;
