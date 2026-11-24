//! Libreria comune a tutti i programmi in `src/bin`.
//!
//! Responsabilità condivise:
//! - in questo file, quello che serve a più programmi: costanti dello scenario, indirizzo
//!   dell'host, ora della macchina, traiettorie dei bot e formato dei messaggi di posizione;
//! - nel modulo `aoi` (file `aoi.rs`), la logica dei modelli A e B, che non dipende dalla rete.
//! - nel modulo `spatial`, l'assegnazione delle celle quadrate ed esagonali di C (gli esagoni
//!   servono anche alla variante griglia di A e B).
//!
//! Le funzioni usate da un solo programma stanno nel file di quel programma.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub mod aoi;
pub mod publication;
pub mod spatial;

// ---------------------------------------------------------------------------------------------
// Costanti dello scenario
// ---------------------------------------------------------------------------------------------

/// Larghezza della mappa delle prove.
pub const WORLD_W: f64 = 1000.0;
/// Altezza della mappa delle prove.
pub const WORLD_H: f64 = 1000.0;
/// Raggio dell'area di interesse di un client.
pub const VIEW_RADIUS: f64 = 140.0;
/// Dimensione delle celle di C (lato del quadrato o distanza fra centri esagonali), usata anche
/// per gli esagoni della variante griglia di A e B.
pub const CELL_SUB_CELL_SIZE: f64 = 140.0;
/// Ogni quanto il server di A e B manda gli snapshot ai client (20 Hz).
pub const SERVER_TICK: Duration = Duration::from_millis(50);
/// Ogni quanto un bot manda la sua posizione (20 Hz).
pub const SEND_PERIOD: Duration = Duration::from_millis(50);
/// Bot per connessione: il generatore apre una connessione ogni 40 bot.
pub const GROUP_SIZE: usize = 40;
/// Stanza del gioco; le prove del modello C usano `{DEFAULT_ROOM_ID}-bench`.
pub const DEFAULT_ROOM_ID: &str = "stanza-test";
/// Durata di un giro completo dello scenario.
pub const SCENARIO_PERIOD_S: f64 = 60.0;

/// Indirizzo dell'host, dalla variabile `MOQ_HOST`.
/// Senza la variabile il programma si ferma: senza indirizzo non c'è niente da fare.
pub fn host() -> String {
	std::env::var("MOQ_HOST").expect("manca MOQ_HOST (indirizzo della macchina dei server)")
}

// ---------------------------------------------------------------------------------------------
// Ora della macchina
// ---------------------------------------------------------------------------------------------

/// Ora attuale in millisecondi con le frazioni (precisione al microsecondo).
/// È l'istante `t` scritto in ogni messaggio di posizione, da cui il client calcola la latenza.
pub fn wall_now() -> f64 {
	SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_micros() as f64 / 1000.0).unwrap_or(0.0)
}

/// Ora attuale in millisecondi interi, usata per calcolare la posizione dei bot.
pub fn now_ms() -> f64 {
	SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as f64).unwrap_or(0.0)
}

/// Secondi passati dall'inizio del giro di 60 s in corso. Tutte le macchine usano l'ora
/// sincronizzata con NTP, per cui bot e client simulato sono sempre allo stesso punto del giro.
pub fn scenario_time(now_ms: f64) -> f64 {
	(now_ms / 1000.0) % SCENARIO_PERIOD_S
}

// ---------------------------------------------------------------------------------------------
// Traiettorie dei bot
// ---------------------------------------------------------------------------------------------
//
// Ogni bot segue un percorso calcolato all'avvio con un generatore pseudocasuale a seme fisso:
// va da un punto casuale della mappa a un altro, a velocità costante. Il percorso dura 30 s;
// nei 30 s successivi il bot lo ripercorre all'indietro, così dopo 60 s torna al punto di
// partenza e lo scenario si ripete identico.

// Il percorso è salvato come una posizione ogni 0,1 s: 300 passi coprono i primi 30 s.
const PATH_STEP_S: f64 = 0.1;
const PATH_STEPS: usize = 300;

/// Lunghezza dell'ipotenusa calcolata come Math.hypot di JavaScript (somma compensata).
/// Le traiettorie sono nate nella versione in TypeScript: con lo stesso algoritmo restano
/// identiche, fino all'ultima cifra, a quelle di tutte le prove fatte finora.
pub fn js_hypot(a: f64, b: f64) -> f64 {
	let a = a.abs();
	let b = b.abs();
	if a.is_infinite() || b.is_infinite() {
		return f64::INFINITY;
	}
	let max = a.max(b);
	if max == 0.0 {
		return 0.0;
	}
	let mut sum = 0.0;
	let mut compensation = 0.0;
	for value in [a, b] {
		let n = value / max;
		let summand = n * n - compensation;
		let preliminary = sum + summand;
		compensation = (preliminary - sum) - summand;
		sum = preliminary;
	}
	sum.sqrt() * max
}

/// Generatore pseudocasuale lineare congruenziale (stessi parametri di Numerical Recipes):
/// con lo stesso seme dà sempre la stessa sequenza di numeri.
pub struct Lcg {
	seed: u64,
}

impl Lcg {
	/// Generatore che parte dal seme indicato.
	pub fn new(seed: u64) -> Self {
		Self { seed }
	}

	/// Prossimo numero della sequenza, scalato nell'intervallo [min, max).
	pub fn rand(&mut self, min: f64, max: f64) -> f64 {
		self.seed = (self.seed * 1664525 + 1013904223) % 4294967296;
		min + (self.seed as f64 / 4294967296.0) * (max - min)
	}
}

/// Il percorso di un bot: le posizioni ogni 0,1 s nei primi 30 s del giro.
pub struct Wanderer {
	xs: Vec<f64>,
	ys: Vec<f64>,
}

impl Wanderer {
	/// Calcola il percorso: punto di partenza, velocità tra 30 e 60 pixel al secondo e una serie
	/// di destinazioni casuali. A ogni passo il bot avanza verso la destinazione; se la raggiunge
	/// prima della fine del passo, usa lo spazio che resta verso la destinazione successiva.
	pub fn new(rng: &mut Lcg) -> Self {
		let mut x = rng.rand(0.0, WORLD_W);
		let mut y = rng.rand(0.0, WORLD_H);
		let speed = rng.rand(30.0, 60.0);
		let mut target_x = rng.rand(0.0, WORLD_W);
		let mut target_y = rng.rand(0.0, WORLD_H);
		let mut xs = vec![0.0; PATH_STEPS + 1];
		let mut ys = vec![0.0; PATH_STEPS + 1];
		xs[0] = x;
		ys[0] = y;
		for k in 1..=PATH_STEPS {
			let mut step = speed * PATH_STEP_S;
			loop {
				let dx = target_x - x;
				let dy = target_y - y;
				let distance = js_hypot(dx, dy);
				if distance > step {
					x += (dx / distance) * step;
					y += (dy / distance) * step;
					break;
				}
				x = target_x;
				y = target_y;
				step -= distance;
				target_x = rng.rand(0.0, WORLD_W);
				target_y = rng.rand(0.0, WORLD_H);
			}
			xs[k] = x;
			ys[k] = y;
		}
		Self { xs, ys }
	}

	/// Posizione all'istante `t_seconds` del giro. Nella prima metà il bot va avanti lungo il
	/// percorso, nella seconda torna indietro. Tra due passi salvati la posizione si interpola
	/// in linea retta.
	pub fn position_at(&self, t_seconds: f64) -> (f64, f64) {
		let phase = ((t_seconds % SCENARIO_PERIOD_S) + SCENARIO_PERIOD_S) % SCENARIO_PERIOD_S;
		let along = if phase <= SCENARIO_PERIOD_S / 2.0 { phase } else { SCENARIO_PERIOD_S - phase } / PATH_STEP_S;
		let i = (along.floor() as usize).min(PATH_STEPS - 1);
		let f = along - i as f64;
		(self.xs[i] + (self.xs[i + 1] - self.xs[i]) * f, self.ys[i] + (self.ys[i + 1] - self.ys[i]) * f)
	}
}

/// I percorsi di `n` bot, con id `e0`, `e1`, ... Il seme è sempre 1, per cui il bot `e12` fa
/// lo stesso percorso in ogni prova e con qualsiasi N.
pub fn wanderers(n: usize) -> Vec<(String, Wanderer)> {
	let mut rng = Lcg::new(1);
	(0..n).map(|i| (format!("e{i}"), Wanderer::new(&mut rng))).collect()
}

// ---------------------------------------------------------------------------------------------
// Formato dei messaggi di posizione
// ---------------------------------------------------------------------------------------------

/// Scrive un numero come in JSON: un valore intero senza la parte decimale (400 e non 400.0),
/// gli altri con tutte le cifre, e null per infinito o NaN.
pub fn json_number(value: f64) -> String {
	if !value.is_finite() {
		return "null".to_string();
	}
	if value.fract() == 0.0 && value.abs() < 1e15 {
		return format!("{}", value as i64);
	}
	format!("{value}")
}

/// Una voce di posizione come array `[id, x, y, t]`: `["e12",431.5,220.25,1762460000123.4]`.
pub fn position_entry(id: &str, x: f64, y: f64, t: f64) -> String {
	format!("[\"{id}\",{},{},{}]", json_number(x), json_number(y), json_number(t))
}

/// Il messaggio che un bot manda: un array con la sua voce, con l'istante di adesso.
pub fn position_message(id: &str, x: f64, y: f64) -> String {
	format!("[{}]", position_entry(id, x, y, wall_now()))
}
