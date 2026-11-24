//! Parte comune ai tre modelli: l'interfaccia `Transport`, l'avvio graduale dei bot, il ciclo
//! di invio di un bot e il conteggio degli invii.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use moq_game::{GROUP_SIZE, Lcg, SEND_PERIOD, Wanderer, now_ms, scenario_time};
use tokio::time::{Instant, MissedTickBehavior};

/// Ritardo massimo del primo invio di un bot. Ogni bot aspetta un tempo casuale tra 0 e 50 ms
/// prima di cominciare, così gli invii dei bot sono sparsi lungo i 50 ms del periodo e non
/// arrivano al server tutti insieme.
const MAX_PHASE_MS: f64 = 50.0;
/// Tempo massimo per aprire una connessione prima di considerarla fallita.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------------------------
// Conteggio degli invii
// ---------------------------------------------------------------------------------------------

/// Conteggio degli aggiornamenti mandati, condiviso da tutti i bot. Ogni 10 s stampa
/// "`label`: X aggiornamenti al secondo": `banco.sh` legge questa riga e la campagna la salva
/// nel registro, per controllare che i bot abbiano mandato davvero 20 posizioni al secondo.
/// `Clone` copia solo il riferimento al contatore.
#[derive(Clone)]
struct RateLogger {
	count: Arc<AtomicU64>,
}

impl RateLogger {
	/// Avvia il task che ogni 10 s stampa il ritmo degli invii e azzera il conteggio.
	fn start(label: &'static str) -> Self {
		let count = Arc::new(AtomicU64::new(0));
		let counter = count.clone();
		tokio::spawn(async move {
			let mut since = std::time::Instant::now();
			let mut interval = tokio::time::interval(Duration::from_secs(10));
			interval.tick().await;
			loop {
				interval.tick().await;
				let now = std::time::Instant::now();
				let n = counter.swap(0, Ordering::Relaxed);
				println!("{label}: {:.1} aggiornamenti al secondo", n as f64 / now.duration_since(since).as_secs_f64());
				since = now;
			}
		});
		Self { count }
	}

	/// Conta `n` aggiornamenti mandati.
	fn add(&self, n: u64) {
		self.count.fetch_add(n, Ordering::Relaxed);
	}
}

// ---------------------------------------------------------------------------------------------
// Avvio graduale dei bot
// ---------------------------------------------------------------------------------------------

/// Quanti bot avviare al secondo, dalla variabile RAMPA_BOT_S (deve essere un numero positivo).
/// Senza la variabile il programma si ferma, perché il valore va scelto per ogni prova.
fn ramp_per_second() -> f64 {
	std::env::var("RAMPA_BOT_S").ok().and_then(|v| v.parse::<f64>().ok()).filter(|v| *v > 0.0).unwrap_or_else(|| {
		eprintln!("RAMPA_BOT_S mancante o non valida: indica quanti bot avviare al secondo.");
		std::process::exit(1);
	})
}

/// Calendario di avvio dei bot: il bot numero `i` parte `i` passi dopo l'inizio, con un passo
/// di 1/RAMPA_BOT_S secondi.
struct Ramp {
	start: Instant,
	step: Duration,
	/// Generatore per i ritardi casuali del primo invio. Il seme viene dall'ora, per cui i
	/// ritardi cambiano da una prova all'altra (le traiettorie invece no).
	rng: Lcg,
}

impl Ramp {
	/// Legge RAMPA_BOT_S, fissa l'istante di inizio e stampa il ritmo di avvio.
	fn new() -> Self {
		let rate = ramp_per_second();
		let seed = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64 % 4294967296).unwrap_or(1);
		println!("Avvio graduale: {rate} bot al secondo, ritardo casuale tra 0 e {MAX_PHASE_MS} ms per ogni bot.");
		Self { start: Instant::now(), step: Duration::from_secs_f64(1.0 / rate), rng: Lcg::new(seed) }
	}

	/// Aspetta il momento in cui deve partire il bot numero `index`.
	async fn wait_turn(&self, index: usize) {
		tokio::time::sleep_until(self.start + self.step.mul_f64(index as f64)).await;
	}

	/// Ritardo casuale del primo invio di un bot, tra 0 e MAX_PHASE_MS.
	fn phase(&mut self) -> Duration {
		Duration::from_secs_f64(self.rng.rand(0.0, MAX_PHASE_MS) / 1000.0)
	}
}

// ---------------------------------------------------------------------------------------------
// Un bot
// ---------------------------------------------------------------------------------------------

/// Avvia un bot in un task a parte. Dopo il ritardo `phase`, ogni 50 ms calcola dove si trova
/// sulla traiettoria in questo istante del giro e chiama `send` con la posizione. Gli invii
/// riusciti vengono contati in `rate`.
///
/// Se un invio arriva in ritardo (la macchina è carica), `Burst` recupera subito quelli persi,
/// così il numero di invii al secondo resta 20 in media.
fn run_bot(
	mover: Wanderer,
	phase: Duration,
	rate: RateLogger,
	mut send: impl FnMut(f64, f64) -> bool + Send + 'static,
) {
	tokio::spawn(async move {
		let mut interval = tokio::time::interval_at(Instant::now() + phase, SEND_PERIOD);
		interval.set_missed_tick_behavior(MissedTickBehavior::Burst);
		loop {
			interval.tick().await;
			let (x, y) = mover.position_at(scenario_time(now_ms()));
			if send(x, y) {
				rate.add(1);
			}
		}
	});
}

// ---------------------------------------------------------------------------------------------
// Interfaccia comune ai tre modelli
// ---------------------------------------------------------------------------------------------

/// Quello che il ciclo di avvio deve sapere di un modello: dove collegarsi, come aprire una
/// connessione e come un bot manda la sua posizione su quella connessione.
pub(crate) trait Transport {
	/// Una connessione condivisa da un gruppo di GROUP_SIZE bot. Deve restare viva finché il
	/// generatore è attivo, altrimenti si chiude e i bot del gruppo smettono di mandare.
	type Connection;

	/// Nome nelle righe del conteggio, per esempio "Generatore A".
	const LABEL: &'static str;
	/// Tipo di connessione, scritto nel messaggio iniziale ("WebSocket" o "QUIC").
	const KIND: &'static str;
	/// Programma da controllare se nessuna connessione riesce ("il server WebSocket" o "il relay").
	const SERVER: &'static str;

	/// Indirizzo a cui si collegano i bot.
	fn url() -> String;

	/// Prepara quello che serve per collegarsi all'indirizzo `url` (certificati o client MoQ).
	fn new(url: &str) -> Self;

	/// Apre una nuova connessione verso il server.
	async fn connect(&self) -> anyhow::Result<Self::Connection>;

	/// Prepara il bot `id` sulla connessione `connection` e restituisce la funzione che a ogni
	/// invio manda la posizione (x, y). La funzione restituisce true se l'invio è riuscito.
	fn bot(
		&self,
		connection: &Self::Connection,
		id: String,
	) -> anyhow::Result<impl FnMut(f64, f64) -> bool + Send + 'static>;
}

/// Avvia tutti i bot di `elems` con il modello `T` e poi resta attivo finché non viene fermato.
///
/// Ogni GROUP_SIZE bot apre una connessione nuova. Se la connessione non riesce, i bot di quel
/// gruppo non partono e il messaggio finale dice quanti ne mancano; se non riesce nessuna
/// connessione il programma si ferma con un errore.
pub(crate) async fn run<T: Transport>(elems: Vec<(String, Wanderer)>) -> anyhow::Result<()> {
	let url = T::url();
	let n = elems.len();
	println!(
		"N fisso per questa esecuzione: {n}. Connessione a {url}, una connessione {} ogni {GROUP_SIZE} bot.",
		T::KIND
	);
	let transport = T::new(&url);
	let rate = RateLogger::start(T::LABEL);
	let mut ramp = Ramp::new();
	// Connessione del gruppo in corso (None se non è riuscita) e connessioni dei gruppi già
	// avviati, tenute qui perché i loro bot continuano a usarle.
	let mut current: Option<T::Connection> = None;
	let mut previous: Vec<T::Connection> = Vec::new();
	let (mut published, mut failed) = (0, 0);
	for (i, (id, mover)) in elems.into_iter().enumerate() {
		ramp.wait_turn(i).await;
		if i % GROUP_SIZE == 0 {
			previous.extend(current.take());
			current = match transport.connect().await {
				Ok(connection) => Some(connection),
				Err(err) => {
					eprintln!("Connessione fallita, {GROUP_SIZE} bot non avviati: {err:#}");
					failed += 1;
					None
				}
			};
		}
		let Some(connection) = &current else { continue };
		run_bot(mover, ramp.phase(), rate.clone(), transport.bot(connection, id)?);
		published += 1;
	}
	if published == 0 {
		eprintln!("Nessuna connessione e' riuscita. Verifica che {} sia attivo sulla VM.", T::SERVER);
		std::process::exit(1);
	}
	if failed > 0 {
		println!("Attenzione: {failed} connessioni non sono riuscite, {} bot non avviati.", n - published);
	}
	// banco.sh aspetta questa riga per sapere che tutti i bot sono partiti.
	println!("Pubblicazione avviata: {published} bot, ognuno a 20 Hz. Ctrl+C per fermare.\n");
	// I bot girano nei loro task: qui si aspetta per sempre, tenendo aperte le connessioni.
	std::future::pending::<()>().await;
	Ok(())
}
