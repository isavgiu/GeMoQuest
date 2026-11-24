//! Generatore dei bot: `RAMPA_BOT_S=<bot al secondo> gen <a|b|c> N`.
//!
//! Avvia N bot che si muovono sulla mappa seguendo le traiettorie dello scenario e mandano la
//! loro posizione 20 volte al secondo al server del modello scelto:
//! - A: al server WebSocket, sulla porta 80 (`model_a.rs`);
//! - B: al relay con il modulo AoI, una traccia `aoi/entity/{id}` per bot (`model_b.rs`);
//! - C: al relay senza modifiche, una traccia per bot nella cella in cui si trova (`model_c.rs`).
//!
//! I bot sono divisi in gruppi di GROUP_SIZE e ogni gruppo condivide una connessione, così con
//! 1000 bot si aprono 25 connessioni e non 1000. I bot partono un po' alla volta (RAMPA_BOT_S
//! al secondo) per non aprire tutte le connessioni nello stesso istante.
//!
//! Il ciclo che avvia i bot (`transport::run`) è lo stesso per i tre modelli. Quello che cambia
//! da un modello all'altro (come si apre una connessione e come un bot manda la posizione) sta
//! nell'interfaccia `Transport`, che ha un'implementazione per modello: `WebSocketA`, `MoqB` e
//! `MoqC`. B e C condividono la connessione al relay (`relay.rs`).

mod model_a;
mod model_b;
mod model_c;
mod relay;
mod transport;

use moq_game::wanderers;

use model_a::WebSocketA;
use model_b::MoqB;
use model_c::MoqC;
use transport::run;

/// Numero di bot: il primo argomento numerico della riga di comando (`gen a 1000` dà 1000).
/// Se non c'è vale 100.
fn parse_n() -> usize {
	std::env::args().skip(1).filter_map(|a| a.parse::<usize>().ok()).next().unwrap_or(100)
}

/// Legge il modello e N dalla riga di comando, calcola le traiettorie e avvia i bot.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
	// Libreria crittografica usata da QUIC e TLS.
	moq_tokio::crypto::install_default().expect("failed to install default crypto provider");
	let mode = std::env::args().nth(1).unwrap_or_default();
	let n = parse_n();
	let elems = wanderers(n);
	match mode.as_str() {
		"a" => run::<WebSocketA>(elems).await,
		"b" => run::<MoqB>(elems).await,
		"c" => run::<MoqC>(elems).await,
		_ => {
			eprintln!("Uso: RAMPA_BOT_S=<bot al secondo> gen <a|b|c> N");
			std::process::exit(1);
		}
	}
}
