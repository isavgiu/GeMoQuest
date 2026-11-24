//! Modello C: moq-relay 0.15.8 senza nessuna modifica.
//!
//! Il programma avvia soltanto il relay della libreria, con le opzioni lette dalla riga di
//! comando (porta, certificato, permessi; vedi start_server in bench/banco.sh). Il relay
//! inoltra le tracce delle celle dai bot ai client iscritti senza sapere niente del gioco.

use moq_relay::{Config, Relay};

/// Legge la configurazione, avvia il relay e resta attivo finché il relay non si ferma.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
	// Libreria crittografica usata da QUIC.
	moq_tokio::crypto::install_default().expect("failed to install default crypto provider");
	Relay::load(Config::load()?).await?.run().await
}
