// Connessione al relay MoQ, usata dal gioco e dalle pagine di prova dei modelli B e C.
//
// L'indirizzo della macchina dei server si legge dal parametro ?server= dell'indirizzo della
// pagina: la campagna apre per esempio http://localhost:5173/?server=nome-del-server.
// Se il parametro manca si usa la macchina da cui è stata scaricata la pagina.

import * as Moq from "@moq/net";

/** Nome della macchina dei server (relay, server WebSocket e generatore dei bot). */
export const SERVER_HOST =
  new URLSearchParams(globalThis.location?.search ?? "").get("server") || globalThis.location?.hostname || "localhost";

/** Relay usato dal gioco, sulla porta standard 443. */
export const DEFAULT_RELAY_URL = `https://${SERVER_HOST}/anon`;

/** Relay usato nelle prove dei modelli B e C, sulla porta 4443. */
export const BENCH_RELAY_URL = `https://${SERVER_HOST}:4443/anon`;

const encoder = new TextEncoder();

/**
 * Apre una connessione MoQ con il relay all'indirizzo indicato.
 * Il ripiego su WebSocket della libreria è spento: le prove devono passare sempre da
 * WebTransport, cioè da QUIC, altrimenti si misurerebbe un trasporto diverso.
 */
export function connectRelay(relayUrl: string = DEFAULT_RELAY_URL) {
  return Moq.Connection.connect(new URL(relayUrl), { websocket: { enabled: false } });
}

/**
 * Come connectRelay, ma controlla anche la versione del protocollo concordata con il relay.
 * I datagrammi QUIC esistono da moq-lite-05 in poi: con una versione precedente la funzione
 * chiude la connessione e lancia un errore, invece di lasciare una prova che non riceve niente.
 */
export async function connectDatagramRelay(relayUrl: string) {
  const connection = await connectRelay(relayUrl);
  // La versione arriva come testo, per esempio "moq-lite-05": prendo il numero finale.
  const draft = Number(/^moq-lite-(\d+)$/.exec(connection.version)?.[1] ?? 0);
  if (draft < 5) {
    connection.close();
    throw new Error(`datagrammi QUIC non disponibili con la versione negoziata ${connection.version}`);
  }
  return connection;
}

/**
 * Scrive `value` come testo JSON in un datagramma sulla traccia indicata, con l'istante attuale.
 * Restituisce la dimensione del datagramma in byte, che serve al registratore delle misure.
 */
export function sendDatagram(track: Moq.Track.Producer, value: unknown) {
  const payload = encoder.encode(JSON.stringify(value));
  track.appendDatagram(Moq.Time.Timestamp.now(), payload);
  return payload.byteLength;
}
