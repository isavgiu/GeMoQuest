// I tre modelli della pagina di prova, uno per oggetto BenchModel (vedi bench.tsx).
//
// Ogni modello dice alla pagina come collegarsi al suo server e come leggere i messaggi
// ricevuti; tutto il resto lo fa la pagina, uguale per i tre (anche il disegno dei bot):
// - modelA: WebSocket, filtro sul server;
// - modelB: MoQ con il modulo AoI nel relay;
// - modelC: MoQ ad aree, relay senza modifiche.

import * as Moq from "@moq/net";
import { readPositions, readRemovals } from "../../network/messages";
import { CELL_SUB_CELL_SIZE, DEFAULT_ROOM_ID, subscribeNearby } from "../../network/cells";
import { BENCH_RELAY_URL, SERVER_HOST, connectDatagramRelay, sendDatagram } from "../../network/relay";
import type { BenchModel } from "./bench";
import { MEASURE_S, VIEW_RADIUS, WARMUP_S, positionMessage, wallNow } from "./scenario";

// Il client dei modelli A e B manda la sua posizione ogni 50 ms (20 volte al secondo).
const POSITION_INTERVAL_MS = 50;
const decoder = new TextDecoder();

// --------------------------------------------------------------------------------------------
// Modello A
// --------------------------------------------------------------------------------------------
//
// Modello A nella pagina di prova: WebSocket, filtro sul server.
//
// Il client apre una connessione WebSocket con il server (porta 80, TLS), gli manda la sua
// posizione ogni 50 ms e riceve a ogni tick un messaggio con lo snapshot dei bot vicini, se
// c'è almeno una posizione da mandare.
// Lo snapshot contiene solo le posizioni arrivate dopo l'ultimo invio al client (to_send).
// Quando un bot o un altro client esce dal gioco, il server aggiunge al messaggio la voce di
// rimozione [id] e la pagina lo toglie.

const CLIENT_A = "client-ws";
const WS_URL = `wss://${SERVER_HOST}:80`;

export const modelA: BenchModel = {
  description: (
    <>
      Modello A: WebSocket, filtro sul server. Il client simulato invia la sua posizione al server ogni 50 ms (20 Hz),
      come i bot; il server tiene in una tabella l'ultima posizione di ogni bot e a ogni tick di 50 ms invia al client
      lo snapshot dei bot vicini (array di voci [ID, x, y, istante di generazione]) con le sole posizioni arrivate
      dopo l'ultimo invio al client (to_send); uno snapshot vuoto non parte. I vicini sono i bot entro il raggio
      oppure, se il server gira con <code>VARIANTE=griglia</code>, quelli delle celle esagonali toccate dal suo raggio.
      Un bot o un client che esce dal gioco arriva come voce [ID] e viene tolto dalla mappa.
      Il client registra ogni messaggio
      ricevuto (istante di arrivo, dimensione, posizioni); la prova dura {WARMUP_S} s di warm-up più {MEASURE_S} s di
      misura e il CSV contiene i dati grezzi. Richiede sulla VM il container del server WebSocket e il generatore{" "}
      <code>gen a N</code>.
    </>
  ),
  filePrefix: "bench_ws",
  texts: {
    connecting: "Connessione al server WebSocket…",
    connected: (players) => `${players} bot ricevuti nell'ultima finestra, filtrati dal server.`,
    error: "Connessione WebSocket fallita.",
  },

  // Apre il WebSocket, manda la posizione del client ogni 50 ms e disegna ogni snapshot ricevuto.
  start(ctx) {
    const ws = new WebSocket(WS_URL);

    // Posizione del client: parte subito all'apertura e poi ogni 50 ms. Anche i messaggi
    // mandati finiscono nel CSV, per misurare la larghezza di banda dal client al server.
    const sendPosition = () => {
      if (!ctx.active() || ws.readyState !== ws.OPEN) return;
      try {
        const { x, y } = ctx.viewer();
        const text = JSON.stringify(positionMessage(CLIENT_A, x, y));
        ws.send(text);
        ctx.recorder.sent(wallNow(), text.length);
      } catch {
        // Socket chiuso proprio in questo momento: la posizione si perde.
      }
    };
    ws.onopen = sendPosition;
    const positionInterval = setInterval(sendPosition, POSITION_INTERVAL_MS);

    // Ogni messaggio è uno snapshot: si registra, si tolgono le entità uscite dal gioco e si
    // disegnano i bot che contiene. I bot che non ci sono restano fermi dove erano.
    ws.onmessage = (event) => {
      if (!ctx.active()) return;
      const arrival = wallNow();
      const text = event.data as string;
      const nearby = readPositions(text);
      if (!nearby) return;

      ctx.received();
      ctx.recorder.record(arrival, text.length, nearby);
      for (const id of readRemovals(text)) ctx.dots.remove(id);
      ctx.dots.place(nearby);
    };

    ws.onerror = () => {
      if (ctx.active()) ctx.failed();
    };
    // Una connessione che si chiude durante la prova è un errore, come una che non si apre.
    ws.onclose = () => {
      if (ctx.active()) ctx.failed();
    };

    return {
      // Smette di mandare la posizione e chiude il WebSocket.
      stop() {
        clearInterval(positionInterval);
        ws.close();
      },
    };
  },
};

// --------------------------------------------------------------------------------------------
// Modello B
// --------------------------------------------------------------------------------------------
//
// Modello B nella pagina di prova: MoQ con il modulo AoI nel relay.
//
// Il client pubblica la sua posizione sulla traccia aoi/viewer/{id}/pos e riceve gli snapshot
// sulla traccia aoi/nearby/{id}/state. Uno snapshot può arrivare diviso in più datagrammi,
// tutti con lo stesso numero di sequenza (il tick del modulo, in server/src/bin/relay_aoi.rs).
// Come in A, lo snapshot contiene solo le posizioni nuove. Le voci di rimozione [id] arrivano
// invece sulla traccia aoi/nearby/{id}/removed, su stream, perché non devono andare perse.

/**
 * Collega il client del modello B.
 *
 * - Pubblica il broadcast aoi/viewer/{localId} con la traccia "pos" e ci scrive la propria
 *   posizione ogni `positionIntervalMs` millisecondi, come fanno i bot.
 * - Aspetta che il modulo AoI annunci aoi/nearby/{localId} e si iscrive alla sua traccia
 *   "state": ogni datagramma è un pezzo di snapshot, e `sequence` è il numero del tick.
 * - Si iscrive anche alla traccia "removed" dello stesso broadcast: ogni frame contiene le voci
 *   di rimozione delle entità uscite dal gioco.
 *
 * `onState` riceve ogni datagramma, `onRemoved` ogni frame di rimozioni, `onSent` la dimensione
 * di ogni posizione mandata. Restituisce la funzione che chiude tutto.
 */
async function subscribeAoiNative(
  localId: string,
  getViewerPosition: () => { x: number; y: number },
  relayUrl: string,
  onState: (payload: Uint8Array, sequence: number) => void,
  onRemoved: (payload: Uint8Array) => void,
  positionIntervalMs: number,
  onSent: (bytes: number) => void,
) {
  const connection = await connectDatagramRelay(relayUrl);

  // Traccia in uscita con la posizione del client.
  const upBroadcast = new Moq.Broadcast.Producer();
  connection.publish(Moq.Path.from("aoi", "viewer", localId), upBroadcast);
  const upTrack = upBroadcast.createTrack("pos");
  // Manda in un datagramma la posizione attuale del client.
  const sendPosition = () => {
    try {
      const { x, y } = getViewerPosition();
      onSent(sendDatagram(upTrack, positionMessage(localId, x, y)));
    } catch {
      // Traccia chiusa durante la chiusura della pagina: la posizione si perde e basta.
    }
  };
  sendPosition();
  const positionInterval = setInterval(sendPosition, positionIntervalMs);

  let stopped = false;
  // Il broadcast con gli snapshot nasce solo quando il modulo AoI vede il client: lo si aspetta.
  const nearby = connection.announcedBroadcast(Moq.Path.from("aoi", "nearby", localId));

  // Legge i datagrammi della traccia "state" finché la prova è in corso.
  const readState = async (broadcast: Moq.Broadcast.Consumer) => {
    const stateTrack = broadcast.subscribe("state");
    try {
      for (;;) {
        if (stopped) return;
        const datagram = await stateTrack.recvDatagram();
        if (datagram === undefined || stopped) return;
        onState(datagram.payload, datagram.sequence);
      }
    } catch {
      // Traccia chiusa: la lettura finisce qui.
    } finally {
      stateTrack.close();
    }
  };
  // Legge i frame della traccia "removed". Ogni rimozione è in un gruppo nuovo: recvGroup li
  // restituisce tutti nell'ordine di arrivo, senza saltare i gruppi più vecchi.
  const readRemoved = async (broadcast: Moq.Broadcast.Consumer) => {
    const removedTrack = broadcast.subscribe("removed");
    try {
      for (;;) {
        if (stopped) return;
        const group = await removedTrack.recvGroup();
        if (group === undefined || stopped) return;
        for (;;) {
          const frame = await group.readFrame();
          if (frame === undefined || stopped) break;
          onRemoved(frame.payload);
        }
      }
    } catch {
      // Traccia chiusa: la lettura finisce qui.
    } finally {
      removedTrack.close();
    }
  };
  // Se il broadcast viene annunciato di nuovo (per esempio dopo una riconnessione del modulo),
  // si riparte a leggere dal nuovo.
  const readBroadcast = (broadcast: Moq.Broadcast.Consumer) => {
    void readState(broadcast);
    void readRemoved(broadcast);
  };
  const stopWatch = nearby.active.subscribe((broadcast) => {
    if (broadcast && !stopped) readBroadcast(broadcast);
  });
  const current = nearby.active.peek();
  if (current) readBroadcast(current);

  return function stop() {
    stopped = true;
    clearInterval(positionInterval);
    stopWatch();
    try {
      nearby.close();
      upTrack.close();
      upBroadcast.close();
      connection.close();
    } catch {
      // Qualcosa era già chiuso.
    }
  };
}

const CLIENT_B = "viewer-moq";

export const modelB: BenchModel = {
  description: (
    <>
      Modello B: MoQ con server (modulo AoI nel relay). Il client simulato pubblica ogni 50 ms (20 Hz), come i bot, la
      traccia <code>aoi/viewer/{"{id}"}/pos</code> con le proprie coordinate. Il server tiene in una tabella l'ultima
      posizione di ogni bot e a ogni tick di 50 ms invia sulla traccia <code>aoi/nearby/{"{id}"}/state</code> lo
      snapshot dei bot vicini (scelti come in A, solo le posizioni nuove; uno snapshot vuoto non parte),
      diviso in datagrammi QUIC da al massimo 1100 byte con lo stesso numero di gruppo. Un bot o un client che esce
      dal gioco arriva come voce [ID] sulla traccia <code>aoi/nearby/{"{id}"}/removed</code>, su stream, e viene
      tolto dalla mappa. Il client registra ogni datagramma ricevuto (istante di arrivo,
      dimensione, posizioni, gruppo); la prova dura {WARMUP_S} s di warm-up
      più {MEASURE_S} s di misura e il CSV contiene i dati grezzi. Richiede sulla VM il container del relay B e il
      generatore <code>gen b N</code>.
    </>
  ),
  filePrefix: "bench_aoi_moq",
  texts: {
    connecting: "Connessione al relay…",
    connected: (players) => `${players} bot ricevuti nell'ultima finestra, filtrati dal server.`,
    error: "Connessione al relay fallita.",
  },

  // Collega il client al relay e disegna i bot di ogni datagramma.
  start(ctx) {
    let stopSub: (() => void) | null = null;
    // Numero dello snapshot più recente da cui è arrivato almeno un datagramma.
    let snapshotSequence = -1;

    // Un datagramma: si registra sempre e si disegnano i bot che contiene. Un datagramma di uno
    // snapshot vecchio, arrivato in ritardo, non cambia il disegno: riporterebbe i bot indietro.
    function onState(payload: Uint8Array, sequence: number) {
      if (!ctx.active()) return;
      const arrival = wallNow();
      const nearby = readPositions(decoder.decode(payload));
      if (!nearby) return;

      ctx.received();
      ctx.recorder.record(arrival, payload.byteLength, nearby, sequence);

      if (sequence < snapshotSequence) return;
      snapshotSequence = sequence;
      ctx.dots.place(nearby);
    }

    // Un frame di rimozioni: si registra come un messaggio senza posizioni, così i suoi byte si
    // contano, e si tolgono le entità uscite dal gioco.
    function onRemoved(payload: Uint8Array) {
      if (!ctx.active()) return;
      const arrival = wallNow();
      const text = decoder.decode(payload);
      ctx.received();
      ctx.recorder.record(arrival, payload.byteLength, []);
      for (const id of readRemovals(text)) ctx.dots.remove(id);
    }

    // L'id del client ha un suffisso con l'ora, così due prove di fila non usano la stessa traccia.
    subscribeAoiNative(
      `${CLIENT_B}-${Date.now().toString(36)}`,
      ctx.viewer,
      BENCH_RELAY_URL,
      onState,
      onRemoved,
      POSITION_INTERVAL_MS,
      (bytes) => ctx.recorder.sent(wallNow(), bytes),
    )
      .then((stop) => {
        // Se la prova è finita mentre ci si collegava, si chiude subito.
        if (!ctx.active()) {
          stop();
          return;
        }
        stopSub = stop;
      })
      .catch((err) => {
        if (ctx.active()) ctx.failed(err);
      });

    return {
      // Smette di mandare la posizione e chiude la connessione al relay.
      stop() {
        if (stopSub) stopSub();
      },
    };
  },
};

// --------------------------------------------------------------------------------------------
// Modello C
// --------------------------------------------------------------------------------------------
//
// Modello C nella pagina di prova: MoQ ad aree, relay senza modifiche e nessun server di gioco.
//
// Il client non manda niente: si iscrive alle celle intorno a sé e riceve una traccia per ogni
// bot che si trova in quelle celle, con un datagramma per ogni posizione. Il filtro sul raggio
// esatto lo fa il client, nel disegno della pagina (bench.tsx). Le varianti sono due:
// - quadrati: celle quadrate di lato 140, la propria e le 8 limitrofe;
// - esagoni: celle esagonali che il cerchio interseca (vedi network/spatial.ts), con una stanza
//   separata e to_send nel publisher. Ogni campionamento nuovo resta inviabile, anche a
//   coordinate ferme; non viene ripubblicato lo stesso campionamento già inviato.

const BENCH_ROOM = `${DEFAULT_ROOM_ID}-bench`;
const CLIENT_C = "viewer-cellsub";

function cellModel(geometry: "square" | "hex"): BenchModel {
  const hex = geometry === "hex";
  return {
    description: (
      <>
        Modello C: MoQ ad aree, relay non modificato, nessun server. Il client simulato non invia dati: si iscrive{" "}
        {hex
          ? "alle celle esagonali che intersecano il suo raggio, con to_send nel publisher"
          : "alla sua cella e alle 8 limitrofe (blocco 3x3 di celle quadrate)"}{" "}
        e riceve una traccia per ogni bot presente in quelle celle. Il client registra ogni datagramma QUIC ricevuto
        (istante di arrivo, dimensione, posizione); la prova dura {WARMUP_S} s di warm-up più {MEASURE_S} s di misura e
        il CSV contiene i dati grezzi. Richiede sulla VM il container del relay C e il generatore <code>gen c N</code>.
      </>
    ),
    filePrefix: hex ? "bench_cellsub_esagoni" : "bench_cellsub",
    texts: {
      connecting: "Connessione al relay…",
      connected: (players) => `${players} bot ricevuti nell'ultima finestra dalle celle osservate.`,
      error: "Connessione al relay fallita.",
    },

    // Si iscrive alle celle intorno al client e disegna i bot entro il raggio.
    start(ctx) {
      let stopNearby: (() => void) | null = null;
      // Ultimo numero di sequenza letto da ogni traccia: un datagramma più vecchio si scarta.
      const lastSequence = new Map<string, number>();

      // Un datagramma con la posizione di un bot. Si registra e si passa al disegno, che tiene
      // solo i bot entro il raggio (le celle coprono più del cerchio).
      function onPosition(payload: Uint8Array, streamKey: string, groupSequence: number) {
        if (!ctx.active()) return;
        const previous = lastSequence.get(streamKey);
        if (previous !== undefined && groupSequence <= previous) return;
        lastSequence.set(streamKey, groupSequence);
        const arrival = wallNow();
        const positions = readPositions(decoder.decode(payload));
        if (!positions) return;

        ctx.received();
        ctx.recorder.record(arrival, payload.byteLength, positions);
        ctx.dots.place(positions);
      }

      subscribeNearby({
        roomId: hex ? `${BENCH_ROOM}-esagoni` : BENCH_ROOM,
        geometry,
        localId: CLIENT_C,
        viewer: ctx.viewer,
        viewRadius: VIEW_RADIUS,
        onPosition,
        // Il bot non è più annunciato nelle celle guardate (traccia chiusa o cella lasciata):
        // si toglie dalla mappa.
        onRemove: ctx.dots.remove,
        cellSize: CELL_SUB_CELL_SIZE,
        relayUrl: BENCH_RELAY_URL,
        datagrams: true,
      })
        .then((stop) => {
          // Se la prova è finita mentre ci si collegava, si chiude subito.
          if (!ctx.active()) stop();
          else stopNearby = stop;
        })
        .catch((err) => {
          if (ctx.active()) ctx.failed(err);
        });

      return {
        // Chiude le iscrizioni alle celle e la connessione al relay.
        stop() {
          if (stopNearby) stopNearby();
        },
      };
    },
  };
}

export const modelC = cellModel("square");
export const modelCHex = cellModel("hex");
