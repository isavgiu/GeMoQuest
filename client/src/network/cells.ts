// Pubblicazione e ricezione delle posizioni divise per celle della mappa.
//
// Le usano il gioco (celle quadrate da 140, stream) e il modello C (celle da 140 quadrate o
// esagonali, datagrammi). Chi pubblica scrive la sua posizione sulla traccia "position" del
// broadcast spatial/{stanza}/{cella}/{id}, cioè nel namespace della cella in cui si trova; chi
// riceve si iscrive solo alle celle che il suo raggio può raggiungere. Il relay non filtra
// niente: inoltra a ogni iscritto quello che arriva nelle sue celle.

import * as Moq from "@moq/net";
import { DEFAULT_RELAY_URL, connectDatagramRelay, connectRelay } from "./relay";
import { hexCellsInRadius } from "./spatial";

/** Stanza del gioco; le prove del modello C usano la stanza `${DEFAULT_ROOM_ID}-bench`. */
export const DEFAULT_ROOM_ID = "stanza-test";

/** Lato delle celle nel modello C, uguale a CELL_SUB_CELL_SIZE in server/src/lib.rs. */
export const CELL_SUB_CELL_SIZE = 140;

/** Lato delle celle nel gioco: le stesse celle quadrate del modello C (CELL_SIZE in game_bots.rs). */
export const DEFAULT_CELL_SIZE = CELL_SUB_CELL_SIZE;

// Ogni quanto si ricalcola l'elenco delle celle intorno a chi riceve.
const CELL_CHECK_INTERVAL_MS = 500;

// Margine intorno ai bordi della cella: chi si muove a cavallo del confine non cambia cella
// avanti e indietro più volte al secondo.
export const CELL_MARGIN = 8;

// Quando una traccia si chiude si aspetta un po' prima di togliere l'entità: spesso è solo
// passata in una cella vicina e la sua nuova traccia sta per arrivare.
const REMOVE_GRACE_MS = 250;

/** Messaggio pubblicato dal gioco per ogni giocatore. */
export interface PlayerPosition {
  id: string;
  x: number;
  y: number;
  seq?: number;
}

// Legge il prossimo dato di una traccia. Con `datagrams` legge un datagramma QUIC (modello C),
// altrimenti il prossimo frame di uno stream (gioco). In tutti e due i casi restituisce il
// contenuto e il numero di sequenza, o undefined quando la traccia è finita.
async function readPosition(track: Moq.Track.Subscriber, datagrams: boolean) {
  if (datagrams) {
    const datagram = await track.recvDatagram();
    return datagram && { payload: datagram.payload, sequence: datagram.sequence };
  }
  const frame = await track.readFrameSequence();
  return frame && { payload: frame.payload, sequence: frame.group };
}

// Crea una funzione che a ogni posizione dice in quale cella si trova chi la pubblica.
// Tiene a mente la cella attuale e la cambia solo quando la posizione esce dalla cella
// di più di CELL_MARGIN: è il margine che evita di cambiare cella di continuo sul bordo.
function makeCellTracker(cellSize: number) {
  let cx: number | null = null;
  let cy: number | null = null;

  return function track(x: number, y: number): string {
    if (cx === null || cy === null) {
      cx = Math.floor(x / cellSize);
      cy = Math.floor(y / cellSize);
      return `cell-${cx}-${cy}`;
    }
    const withinCurrent =
      x >= cx * cellSize - CELL_MARGIN &&
      x < (cx + 1) * cellSize + CELL_MARGIN &&
      y >= cy * cellSize - CELL_MARGIN &&
      y < (cy + 1) * cellSize + CELL_MARGIN;
    if (withinCurrent) return `cell-${cx}-${cy}`;

    cx = Math.floor(x / cellSize);
    cy = Math.floor(y / cellSize);
    return `cell-${cx}-${cy}`;
  };
}

/**
 * Pubblica 10 volte al secondo la posizione di un giocatore nella traccia della sua cella.
 * Quando il giocatore cambia cella chiude il broadcast vecchio e ne apre uno nella cella nuova.
 * Se la connessione cade, riprova a collegarsi al giro successivo.
 * Restituisce la funzione che ferma la pubblicazione.
 */
export async function publishPositionInCell(
  roomId: string,
  entityId: string,
  getPosition: () => { x: number; y: number },
  cellSize: number = DEFAULT_CELL_SIZE,
  relayUrl: string = DEFAULT_RELAY_URL,
) {
  let connection: Awaited<ReturnType<typeof connectRelay>> | undefined;
  let broadcast: Moq.Broadcast.Producer | undefined;
  let track: Moq.Track.Producer | undefined;
  let currentCell: string | undefined;
  const trackCell = makeCellTracker(cellSize);
  let stopped = false;
  let connecting = false;

  // Apre (o riapre) la connessione con il relay. Dopo una nuova connessione la cella attuale
  // viene dimenticata, così al giro successivo il broadcast viene ricreato.
  async function connectAndSetup() {
    if (stopped || connecting) return;
    connecting = true;
    try {
      const newConnection = await connectRelay(relayUrl);
      if (stopped) {
        newConnection.close();
        return;
      }
      connection = newConnection;
      currentCell = undefined;
    } catch {
      // Relay non raggiungibile: si riprova al prossimo errore di scrittura.
    } finally {
      connecting = false;
    }
  }

  // Annuncia il broadcast spatial/{stanza}/{cella}/{id} con la traccia "position".
  function publishIntoCell(cell: string) {
    if (!connection) return;
    broadcast = new Moq.Broadcast.Producer();
    connection.publish(Moq.Path.from("spatial", roomId, cell, entityId), broadcast);
    track = broadcast.createTrack("position");
    currentCell = cell;
  }

  await connectAndSetup();

  // Ogni 100 ms: cella della posizione attuale, cambio di broadcast se serve, scrittura del frame.
  let seq = 0;
  const interval = setInterval(() => {
    try {
      const { x, y } = getPosition();
      const cell = trackCell(x, y);
      if (cell !== currentCell) {
        broadcast?.close();
        publishIntoCell(cell);
      }
      const state: PlayerPosition = { id: entityId, x, y, seq: seq++ };
      track?.writeJson([state]);
    } catch {
      // Scrittura non riuscita: la connessione è caduta, se ne apre un'altra.
      track = undefined;
      connection = undefined;
      void connectAndSetup();
    }
  }, 100);

  return function stop() {
    stopped = true;
    clearInterval(interval);
    try {
      broadcast?.close();
      connection?.close();
    } catch {
      // La connessione poteva essere già chiusa: non c'è altro da fare.
    }
  };
}

/** Parametri di subscribeNearby. */
export interface NearbyOptions {
  /** Celle quadrate (gioco e variante quadrati del modello C) o esagonali (variante esagoni di C). */
  geometry?: "square" | "hex";
  /** Stanza in cui cercare le celle. */
  roomId: string;
  /** Id di chi riceve: la sua traccia, se c'è, viene saltata. */
  localId: string;
  /** Posizione attuale di chi riceve, letta ogni volta che si ricalcolano le celle. */
  viewer: () => { x: number; y: number };
  /** Raggio entro cui servono i dati: decide quante celle intorno guardare. */
  viewRadius: number;
  /** Chiamata per ogni dato ricevuto, con il contenuto, una chiave della traccia e il numero di sequenza. */
  onPosition: (payload: Uint8Array, streamKey: string, groupSequence: number) => void;
  /** Chiamata quando un'entità non arriva più da nessuna cella. */
  onRemove?: (entityId: string) => void;
  /** Lato delle celle (140 nel gioco e nel modello C). */
  cellSize?: number;
  /**
   * Margine con cui pubblica chi si vuole ricevere (CELL_MARGIN nel gioco, 0 nel modello C):
   * chi sta a meno di questo margine dal bordo di una cella può essere ancora pubblicato nella
   * cella accanto, per cui il quadrato delle celle da guardare si allarga di altrettanto.
   */
  margin?: number;
  /** Indirizzo del relay. */
  relayUrl?: string;
  /** Vero per leggere datagrammi QUIC (modello C), falso per gli stream del gioco. */
  datagrams?: boolean;
}

/**
 * Si iscrive alle celle intorno a chi riceve e passa a `onPosition` ogni dato in arrivo.
 *
 * Ogni 500 ms ricalcola le celle che il raggio può toccare: smette di guardare quelle uscite
 * e comincia a guardare quelle nuove. In ogni cella ascolta gli annunci del relay e, per ogni
 * entità annunciata, si iscrive alla sua traccia "position". Restituisce la funzione che
 * chiude tutto.
 */
export async function subscribeNearby({
  roomId,
  localId,
  viewer,
  viewRadius,
  onPosition,
  onRemove = () => {},
  cellSize = DEFAULT_CELL_SIZE,
  margin = 0,
  relayUrl = DEFAULT_RELAY_URL,
  datagrams = false,
  geometry = "square",
}: NearbyOptions) {
  const connection = datagrams ? await connectDatagramRelay(relayUrl) : await connectRelay(relayUrl);
  const roomPrefix = Moq.Path.from("spatial", roomId);

  let stopped = false;
  // Contatore che distingue ogni iscrizione a una traccia, anche della stessa entità.
  let subscriptionCount = 0;
  // Per ogni entità, l'iscrizione che ne ha ricevuto l'ultimo dato: un'entità che passa da una
  // cella all'altra può avere due iscrizioni attive per un momento.
  const owners = new Map<string, number>();
  const cellWatchers = new Map<string, { stop: () => void }>();

  // Celle che il cerchio di raggio viewRadius intorno a chi riceve può toccare.
  function nearbyCells(): string[] {
    const { x, y } = viewer();
    // Con gli esagoni solo le celle che il cerchio interseca davvero (vedi spatial.ts).
    if (geometry === "hex") return hexCellsInRadius(x, y, viewRadius, cellSize);
    const cells: string[] = [];
    const reach = viewRadius + margin;
    const minCx = Math.floor((x - reach) / cellSize);
    const maxCx = Math.floor((x + reach) / cellSize);
    const minCy = Math.floor((y - reach) / cellSize);
    const maxCy = Math.floor((y + reach) / cellSize);
    for (let cx = minCx; cx <= maxCx; cx++) {
      for (let cy = minCy; cy <= maxCy; cy++) {
        cells.push(`cell-${cx}-${cy}`);
      }
    }
    return cells;
  }

  // Guarda una cella: ascolta gli annunci nel suo namespace e si iscrive a ogni entità attiva.
  function watchCell(cell: string) {
    const cellPrefix = Moq.Path.join(roomPrefix, Moq.Path.from(cell));
    let cellStopped = false;
    let currentAnnounced: ReturnType<typeof connection.announced> | undefined;
    const announcedActive = new Set<string>();
    const entitySubs = new Map<string, () => void>();

    // Si iscrive alla traccia di un'entità della cella e la legge finché resta annunciata.
    function startEntity(entityId: string) {
      const cellEntityPrefix = Moq.Path.join(cellPrefix, Moq.Path.from(entityId));
      const token = ++subscriptionCount;
      let entityStopped = false;
      let positionTrack: ReturnType<ReturnType<typeof connection.consume>["subscribe"]> | undefined;

      // Fine di questa iscrizione: se nessun'altra iscrizione ha ricevuto dati della stessa
      // entità nel frattempo, dopo REMOVE_GRACE_MS l'entità viene tolta.
      const release = () => {
        if (entitySubs.get(entityId) === stop) entitySubs.delete(entityId);
        if (owners.get(entityId) !== token) return;
        setTimeout(() => {
          if (owners.get(entityId) !== token) return;
          owners.delete(entityId);
          if (!stopped) onRemove(entityId);
        }, REMOVE_GRACE_MS);
      };
      // Smette di leggere la traccia di questa entità; release poi la toglie, se nel frattempo
      // non arrivano dati da un'altra traccia.
      const stop = () => {
        entityStopped = true;
        try {
          positionTrack?.close();
        } catch {
          // Traccia già chiusa.
        }
        release();
      };
      entitySubs.set(entityId, stop);

      void (async () => {
        // Se la traccia si chiude ma l'entità è ancora annunciata, ci si iscrive di nuovo.
        while (!(entityStopped || cellStopped || stopped)) {
          try {
            positionTrack = connection.consume(cellEntityPrefix).subscribe("position");
            const streamKey = `${cell}/${entityId}/${token}/${subscriptionCount++}`;
            for (;;) {
              const position = await readPosition(positionTrack, datagrams);
              if (position === undefined || entityStopped || cellStopped || stopped) break;
              owners.set(entityId, token);
              onPosition(position.payload, streamKey, position.sequence);
            }
          } catch {
            // Errore di lettura: si chiude la traccia e si decide sotto se riprovare.
          } finally {
            try {
              positionTrack?.close();
            } catch {
              // Traccia già chiusa.
            }
          }
          if (entityStopped || cellStopped || stopped || !announcedActive.has(entityId)) break;
          await new Promise((resolve) => setTimeout(resolve, 250));
        }
        release();
      })();
    }

    // Ciclo sugli annunci della cella: un'entità attiva viene seguita, una non più attiva lasciata.
    void (async () => {
      while (!cellStopped && !stopped) {
        announcedActive.clear();
        try {
          const announced = connection.announced(cellPrefix);
          currentAnnounced = announced;
          for (;;) {
            if (cellStopped || stopped) return;
            const event = await announced.next();
            if (!event) break;

            const entityId = event.path;
            // La propria traccia non serve: chi riceve conosce già la sua posizione.
            if (entityId === localId) continue;

            if (!event.active) {
              announcedActive.delete(entityId);
              entitySubs.get(entityId)?.();
              continue;
            }

            announcedActive.add(entityId);
            if (!entitySubs.has(entityId)) startEntity(entityId);
          }
        } catch {
          // Annunci interrotti: si riprova dopo un secondo.
        }
        if (!cellStopped && !stopped) {
          await new Promise((resolve) => setTimeout(resolve, 1000));
        }
      }
    })();

    cellWatchers.set(cell, {
      stop: () => {
        cellStopped = true;
        for (const stopEntity of [...entitySubs.values()]) stopEntity();
        entitySubs.clear();
        try {
          currentAnnounced?.close();
        } catch {
          // Annunci già chiusi.
        }
      },
    });
  }

  // Aggiorna l'insieme delle celle guardate: chiude quelle lontane, apre quelle nuove.
  function refreshCells() {
    if (stopped) return;
    const active = new Set(nearbyCells());
    for (const [cell, watcher] of cellWatchers) {
      if (!active.has(cell)) {
        watcher.stop();
        cellWatchers.delete(cell);
      }
    }
    for (const cell of active) {
      if (!cellWatchers.has(cell)) watchCell(cell);
    }
  }

  refreshCells();
  const interval = setInterval(refreshCells, CELL_CHECK_INTERVAL_MS);

  return function stop() {
    stopped = true;
    clearInterval(interval);
    for (const watcher of cellWatchers.values()) watcher.stop();
    try {
      connection.close();
    } catch {
      // Connessione già chiusa.
    }
  };
}
