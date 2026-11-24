// Registratore delle misure di una prova, uguale per i tre modelli.
//
// Per ogni messaggio ricevuto salva una riga per ogni posizione contenuta: istante di arrivo,
// numero del messaggio, dimensione, id, coordinate, istante di invio e gruppo (solo in B).
// Le righe finiscono nel CSV che la campagna scarica e che l'analisi legge. Ogni due secondi
// calcola anche latenza, jitter e larghezza di banda della finestra, mostrati nella tabella
// della pagina.

import type { PositionUpdate } from "../../network/messages";

/** Riga della tabella sotto la mappa: valori di una finestra di due secondi. */
export interface WindowRow {
  second: number;
  players: number;
  e2eMs: number | undefined;
  jitterMs: number | undefined;
  bandwidthKiBps: number;
}

/** Durata di una finestra della tabella. */
export const WINDOW_MS = 2000;

const CSV_HEADER = "arrival_ms,message,message_bytes,id,x,y,t_ms,group,event";

// Media con due cifre decimali, o undefined se non ci sono campioni.
const average = (sum: number, count: number) => (count > 0 ? Number((sum / count).toFixed(2)) : undefined);

// Deviazione standard calcolata da somma e somma dei quadrati, con due cifre decimali.
const deviation = (sum: number, squares: number, count: number) =>
  count > 0 ? Number(Math.sqrt(Math.max(0, squares / count - (sum / count) ** 2)).toFixed(2)) : undefined;

/**
 * Crea il registratore di una prova. Restituisce un oggetto con i metodi usati dalla pagina:
 * record per i messaggi ricevuti, sent per quelli mandati, takeWindow per la tabella e csv
 * per il file finale.
 *
 * Dopo `runMs` millisecondi dal primo messaggio ricevuto i messaggi non vengono più salvati.
 */
export function makeRecorder(runMs: number) {
  const lines: string[] = [];
  // Ultimo istante di invio visto per ogni bot: serve a contare la latenza una volta sola.
  const lastT = new Map<string, number>();
  let message = 0;
  let startTime: number | undefined;
  let finished = false;
  let windowStart: number | undefined;
  let players = new Set<string>();
  let e2eSum = 0;
  let e2eSquares = 0;
  let e2eCount = 0;
  let bytes = 0;

  function start(time: number) {
    if (startTime !== undefined) return;
    startTime = time;
    windowStart = time;
    lines.push([time.toFixed(3), -2, 0, "", "", "", "", "", "start"].join(","));
  }

  return {
    /**
     * Segna l'inizio della prova con una riga "start" (message = -2). Lo chiama record al
     * primo messaggio ricevuto, per cui la prova comincia con l'arrivo del primo dato.
     */
    start,
    /**
     * Segna la fine regolare della prova con una riga "end" (message = -3). L'analisi accetta
     * solo i CSV con entrambe le righe: un file senza "end" viene da una prova interrotta.
     */
    finish(time: number) {
      if (finished || startTime === undefined) return;
      finished = true;
      lines.push([time.toFixed(3), -3, 0, "", "", "", "", "", "end"].join(","));
    },
    /**
     * Registra un messaggio ricevuto all'istante `arrival` con le posizioni che contiene.
     * Una posizione entra nella
     * latenza solo se il suo istante di invio è più recente dell'ultimo visto per lo stesso
     * bot: le ripetizioni non contano.
     */
    record(arrival: number, messageBytes: number, positions: PositionUpdate[], group?: number) {
      start(arrival);
      if (finished || arrival - startTime! > runMs) return;
      const id = message++;
      const stamp = arrival.toFixed(3);
      const groupCell = group === undefined ? "" : String(group);
      bytes += messageBytes;
      if (positions.length === 0) {
        // Messaggio senza posizioni valide: una riga senza posizione, così i suoi byte si contano.
        lines.push([stamp, id, messageBytes, "", "", "", "", groupCell, "data"].join(","));
        return;
      }
      for (const p of positions) {
        lines.push([stamp, id, messageBytes, p.id, p.x, p.y, p.t, groupCell, "data"].join(","));
        players.add(p.id);
        const previous = lastT.get(p.id);
        if (!Number.isFinite(p.t) || (previous !== undefined && p.t <= previous)) continue;
        lastT.set(p.id, p.t);
        const transit = arrival - p.t;
        e2eSum += transit;
        e2eSquares += transit * transit;
        e2eCount++;
      }
    },
    /** Registra un messaggio mandato dal client (la sua posizione), con message = -1. */
    sent(time: number, messageBytes: number) {
      if (finished || (startTime !== undefined && time - startTime > runMs)) return;
      lines.push([time.toFixed(3), -1, messageBytes, "", "", "", "", "", "sent"].join(","));
    },
    /** Vero dopo l'avvio della prova. */
    started() {
      return startTime !== undefined;
    },
    /** Millisecondi passati dall'avvio della prova. */
    elapsed(now: number) {
      return startTime === undefined ? 0 : now - startTime;
    },
    /**
     * Se sono passati almeno WINDOW_MS dall'inizio della finestra, restituisce i valori della
     * finestra (bot visti, latenza media, jitter, larghezza di banda) e ne apre una nuova.
     * Altrimenti restituisce undefined.
     */
    takeWindow(now: number): WindowRow | undefined {
      if (startTime === undefined || windowStart === undefined) return undefined;
      const span = now - windowStart;
      if (span < WINDOW_MS) return undefined;
      const row: WindowRow = {
        second: Math.round((now - startTime) / 1000),
        players: players.size,
        e2eMs: average(e2eSum, e2eCount),
        jitterMs: deviation(e2eSum, e2eSquares, e2eCount),
        bandwidthKiBps: Number((bytes / 1024 / (span / 1000)).toFixed(2)),
      };
      windowStart = now;
      players = new Set();
      e2eSum = 0;
      e2eSquares = 0;
      e2eCount = 0;
      bytes = 0;
      return row;
    },
    /** Il contenuto del CSV: intestazione e tutte le righe registrate. */
    csv() {
      return [CSV_HEADER, ...lines].join("\n");
    },
  };
}

/** Il tipo del registratore restituito da makeRecorder. */
export type Recorder = ReturnType<typeof makeRecorder>;

/**
 * Fa scaricare al browser il CSV con un nome del tipo `${prefix}_2026-11-07T10-00-00-000Z.csv`.
 * È il file che prova_browser.py intercetta e salva nella cartella dei dati.
 */
export function downloadCsv(content: string, prefix: string) {
  const blob = new Blob([content], { type: "text/csv" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `${prefix}_${new Date().toISOString().replace(/[:.]/g, "-")}.csv`;
  a.click();
  URL.revokeObjectURL(url);
}
