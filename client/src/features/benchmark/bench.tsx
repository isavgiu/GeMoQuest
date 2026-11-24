// Pagina di prova comune ai modelli A, B e C: pulsanti, tabella dei risultati, disegno dei bot
// e la pagina BenchPage con l'interfaccia BenchModel.
//
// La pagina fa tutto quello che è uguale nei tre modelli. Quello che cambia (come collegarsi e
// come leggere i messaggi) sta in un oggetto BenchModel per modello, nel file models.tsx: la
// pagina lo usa sempre nello stesso modo, senza sapere quale modello ha davanti (pattern Strategy).
// Lo scenario (mappa, orbita, orologio, durata) è in scenario.ts, il registratore delle misure
// in recorder.ts.

import { useEffect, useRef, useState, type ReactNode } from "react";
import kaplay from "kaplay";
import type { GameObj, KAPLAYCtx, PosComp } from "kaplay";
import type { PositionUpdate } from "../../network/messages";
import { downloadCsv, makeRecorder, type Recorder, type WindowRow } from "./recorder";
import { RUN_MS, VIEW_RADIUS, WORLD_H, WORLD_W, observerPosition, scenarioTime, syncWallClock, wallNow } from "./scenario";

// --------------------------------------------------------------------------------------------
// Pulsanti e tabella dei risultati
// --------------------------------------------------------------------------------------------
//
// Pulsanti e tabella delle pagine di prova, uguali per i tre modelli.
//
// I testi dei pulsanti ("Avvia", "Ferma", "Scarica CSV") li cerca prova_browser.py per pilotare
// la pagina durante la campagna: se si cambiano qui vanno cambiati anche lì.

/**
 * Pulsante che avvia o ferma la prova e, a prova ferma con dei dati, il pulsante per
 * scaricare il CSV.
 */
export function BenchButtons({
  running,
  hasData,
  onToggle,
  onDownload,
}: {
  running: boolean;
  hasData: boolean;
  onToggle: () => void;
  onDownload: () => void;
}) {
  return (
    <div style={{ display: "flex", gap: 12, alignItems: "center", flexWrap: "wrap" }}>
      <button
        onClick={onToggle}
        style={{
          padding: "8px 16px",
          borderRadius: 6,
          border: "1px solid #3a4160",
          background: running ? "#262c40" : "#d97757",
          color: running ? "#8f97b3" : "#12141c",
          fontWeight: 600,
          cursor: "pointer",
        }}
      >
        {running ? "Ferma" : "Avvia"}
      </button>

      {hasData && !running && (
        <button
          onClick={onDownload}
          style={{
            padding: "8px 16px",
            borderRadius: 6,
            border: "1px solid #3a4160",
            background: "transparent",
            color: "#e8e8f0",
            cursor: "pointer",
          }}
        >
          Scarica CSV
        </button>
      )}
    </div>
  );
}

/** Tabella con le ultime 15 finestre di due secondi: bot ricevuti, latenza, jitter e larghezza di banda. */
export function ResultsTable({ rows }: { rows: WindowRow[] }) {
  const cell = { padding: "4px 12px" };
  return (
    <div style={{ overflowX: "auto" }}>
      <table style={{ borderCollapse: "collapse", fontSize: 13 }}>
        <thead>
          <tr style={{ textAlign: "left", color: "#8f97b3" }}>
            <th style={cell}>Secondo</th>
            <th style={cell}>Bot ricevuti</th>
            <th style={cell}>Latenza end-to-end (ms)</th>
            <th style={cell}>Jitter (ms)</th>
            <th style={cell}>Larghezza di banda (KiB/s)</th>
          </tr>
        </thead>
        <tbody>
          {rows.slice(-15).map((r, i) => (
            <tr key={i}>
              <td style={cell}>{r.second}</td>
              <td style={cell}>{r.players}</td>
              <td style={cell}>{r.e2eMs ?? "–"}</td>
              <td style={cell}>{r.jitterMs ?? "–"}</td>
              <td style={cell}>{r.bandwidthKiBps}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

// --------------------------------------------------------------------------------------------
// Pagina di prova
// --------------------------------------------------------------------------------------------
//
// Pagina di prova comune ai tre modelli.
//
// Le pagine di A, B e C fanno le stesse cose: disegnano la mappa con il client simulato sulla
// sua orbita e i bot ricevuti, registrano i messaggi, mostrano la tabella e scaricano il CSV.
// Cambia solo il modo di collegarsi e di leggere i messaggi, che sta nell'oggetto BenchModel.

/**
 * I bot disegnati sulla mappa, uno per id, con la stessa regola nei tre modelli.
 *
 * Un bot resta nell'ultima posizione ricevuta finché non ne arriva una nuova: se un messaggio
 * non lo contiene (per esempio con to_send, quando dal bot non è arrivato niente di nuovo) resta
 * fermo dove era, senza scadenza. Si disegnano solo i bot la cui ultima posizione è entro il
 * raggio del client simulato; il controllo si rifà a ogni fotogramma, perché anche il client
 * si muove. Un bot uscito dal gioco si toglie del tutto (remove): in A e B quando arriva la sua
 * voce di rimozione, in C quando il relay ritira il suo annuncio. In C si toglie anche un bot
 * che lascia le celle osservate.
 */
export interface Dots {
  /** Aggiorna l'ultima posizione dei bot contenuti in un messaggio. */
  place: (positions: PositionUpdate[]) => void;
  /** Dimentica il bot `id` e lo toglie dalla mappa. */
  remove: (id: string) => void;
  /** Ridisegna i bot entro il raggio (si chiama a ogni fotogramma). */
  refresh: () => void;
}

/** Quello che la pagina mette a disposizione del modello mentre la prova è in corso. */
export interface BenchContext {
  /** Posizione attuale del client simulato sulla sua orbita. */
  viewer: () => { x: number; y: number };
  /** Registratore delle misure della prova. */
  recorder: Recorder;
  /** Bot disegnati sulla mappa. */
  dots: Dots;
  /** Vero finché la prova è in corso: dopo, i messaggi in arrivo vanno ignorati. */
  active: () => boolean;
  /** Da chiamare a ogni messaggio valido, prima di registrarlo: al primo lo stato diventa "connesso". */
  received: () => void;
  /** Da chiamare se la connessione non riesce; con un errore lo scrive anche nella console. */
  failed: (err?: unknown) => void;
}

/** Quello che il modello restituisce quando avvia la prova. */
export interface BenchConnection {
  /** Chiude la connessione e ferma i timer del modello. */
  stop: () => void;
}

/** La parte di una pagina di prova che cambia da un modello all'altro. */
export interface BenchModel {
  /** Spiegazione mostrata sopra i pulsanti. */
  description: ReactNode;
  /** Inizio del nome del CSV: bench_ws, bench_aoi_moq o bench_cellsub. */
  filePrefix: string;
  /** Testi della riga di stato sotto la mappa. */
  texts: { connecting: string; connected: (players: number) => string; error: string };
  /** Si collega e comincia a ricevere i messaggi. */
  start: (ctx: BenchContext) => BenchConnection;
}

type Status = "connecting" | "connected" | "error";

// Crea l'insieme dei bot disegnati: ogni bot è un quadratino azzurro di 3 pixel. `viewer` dà
// la posizione attuale del client simulato, per disegnare solo i bot entro il raggio.
function makeDots(k: KAPLAYCtx, viewer: () => { x: number; y: number }): Dots {
  // Ultima posizione ricevuta di ogni bot e quadratini dei bot disegnati adesso.
  const known = new Map<string, { x: number; y: number }>();
  const drawn = new Map<string, GameObj<PosComp>>();

  // Toglie il quadratino del bot, se c'è.
  function hide(id: string) {
    drawn.get(id)?.destroy();
    drawn.delete(id);
  }

  return {
    place(positions) {
      for (const p of positions) known.set(p.id, { x: p.x, y: p.y });
    },
    remove(id) {
      known.delete(id);
      hide(id);
    },
    // Ogni bot con l'ultima posizione entro il raggio si disegna lì (creando il quadratino la
    // prima volta), gli altri si nascondono ma restano in memoria.
    refresh() {
      const v = viewer();
      for (const [id, p] of known) {
        if (Math.hypot(p.x - v.x, p.y - v.y) > VIEW_RADIUS) {
          hide(id);
          continue;
        }
        const dot = drawn.get(id);
        if (dot) {
          dot.pos.x = p.x;
          dot.pos.y = p.y;
        } else {
          drawn.set(id, k.add([k.rect(3, 3), k.pos(p.x, p.y), k.anchor("center"), k.color(120, 170, 220)]));
        }
      }
    },
  };
}

/**
 * Pagina di prova di un modello. Con "Avvia" disegna la mappa, avvia il modello e registra i
 * messaggi; si ferma da sola dopo RUN_MS dall'avvio. A prova finita compare
 * "Scarica CSV".
 */
export function BenchPage({ model }: { model: BenchModel }) {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const recorderRef = useRef<Recorder | null>(null);
  const [running, setRunning] = useState(false);
  const [rows, setRows] = useState<WindowRow[]>([]);
  const [playerCount, setPlayerCount] = useState(0);
  const [status, setStatus] = useState<Status>("connecting");

  // Tutta la prova vive dentro questo effetto: parte quando running diventa vero e la
  // funzione restituita in fondo chiude tutto quando running torna falso.
  useEffect(() => {
    if (!running || !canvasRef.current) return;

    syncWallClock();
    let isSubscribed = true;
    let connected = false;
    let transportFailed = false;
    // La prova comincia con il primo dato ricevuto: è il registratore a scrivere la riga
    // "start" quando arriva il primo messaggio, e da lì si contano warm-up e misura.
    const recorder = makeRecorder(RUN_MS);
    recorderRef.current = recorder;

    const k = kaplay({
      canvas: canvasRef.current,
      width: WORLD_W,
      height: WORLD_H,
      background: "#1c2333",
      global: false,
      crisp: true,
    });

    // Il client simulato (cerchio arancione) e il suo raggio di 140 (cerchio grigio).
    const viewer = () => observerPosition(scenarioTime(wallNow()));
    const start = viewer();
    const observer = k.add([k.circle(10), k.pos(start.x, start.y), k.anchor("center"), k.color(217, 119, 87)]);
    const view = k.add([
      k.circle(VIEW_RADIUS),
      k.pos(start.x, start.y),
      k.anchor("center"),
      k.outline(1, k.rgb(120, 130, 160)),
      k.opacity(0.4),
    ]);

    const dots = makeDots(k, viewer);

    setStatus("connecting");
    const connection = model.start({
      viewer,
      recorder,
      dots,
      active: () => isSubscribed,
      received: () => {
        if (connected) return;
        connected = true;
        setStatus("connected");
      },
      failed: (err) => {
        transportFailed = true;
        if (err !== undefined) console.error("Errore di sottoscrizione client:", err);
        setStatus("error");
      },
    });

    // A ogni fotogramma: client sulla sua orbita, bot da disegnare, tabella e fine della prova.
    const cancelUpdate = k.onUpdate(() => {
      const v = viewer();
      observer.pos.x = v.x;
      observer.pos.y = v.y;
      view.pos.x = v.x;
      view.pos.y = v.y;
      dots.refresh();
      const now = wallNow();
      const row = recorder.takeWindow(now);
      if (row && isSubscribed) {
        setRows((prev) => [...prev, row]);
        setPlayerCount(row.players);
      }
      if (recorder.elapsed(now) >= RUN_MS && isSubscribed) {
        // Dopo una connessione caduta la riga "end" non si scrive: la prova risulta interrotta.
        if (!transportFailed) recorder.finish(now);
        setRunning(false);
      }
    });

    return () => {
      isSubscribed = false;
      connection.stop();
      cancelUpdate.cancel();
      k.quit();
    };
  }, [running, model]);

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
      <div style={{ fontSize: 13, color: "#b7bcd6" }}>{model.description}</div>

      <BenchButtons
        running={running}
        hasData={recorderRef.current !== null}
        onToggle={() => {
          if (!running) setRows([]);
          setRunning((r) => !r);
        }}
        onDownload={() => recorderRef.current && downloadCsv(recorderRef.current.csv(), model.filePrefix)}
      />

      {running && (
        <canvas ref={canvasRef} style={{ borderRadius: 8, display: "block", width: "min(100%, 640px)", height: "auto" }} />
      )}

      <div style={{ fontSize: 13, color: status === "error" ? "#e8677a" : "#8f97b3" }}>
        {!running && "Ferma. Premi Avvia."}
        {running && status === "connecting" && model.texts.connecting}
        {running && status === "connected" && model.texts.connected(playerCount)}
        {running && status === "error" && model.texts.error}
      </div>

      {rows.length > 0 && <ResultsTable rows={rows} />}
    </div>
  );
}
