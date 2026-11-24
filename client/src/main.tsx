// Punto di ingresso dell'interfaccia web: le cinque schede (gioco, A, B e le due varianti di C) e la riga
// in fondo con il relay o il server in uso. React disegna tutto dentro <div id="root"> di
// index.html, dove c'è anche lo stile della pagina.
//
// I nomi delle schede ("A: WebSocket", ...) li usa prova_browser.py per scegliere il modello:
// se si cambiano qui vanno cambiati anche lì.

import { Fragment, useState, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { GameCanvas } from "./features/game/game";
import { BenchPage } from "./features/benchmark/bench";
import { modelA, modelB, modelC, modelCHex } from "./features/benchmark/models";
import { SERVER_HOST } from "./network/relay";

/** Una scheda: nome sul pulsante, contenuto e testi della riga in fondo. */
interface Page {
  id: string;
  tab: string;
  content: () => ReactNode;
  footerStatus: string;
  footerText: string;
}

// Le schede in ordine. Le tre pagine di prova sono la stessa pagina con un modello diverso.
const PAGES: Page[] = [
  {
    id: "game",
    tab: "Gioco",
    content: () => <GameCanvas />,
    footerStatus: `MoQ: relay del gioco (${SERVER_HOST})`,
    footerText:
      "Raccogli le gemme evitando le guardie. La torcia mostra le gemme e le altre giocatrici vicine: per giocare in più persone apri il gioco in altri browser o su altri computer.",
  },
  {
    id: "netbenchws",
    tab: "A: WebSocket",
    content: () => <BenchPage model={modelA} />,
    footerStatus: `WebSocket: wss://${SERVER_HOST}:80`,
    footerText: "Modello A: WebSocket, il server calcola l'AoI. Richiede sulla VM il server WebSocket e gen a N.",
  },
  {
    id: "netbenchaoimoq",
    tab: "B: MoQ (server AoI)",
    content: () => <BenchPage model={modelB} />,
    footerStatus: `MoQ: relay di prova (${SERVER_HOST}:4443)`,
    footerText: "Modello B: MoQ, il server (modulo AoI nel relay) calcola l'AoI. Richiede sulla VM il relay B e gen b N.",
  },
  {
    id: "netbenchcellsub",
    tab: "C: MoQ (quadrati)",
    content: () => <BenchPage model={modelC} />,
    footerStatus: `MoQ: relay di prova (${SERVER_HOST}:4443)`,
    footerText: "Modello C: MoQ ad aree, relay non modificato. Richiede sulla VM il relay C e gen c N.",
  },
  {
    id: "netbenchcellsubhex",
    tab: "C: MoQ (esagoni)",
    content: () => <BenchPage model={modelCHex} />,
    footerStatus: `MoQ: relay di prova (${SERVER_HOST}:4443)`,
    footerText:
      "Modello C, variante esagoni: celle esagonali intersecate dal raggio. Richiede sulla VM il relay C e gen c N con VARIANTE=esagoni.",
  },
];

// Schede in alto, contenuto della scheda aperta e riga in fondo.
function App() {
  const [view, setView] = useState(PAGES[0].id);
  const page = PAGES.find((p) => p.id === view) ?? PAGES[0];

  return (
    <div className="page">
      <header className="page__header">
        <div className="page__tabs">
          {PAGES.map((p) => (
            <button key={p.id} className={view === p.id ? "tab tab--active" : "tab"} onClick={() => setView(p.id)}>
              {p.tab}
            </button>
          ))}
        </div>
      </header>

      {/* La chiave fa ripartire da zero la pagina quando si cambia scheda: senza, React
          riuserebbe la stessa BenchPage passando da A a B e la prova in corso resterebbe aperta. */}
      <Fragment key={page.id}>{page.content()}</Fragment>

      <footer className="page__footer">
        <span className="status status--connected">● {page.footerStatus}</span>
        <span>{page.footerText}</span>
      </footer>
    </div>
  );
}

createRoot(document.getElementById("root")!).render(<App />);
