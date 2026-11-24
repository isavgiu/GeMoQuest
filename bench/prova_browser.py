"""Una prova nel browser: python3 bench/prova_browser.py <a|b|c> <N> <esecuzione> <cartella> [variante]

Apre Chrome con Playwright sulla pagina locale dell'interfaccia, sceglie la scheda del
modello, preme "Avvia" e aspetta la fine della prova (warm-up più misura). Poi scarica il CSV
prodotto dalla pagina e lo salva nella cartella con un nome che contiene modello, variante,
N ed esecuzione. Accanto al CSV salva la CPU usata dal browser durante la prova.

Il server della prova (variante compresa) lo avvia campagna.sh prima di lanciare questo
script. Alla fine stampa "OK <nome del file> ..." oppure "ERRORE ..."; in caso di errore
salva in <cartella>/../falliti uno screenshot della pagina e gli ultimi messaggi della console.
"""

import csv
import os
import shlex
import sys
import threading
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

# Nomi dei pulsanti delle schede, uguali a quelli di client/src/main.tsx.
TABS = {"a": "A: WebSocket", "b": "B: MoQ (server AoI)", "c": "C: MoQ (quadrati)"}
# Inizio del nome del CSV scaricato dalla pagina di ogni modello.
PREFIX = {"a": "bench_ws", "b": "bench_aoi_moq", "c": "bench_cellsub"}
# Varianti di ogni modello (vedi banco.sh): la prima e' quella predefinita.
VARIANTS = {"a": ("to_send", "griglia"), "b": ("to_send", "griglia"), "c": ("quadrati", "esagoni")}
# Durata della prova; la pagina la legge dall'indirizzo, insieme alla macchina dei server.
WARMUP_S = int(os.environ.get("WARMUP_S", "30"))
MISURA_S = int(os.environ.get("MISURA_S", "120"))
URL = os.environ.get("URL_INTERFACCIA", "http://localhost:5173/") + f"?warmup={WARMUP_S}&misura={MISURA_S}&server={os.environ['MOQ_HOST']}"
CHROME = os.environ.get("CHROME", "/usr/bin/google-chrome")
# Tempo massimo di attesa del pulsante "Scarica CSV": la durata della prova più 3 minuti.
TIMEOUT_S = float(os.environ.get("TIMEOUT_PROVA", str(WARMUP_S + MISURA_S + 180)))
# Tick al secondo del sistema, l'unità dei tempi di CPU in /proc.
TICKS = os.sysconf("SC_CLK_TCK")
# Impostazioni facoltative: browser senza finestra, opzioni in più per Chrome e uno script
# da eseguire nella pagina prima di quello dell'interfaccia.
HEADLESS = os.environ.get("HEADLESS", "0") == "1"
EXTRA_ARGS = shlex.split(os.environ.get("CHROME_ARGS", ""))
INIT_SCRIPT = os.environ.get("PROVA_INIT", "")
# Opzioni di Chrome. La grafica è disegnata dalla CPU (SwiftShader), così la prova non
# dipende dalla scheda video. I timer della pagina non vengono rallentati anche se la finestra
# non è in primo piano. L'ultima opzione attiva una funzione di WebTransport usata da MoQ.
ARGS = [
    "--use-gl=angle",
    "--use-angle=swiftshader",
    "--enable-unsafe-swiftshader",
    "--disable-background-timer-throttling",
    "--disable-renderer-backgrounding",
    "--disable-backgrounding-occluded-windows",
    "--window-size=1280,1000",
    "--no-first-run",
    "--no-default-browser-check",
    "--enable-blink-features=WebTransportApplicationProtocol",
]


class ClientCpu:
    """Campionatore della CPU e della memoria usate dal browser, una volta al secondo in un
    thread a parte."""

    def __init__(self):
        # Campioni (istante in ms, secondi di CPU usati dall'inizio, MiB di memoria), ultimo
        # valore di CPU letto per ogni processo di Chrome e processi di Chrome vivi all'ultima
        # lettura.
        self.samples = []
        self.last = {}
        self.alive = []
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def browser_cpu(self):
        """Secondi di CPU usati finora da tutti i processi di Chrome avviati da questo script.

        Chrome usa molti processi (pagina, grafica, rete...). Si leggono tutti i processi da
        /proc e si tengono quelli con "chrom" nel nome che discendono da questo script. Un
        processo già chiuso non compare più, per cui di ogni processo si ricorda l'ultimo
        valore letto: così il totale non torna indietro.
        """
        parents = {}
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                with open(f"/proc/{entry}/stat") as f:
                    text = f.read()
            except OSError:
                continue
            # Il nome sta tra parentesi e può contenere spazi: i campi si contano dopo la ")".
            # fields[1] è il processo padre, fields[11] e fields[12] la CPU in utente e sistema.
            name = text[text.index("(") + 1 : text.rindex(")")]
            fields = text[text.rindex(")") + 2 :].split()
            parents[int(entry)] = (int(fields[1]), name, (int(fields[11]) + int(fields[12])) / TICKS)
        own = os.getpid()
        self.alive = []
        for pid, (ppid, name, cpu) in parents.items():
            # Si risale di padre in padre finché si arriva a questo script o non si può più salire.
            ancestor = ppid
            while ancestor in parents and ancestor != own:
                ancestor = parents[ancestor][0]
            if ancestor == own and "chrom" in name:
                self.last[pid] = cpu
                self.alive.append(pid)
        return sum(self.last.values())

    def browser_memory(self):
        """MiB di memoria usati in questo momento dai processi di Chrome trovati da browser_cpu.

        Si somma la memoria proporzionale (Pss di /proc/<pid>/smaps_rollup), che divide le
        pagine condivise tra i processi che le usano: con la memoria residente le librerie
        comuni ai processi di Chrome si conterebbero più volte. Se smaps_rollup non si legge,
        per quel processo si usa la memoria residente (VmRSS di /proc/<pid>/status).
        """
        total_kib = 0
        for pid in self.alive:
            for path, field in ((f"/proc/{pid}/smaps_rollup", "Pss:"), (f"/proc/{pid}/status", "VmRSS:")):
                try:
                    with open(path) as f:
                        value = next((line.split()[1] for line in f if line.startswith(field)), None)
                except OSError:
                    continue
                if value is not None:
                    total_kib += int(value)
                    break
        return total_kib / 1024

    def run(self):
        """Ciclo del thread: un campione al secondo finché non arriva lo stop."""
        while not self.stop.is_set():
            when, cpu = int(time.time() * 1000), self.browser_cpu()
            self.samples.append((when, cpu, self.browser_memory()))
            self.stop.wait(1)

    def save(self, path):
        """Ferma il campionatore e scrive i campioni nel file CSV (lato, istante, secondi di CPU,
        core della macchina, MiB di memoria).

        campagna.sh aggiunge poi allo stesso file i campioni del server, con lato "server" e i
        core della macchina dei server.
        """
        self.stop.set()
        self.thread.join()
        with open(path, "w") as f:
            f.write("lato,istante_ms,cpu_s,core,ram_mb\n")
            cores = os.cpu_count() or 1
            for when, cpu, ram in self.samples:
                f.write(f"client,{when},{cpu:.2f},{cores},{ram:.1f}\n")


def first_line(err):
    """Prima riga del messaggio di un errore, o il tipo dell'errore se il messaggio è vuoto."""
    text = str(err).strip()
    return text.splitlines()[0] if text else type(err).__name__


def file_stem(model, variant, suggested):
    """Nome del CSV senza estensione, a partire da quello proposto dalla pagina."""
    # La pagina non sa quale variante gira sul server: la aggiungo io al nome del file,
    # subito dopo il prefisso del modello (bench_ws_2026-... diventa bench_ws_to_send_2026-...).
    # C con i quadrati tiene il nome di sempre, come nelle campagne già fatte.
    stem = suggested.removesuffix(".csv")
    prefix = PREFIX[model] + "_"
    if variant != "quadrati" and stem.startswith(prefix) and not stem.startswith(prefix + variant + "_"):
        stem = prefix + variant + "_" + stem[len(prefix) :]
    return stem


def main():
    """Esegue la prova e restituisce il codice di uscita: 0 riuscita, 1 argomenti sbagliati, 2 errore."""
    if len(sys.argv) not in (5, 6) or sys.argv[1] not in TABS or not sys.argv[2].isdigit() or not sys.argv[3].isdigit():
        print("Uso: python3 bench/prova_browser.py <a|b|c> <N> <esecuzione> <cartella> [variante]")
        return 1
    model, n, run, folder = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), Path(sys.argv[4])
    variant = sys.argv[5] if len(sys.argv) == 6 else VARIANTS[model][0]
    if variant not in VARIANTS[model]:
        print(f"Variante non valida per il modello {model}: {variant}")
        return 1
    folder.mkdir(parents=True, exist_ok=True)
    # Errori e avvisi della console della pagina, utili se la prova fallisce.
    messages = []
    started = time.time()
    page = None
    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=CHROME, headless=HEADLESS, args=ARGS + EXTRA_ARGS)
        cpu = ClientCpu()
        cpu.thread.start()
        try:
            context = browser.new_context(accept_downloads=True, viewport={"width": 1280, "height": 1000})
            if INIT_SCRIPT:
                context.add_init_script(path=INIT_SCRIPT)
            page = context.new_page()
            page.on("console", lambda m: messages.append(f"[{m.type}] {m.text}") if m.type in ("error", "warning") else None)
            page.on("pageerror", lambda e: messages.append(f"[pageerror] {e}"))
            # Scheda del modello, poi "Avvia". Il pulsante "Scarica CSV" compare a prova finita.
            page.goto(URL, wait_until="load", timeout=30000)
            page.get_by_role("button", name="C: MoQ (esagoni)" if model == "c" and variant == "esagoni" else TABS[model], exact=True).click()
            page.get_by_role("button", name="Avvia", exact=True).click()
            button = page.get_by_role("button", name="Scarica CSV", exact=True)
            button.wait_for(state="visible", timeout=TIMEOUT_S * 1000)
            with page.expect_download(timeout=30000) as info:
                button.click()
            download = info.value
            stem = file_stem(model, variant, download.suggested_filename)
            target = folder / f"{stem}_N{n}_run{run}.csv"
            # Il file si salva prima con un altro nome e si rinomina solo quando è completo e
            # contiene dati: così un CSV con il nome finale è sempre una prova valida.
            partial = folder / f"{stem}_N{n}_run{run}.parziale"
            download.save_as(partial)
            with open(partial, encoding="utf-8", newline="") as f:
                recorded = list(csv.DictReader(f))
            rows = len(recorded)
            starts = [float(r["arrival_ms"]) for r in recorded if r.get("event") == "start"]
            ends = [float(r["arrival_ms"]) for r in recorded if r.get("event") == "end"]
            if not starts or not ends or max(ends) < min(starts) + (WARMUP_S + MISURA_S) * 1000 - 1:
                partial.unlink()
                raise RuntimeError("CSV senza marker di completamento della durata richiesta")
            partial.rename(target)
            cpu.save(folder / f"cpu_{target.name}")
            print(f"OK {target.name} righe={rows} durata={time.time() - started:.0f}s", flush=True)
            return 0
        except Exception as err:
            # Per capire cosa è andato storto restano uno screenshot della pagina e il log.
            failed = folder.parent / "falliti"
            failed.mkdir(parents=True, exist_ok=True)
            tag = f"{model}_{variant}_N{n}_run{run}_{time.strftime('%Y%m%d-%H%M%S')}"
            if page is not None:
                try:
                    page.screenshot(path=str(failed / f"{tag}.png"))
                except Exception:
                    pass
            (failed / f"{tag}.log").write_text(f"{err}\n\n" + "\n".join(messages[-300:]) + "\n", encoding="utf-8")
            print(f"ERRORE {first_line(err)} (dettagli in falliti/{tag}.log)", flush=True)
            return 2
        finally:
            cpu.stop.set()
            browser.close()


if __name__ == "__main__":
    sys.exit(main())
