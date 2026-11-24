"""Analisi delle prove: python3 bench/analizza_misure.py <cartella dei CSV> <cartella di uscita> [misura_s] [warmup_s]

Legge i CSV salvati dalle prove (bench_*.csv o .csv.gz, anche nelle sottocartelle). Ogni CSV
è una prova di un modello (A, B o C) in una variante con un certo N. Di ogni prova calcola le
metriche nella finestra di misura, cioè i misura_s secondi dopo i primi warmup_s:
- latenza end-to-end: arrivo al client meno istante di invio del bot, per le sole posizioni nuove;
- jitter: deviazione standard della latenza;
- larghezza di banda dal server al client e dal client al server (KiB/s);
- messaggi al secondo ricevuti dal client;
- latenza senza l'attesa del tick e le sue due parti, cioè il tragitto dal bot al server e
  quello dal server al client (in A e B, dal registro dei tick; in C non c'è il tick e la
  latenza senza attesa è quella end-to-end);
- 99° percentile della latenza e CPU del client e del server (in % di tutta la macchina,
  cioè divisa per i suoi core: 100% vuol dire la macchina occupata per intero);
- memoria del client e del server (MiB).

Le prove con la stessa configurazione (modello, variante, N) si combinano: per ogni metrica
la media delle esecuzioni con l'intervallo di confidenza al 95% (t di Student). Nella
cartella di uscita scrive:
- riepilogo.csv: una riga per configurazione;
- esecuzioni.csv: una riga per prova;
- finestre.csv: i valori secondo per secondo dei grafici nel tempo;
- scartati.csv: le prove scartate e il motivo.
Nella cartella plot del progetto (o in quella indicata da PLOTS_DIR) scrive i grafici in PDF e
PNG: le metriche al variare di N (A e B con to_send, C con le celle quadrate), le stesse nel
tempo per ogni N (cartella nel_tempo) e, se ci sono, i confronti tra le varianti di ogni
modello: raggio e griglia in A e B, celle quadrate ed esagonali in C (cartelle varianti e
nel_tempo/varianti).

Se trova registro.csv della campagna, corregge le latenze con lo scarto tra gli orologi di
client e server misurato direttamente prima e dopo ogni prova, oppure, nei registri delle
campagne precedenti che non hanno questa misura, con gli scarti da NTP annotati per ogni prova.

Oltre alle prove incomplete, si scartano tre tipi di prove anomale, nell'ordine:
- latenza end-to-end media fuori da [Q1 - 3 IQR, Q3 + 3 IQR] della configurazione;
- scarto tra gli orologi cambiato di oltre SALTO_OROLOGIO_MS fra prima e dopo la prova, perché
  la correzione con la media delle due misure non è più affidabile;
- latenza senza attesa lontana più di DISTANZA_MEDIANA_MS dalla mediana delle prove rimaste
  della stessa configurazione, cioè più dell'errore della correzione degli orologi.

Il registro dei tick di una prova di A o B (tick_<nome del CSV>.gz, accanto al CSV) ha una riga
per ogni voce mandata dal server: istante di invio dello snapshot, id e istante t della
posizione e istante in cui il server l'ha ricevuta (vedi TickLog in server/src/aoi.rs). Le
prove senza registro, come quelle delle campagne precedenti, non hanno le latenze senza attesa.
"""

import csv
import glob
import gzip
import hashlib
import io
import math
import os
import re
import sys

import matplotlib

# Backend senza finestra: i grafici si salvano solo su file, anche su una macchina senza schermo.
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, MultipleLocator
from scipy import stats

# Secondi di warm-up da scartare all'inizio di ogni prova e durata della misura (si possono
# cambiare dalla riga di comando), ampiezza delle finestre dei grafici nel tempo e buco
# massimo senza dati ricevuti prima di scartare la prova.
SKIP_S = 30
MEASURE_S = 120
WINDOW_S = 1
GAP_S = 2
# Core delle due macchine del testbed (client 8 vCPU, server 4 vCPU), usati per i file di CPU
# senza colonna core, scritti prima che la campagna la registrasse.
TESTBED_CORES = {"client": 8, "server": 4}
# Mappa e orbita del client simulato, come in client/src/features/benchmark/bench.tsx: il client gira su un
# cerchio di raggio 300 intorno al centro della mappa e fa un giro ogni 60 s.
WORLD = 1000.0
ORBIT = 300.0
PERIOD_S = 60.0
# Raggio di interesse. In A e B con to_send una posizione ricevuta più lontana di raggio più
# tolleranza vuol dire che il filtro del server non ha funzionato. La tolleranza tiene conto
# del fatto che client e bot si muovono tra il calcolo del server e l'arrivo al client. In C e
# nella variante griglia di A e B arrivano anche i bot delle celle vicine fuori dal raggio, per
# cui lì il controllo non si fa.
VIEW_RADIUS = 140.0
RADIUS_TOLERANCE = 20.0
# Soglie per scartare le prove con gli orologi instabili e quelle con la latenza senza attesa
# lontana dalle altre della stessa configurazione (ms).
SALTO_OROLOGIO_MS = 0.5
DISTANZA_MEDIANA_MS = 0.5
# Versione dei file di cache: va cambiata quando cambia il modo di calcolare le metriche,
# così i risultati vecchi salvati in cache non vengono più usati.
CACHE_VERSION = "v15"

# Modello che corrisponde al nome del CSV, nome nella legenda, colore, simbolo e livello di
# disegno (A sopra B, B sopra C).
MODEL = {"ws": "A", "aoi_moq": "B", "cellsub": "C"}
NAME = {"A": "A · WebSocket + server", "B": "B · MoQ + server", "C": "C · MoQ ad aree"}
COLOR = {"A": "#2a78d6", "B": "#eb6834", "C": "#1baf7a"}
MARKER = {"A": "o", "B": "s", "C": "^"}
LAYER = {"A": 5, "B": 4, "C": 3}
# Varianti di ogni modello: A e B to_send (vicini nel raggio) e griglia (celle esagonali), C celle
# quadrate ed esagonali. Il nome del CSV contiene la variante subito dopo il modello
# (bench_ws_to_send_..., bench_ws_griglia_..., bench_cellsub_esagoni_...); C con i quadrati
# non ha la variante nel nome (bench_cellsub_...). I file di A e B senza variante sono di una
# versione del server che non c'è più e si ignorano. La prima variante di ogni modello è
# quella dei grafici principali e resta nel colore del modello; le altre hanno colore, simbolo
# e tratto propri.
VARIANTS = ("to_send", "griglia", "quadrati", "esagoni")
MODEL_VARIANTS = {"A": ("to_send", "griglia"), "B": ("to_send", "griglia"), "C": ("quadrati", "esagoni")}
VARIANT_NAME = {"to_send": "raggio (to_send)", "griglia": "celle esagonali (griglia)", "quadrati": "celle quadrate", "esagoni": "celle esagonali"}
VARIANT_STYLE = {("A", "griglia"): ("#6b3fa0", "o", "-"), ("B", "griglia"): ("#8c3b0e", "s", "-"), ("C", "esagoni"): ("#c43a7a", "v", ":")}
# Colori del testo e della griglia dei grafici.
INK, INK2, GRID = "#2b2b29", "#5f5e58", "#e6e5de"

# Metriche calcolate da molti campioni per prova, con titolo del grafico.
METRICS = [
    ("e2e_ms", "Latenza end-to-end"),
    ("jitter_ms", "Jitter"),
    ("bandwidth_kib_s", "Larghezza di banda server → client"),
    ("upload_kib_s", "Larghezza di banda client → server"),
    ("messages_s", "Messaggi al client"),
    ("senza_attesa_ms", "Latenza senza l'attesa del tick"),
    ("server_client_ms", "Latenza dal server al client"),
    ("bot_server_ms", "Latenza dal bot al server"),
]
# Metriche con un solo valore per prova.
SCALARS = [
    ("e2e_p99_ms", "Latenza end-to-end, 99° percentile"),
    ("cpu_client_pct", "CPU del client"),
    ("cpu_server_pct", "CPU lato server"),
    ("ram_client_mb", "Memoria del client"),
    ("ram_server_mb", "Memoria lato server"),
]
# Metriche che hanno anche i grafici nel tempo.
TIME_METRICS = ("e2e_ms", "jitter_ms", "bandwidth_kib_s")
UNIT = {
    "e2e_ms": "ms",
    "jitter_ms": "ms",
    "bandwidth_kib_s": "KiB/s",
    "upload_kib_s": "KiB/s",
    "messages_s": "msg/s",
    "e2e_p99_ms": "ms",
    "cpu_client_pct": "%",
    "cpu_server_pct": "%",
    "senza_attesa_ms": "ms",
    "server_client_ms": "ms",
    "bot_server_ms": "ms",
    "ram_client_mb": "MiB",
    "ram_server_mb": "MiB",
}
# Serie di campioni salvate nella cache (il jitter si ricava dalla latenza).
STORED = ("e2e_ms", "bandwidth_kib_s", "upload_kib_s", "messages_s", "senza_attesa_ms", "server_client_ms", "bot_server_ms")
# Latenze calcolate con l'ora di arrivo sul client e un istante dell'host: vanno corrette con lo
# scarto tra gli orologi. Il tragitto dal bot al server usa due istanti dell'host e non si corregge.
CLIENT_CLOCK = ("e2e_ms", "senza_attesa_ms", "server_client_ms")
# Metriche con l'asse verticale logaritmico: i messaggi di C sono molti più di quelli di A e B.
LOG_SCALE = ("messages_s",)


def number(value):
    """Valore numerico di una cella del CSV, o None se la cella è vuota."""
    value = (value or "").strip()
    return float(value) if value else None


def observer(arrival_ms):
    """Posizione del client simulato all'istante arrival_ms (ora in millisecondi)."""
    angle = 2 * math.pi * ((arrival_ms / 1000.0) % PERIOD_S) / PERIOD_S
    return WORLD / 2 + ORBIT * math.cos(angle), WORLD / 2 + ORBIT * math.sin(angle)


def read_bytes(path):
    """Contenuto di un file, decompresso se è un .gz."""
    if path.endswith(".gz"):
        with gzip.open(path, "rb") as f:
            return f.read()
    with open(path, "rb") as f:
        return f.read()


def snapshot_key(row, model):
    """Snapshot a cui appartiene una riga del CSV.

    In A ogni snapshot è un solo messaggio. In B uno snapshot grande è diviso in più
    datagrammi con lo stesso numero di gruppo (il tick): per contare gli snapshot si usa il
    gruppo. In C ogni messaggio è il datagramma di un bot.
    """
    group = (row.get("group") or "").strip()
    return int(group) if model == "B" and group else int(row["message"])


def tick_log_path(path):
    """Percorso del registro dei tick di una prova (tick_<nome del CSV>.gz), None se non c'è."""
    name = os.path.basename(path).removesuffix(".gz")
    candidate = os.path.join(os.path.dirname(path), f"tick_{name}.gz")
    return candidate if os.path.exists(candidate) else None


def read_tick_log(path):
    """Dal registro dei tick, per ogni posizione mandata (id, t) l'istante di invio dello
    snapshot e quello di ricezione nel server. Una posizione mandata più volte (un bot che torna
    vicino senza una posizione nuova) vale per il primo invio, l'unico che il client conta."""
    sent = {}
    for row in csv.DictReader(io.StringIO(read_bytes(path).decode("utf-8"), newline="")):
        try:
            key = (row["id"], float(row["t_ms"]))
            value = (float(row["invio_ms"]), float(row["ricezione_ms"]))
        except (KeyError, TypeError, ValueError):
            continue
        if key not in sent or value[0] < sent[key][0]:
            sent[key] = value
    return sent


def samples_of(path, model, variant, n):
    """Campioni di una prova nella finestra di misura.

    Il CSV ha una riga per ogni posizione ricevuta (arrival_ms, message, message_bytes, id,
    x, y, t_ms, group, event). Un messaggio senza posizioni (gli snapshot vuoti del formato
    precedente) ha una riga con id vuoto, così il suo arrivo e la sua dimensione si contano lo
    stesso. Le righe con message negativo non sono messaggi ricevuti: -1 ("sent") è un
    messaggio mandato dal client, -2 ("start") e -3 ("end") segnano l'inizio e la fine
    regolare della prova. I CSV del formato precedente non hanno la colonna event né le righe
    start ed end: lì la prova comincia al primo messaggio ricevuto.

    In A e B, con il registro dei tick, ogni posizione contata si cerca nel registro con il suo
    id e il suo istante t: la latenza senza attesa è la latenza end-to-end meno il tempo passato
    nel server (invio meno ricezione), cioè il tragitto dal bot al server (ricezione meno t)
    più quello dal server al client (arrivo meno invio). In C la latenza senza attesa è quella
    end-to-end.

    Restituisce (dati, None), oppure (None, motivo) se la prova va scartata. I dati sono le
    serie (secondo della misura, valore) delle metriche, il numero di posizioni controllate e
    di quelle fuori dal raggio, e l'inizio e la fine della misura in millisecondi.
    """
    rows = list(csv.DictReader(io.StringIO(read_bytes(path).decode("utf-8"), newline="")))
    if not rows or "arrival_ms" not in rows[0]:
        return None, "formato precedente o file vuoto"
    events = [r for r in rows if r.get("event") in ("start", "end")]
    sent = [(float(r["arrival_ms"]), int(r["message_bytes"])) for r in rows
            if r.get("event", "") in ("", "sent") and int(r["message"]) < 0]
    rows = [r for r in rows if r.get("event", "") in ("", "data") and int(r["message"]) >= 0]
    starts_at = [float(r["arrival_ms"]) for r in events if r["event"] == "start"]
    ends_at = [float(r["arrival_ms"]) for r in events if r["event"] == "end"]
    if not rows:
        return None, "nessun messaggio ricevuto"
    # La misura comincia SKIP_S secondi dopo l'inizio della prova e dura MEASURE_S secondi.
    arrivals = [float(r["arrival_ms"]) for r in rows]
    start = min(starts_at) if starts_at else min(arrivals)
    begin = start + SKIP_S * 1000
    end = begin + MEASURE_S * 1000
    # Con pochi bot può succedere che nel raggio non ci sia nessuno per qualche secondo: i
    # controlli sulla completezza della prova valgono solo da N = 50 in su.
    strict = n >= 50
    if starts_at:
        if not ends_at or max(ends_at) < end - 1:
            return None, "prova interrotta: manca la riga end"
    elif strict and max(arrivals) < end - 1000:
        return None, f"prova interrotta prima dei {SKIP_S + MEASURE_S} s"
    e2e = []
    without_wait, server_client, bot_server = [], [], []
    tick_path = tick_log_path(path) if model in "AB" else None
    sent_at = read_tick_log(tick_path) if tick_path else {}
    unmatched = 0
    message_first = {}
    message_bytes = {}
    snapshots = {}
    last_t = {}
    outside = checked = 0
    # Il controllo del raggio vale solo dove il server filtra sulla distanza.
    check_radius = model in "AB" and variant == "to_send"
    for r, arrival in zip(rows, arrivals):
        message = int(r["message"])
        message_first.setdefault(message, arrival)
        message_bytes[message] = int(r["message_bytes"])
        key = snapshot_key(r, model)
        snapshots[key] = min(snapshots.get(key, arrival), arrival)
        entity = r["id"]
        t = number(r["t_ms"])
        if not entity or t is None:
            continue
        # Una posizione non più recente dell'ultima ricevuta dallo stesso bot è ripetuta (o
        # arrivata fuori ordine): per la latenza conta solo la prima volta che arriva.
        previous_t = last_t.get(entity)
        if previous_t is not None and t <= previous_t:
            continue
        second = (arrival - begin) / 1000.0
        within = begin <= arrival <= end
        # In A e B con to_send il server manda solo i bot nel raggio del client:
        # si controlla che sia vero.
        if within and check_radius:
            ox, oy = observer(arrival)
            checked += 1
            if math.hypot(float(r["x"]) - ox, float(r["y"]) - oy) > VIEW_RADIUS + RADIUS_TOLERANCE:
                outside += 1
        if within:
            e2e.append((second, arrival - t))
            if model == "C":
                without_wait.append((second, arrival - t))
            elif tick_path:
                found = sent_at.get((entity, t))
                if found is None:
                    unmatched += 1
                else:
                    sent_ms, received_ms = found
                    without_wait.append((second, arrival - t - (sent_ms - received_ms)))
                    server_client.append((second, arrival - sent_ms))
                    bot_server.append((second, received_ms - t))
        last_t[entity] = t
    # I CSV di B delle prime versioni non hanno il gruppo: lì gli snapshot non si possono contare.
    grouped = model != "B" or any((r.get("group") or "").strip() for r in rows)
    if strict:
        # Il buco più lungo tra due messaggi ricevuti nella misura, contando anche inizio e fine.
        times = sorted(a for a in message_first.values() if begin <= a <= end)
        edges = [begin] + times + [end]
        largest = max(b - a for a, b in zip(edges, edges[1:]))
        if largest > GAP_S * 1000:
            return None, f"{largest / 1000:.1f} s senza dati ricevuti"
    # Byte ricevuti, snapshot ricevuti e byte mandati in ogni finestra da WINDOW_S secondi.
    received, counted, uploaded = {}, {}, {}
    for message, arrival in message_first.items():
        if begin <= arrival < end:
            w = int((arrival - begin) / 1000.0 // WINDOW_S) * WINDOW_S
            received[w] = received.get(w, 0) + message_bytes[message]
    for arrival in snapshots.values():
        if begin <= arrival < end:
            w = int((arrival - begin) / 1000.0 // WINDOW_S) * WINDOW_S
            counted[w] = counted.get(w, 0) + 1
    for when, size in sent:
        if begin <= when < end:
            w = int((when - begin) / 1000.0 // WINDOW_S) * WINDOW_S
            uploaded[w] = uploaded.get(w, 0) + size
    # Un valore per finestra, anche per quelle vuote (che valgono 0), messo a metà finestra.
    # In C il client non manda niente: la larghezza di banda verso il server è 0 in ogni finestra.
    starts = range(0, MEASURE_S, WINDOW_S)
    bandwidth = [(w + WINDOW_S / 2, received.get(w, 0) / 1024 / WINDOW_S) for w in starts]
    messages = [(w + WINDOW_S / 2, counted.get(w, 0) / WINDOW_S) for w in starts] if grouped else []
    upload = [(w + WINDOW_S / 2, uploaded.get(w, 0) / 1024 / WINDOW_S) for w in starts] if sent or model == "C" else []
    if tick_path and unmatched > 0.01 * max(len(e2e), 1):
        print(f"Attenzione: {os.path.basename(path)}: {unmatched} posizioni su {len(e2e)} non trovate nel registro dei tick")
    return {
        "e2e_ms": np.array(e2e, dtype=float).reshape(-1, 2),
        "senza_attesa_ms": np.array(without_wait, dtype=float).reshape(-1, 2),
        "server_client_ms": np.array(server_client, dtype=float).reshape(-1, 2),
        "bot_server_ms": np.array(bot_server, dtype=float).reshape(-1, 2),
        "bandwidth_kib_s": np.array(bandwidth, dtype=float).reshape(-1, 2),
        "upload_kib_s": np.array(upload, dtype=float).reshape(-1, 2),
        "messages_s": np.array(messages, dtype=float).reshape(-1, 2),
        "outside": outside,
        "checked": checked,
        "begin": begin,
        "end": end,
    }, None


def mean_ci(values):
    """Media, deviazione standard, semiampiezza dell'intervallo di confidenza al 95% e numero di valori.

    L'intervallo usa la t di Student con n - 1 gradi di libertà, adatta a pochi valori (le
    esecuzioni di una configurazione). Con un solo valore c'è solo la media.
    """
    values = np.asarray(values, dtype=float)
    n = len(values)
    if n == 0:
        return float("nan"), float("nan"), float("nan"), 0
    mean = float(values.mean())
    if n < 2:
        return mean, float("nan"), float("nan"), n
    sd = float(values.std(ddof=1))
    half = float(stats.t.ppf(0.975, n - 1) * sd / math.sqrt(n))
    return mean, sd, half, n


def run_of(name):
    """Numero dell'esecuzione scritto nel nome del CSV (..._run3.csv), o None."""
    m = re.search(r"_run(\d+)\.csv", name)
    return int(m.group(1)) if m else None


def find_files(folder):
    """Cerca i CSV delle prove e li divide per configurazione (modello, variante, N).

    Due file con lo stesso contenuto sono la stessa prova copiata due volte: il secondo si
    scarta. Restituisce le configurazioni con i loro file (percorso e impronta SHA-256) e
    l'elenco dei file scartati.
    """
    paths = glob.glob(os.path.join(folder, "**", "bench_*.csv"), recursive=True)
    paths += glob.glob(os.path.join(folder, "**", "bench_*.csv.gz"), recursive=True)
    by_key, rejected, seen = {}, [], {}
    for path in sorted(paths):
        name = os.path.basename(path)
        # Dopo il modello puo' esserci il nome della variante; se manca e' C con i quadrati
        # (A e B senza variante sono file vecchi, da ignorare).
        m = re.match(r"bench_(ws|aoi_moq|cellsub)_(?:(to_send|griglia|esagoni)_)?(?=\d{4}-)", name)
        n = re.search(r"N[ _]?(\d+)", name)
        if not m or not n:
            continue
        model = MODEL[m.group(1)]
        variant = m.group(2) or ("quadrati" if model == "C" else None)
        if variant not in MODEL_VARIANTS[model]:
            continue
        # L'impronta comprende il registro dei tick, se c'è: se arriva dopo, la cache si rifà.
        content = read_bytes(path)
        tick_path = tick_log_path(path)
        if tick_path:
            content += read_bytes(tick_path)
        digest = hashlib.sha256(content).hexdigest()
        if digest in seen:
            rejected.append((path, name, f"stesso contenuto di {seen[digest]}"))
            continue
        seen[digest] = name
        by_key.setdefault((model, variant, int(n.group(1))), []).append((path, digest))
    return by_key, rejected


# Valori interi e reali dei dati di una prova che si salvano nella cache insieme alle serie.
COUNTERS = ("outside", "checked")
BOUNDS = ("begin", "end")


def cached_samples(path, digest, key, cache):
    """Come samples_of, ma con una cache su disco.

    Leggere un CSV grande richiede tempo e l'analisi si ripete spesso durante la campagna. Il
    risultato di ogni prova si salva in un file .npz il cui nome contiene versione, warm-up,
    durata, impronta del CSV, modello e N: se una di queste cose cambia, il file non
    corrisponde più e si ricalcola. Si salva anche il motivo di una prova scartata. La cache
    si scrive su un file temporaneo rinominato alla fine, così un'interruzione non lascia un
    file a metà; se non si riesce a scrivere si va avanti senza.
    """
    model, variant, n = key
    target = os.path.join(cache, f"{CACHE_VERSION}_{SKIP_S}_{MEASURE_S}_{digest}_{model}_{variant}_{n}.npz")
    if os.path.exists(target):
        try:
            with np.load(target) as z:
                reason = str(z["reason"])
                if reason:
                    return None, reason
                return {k: z[k] for k in STORED} | {c: int(z[c]) for c in COUNTERS} | {b: float(z[b]) for b in BOUNDS}, None
        except Exception:
            pass
    data, reason = samples_of(path, model, variant, n)
    try:
        os.makedirs(cache, exist_ok=True)
        partial = target + ".tmp.npz"
        if data is None:
            np.savez_compressed(partial, reason=np.array(reason))
        else:
            np.savez_compressed(partial, reason=np.array(""), **{c: data[c] for c in COUNTERS}, **{b: data[b] for b in BOUNDS}, **{k: data[k] for k in STORED})
        os.replace(partial, target)
    except OSError:
        pass
    return data, reason


def cpu_percent(path, begin, end):
    """CPU media di client e server durante la misura, in percentuale di tutta la macchina.

    Il file cpu_<nome del CSV> contiene i campioni dei secondi di CPU usati dall'inizio,
    uno al secondo per lato, e il numero di core della macchina (colonna core). Il valore
    all'inizio e alla fine della misura si ottiene per interpolazione tra i campioni vicini;
    la differenza divisa per la durata dà i core occupati in media, che divisi per i core
    della macchina danno la percentuale: 100% vuol dire la macchina occupata per intero.
    I file senza colonna core usano i core delle macchine del testbed (TESTBED_CORES).
    Un lato i cui campioni non coprono tutta la misura si salta.
    """
    name = os.path.basename(path).removesuffix(".gz")
    cpu_path = os.path.join(os.path.dirname(path), f"cpu_{name}")
    if not os.path.exists(cpu_path):
        return {}
    samples = {}
    cores = dict(TESTBED_CORES)
    with open(cpu_path) as f:
        for row in csv.DictReader(f):
            try:
                samples.setdefault(row["lato"], []).append((float(row["istante_ms"]), float(row["cpu_s"])))
            except (KeyError, ValueError):
                continue
            try:
                cores[row["lato"]] = max(1, int(row["core"]))
            except (KeyError, TypeError, ValueError):
                pass
    result = {}
    for side, points in samples.items():
        points.sort()
        times = [t for t, _ in points]
        if len(points) < 2 or times[0] > begin or times[-1] < end:
            continue
        values = [v for _, v in points]
        used = float(np.interp(end, times, values) - np.interp(begin, times, values))
        result[side] = 100.0 * used / ((end - begin) / 1000.0) / cores.get(side, 1)
    return result


def memory_mib(path, begin, end):
    """Memoria media di client e server durante la misura (MiB), dalla colonna ram_mb del file
    cpu_<nome del CSV>. I file senza la colonna, o un lato senza campioni nella misura, non
    danno niente."""
    name = os.path.basename(path).removesuffix(".gz")
    cpu_path = os.path.join(os.path.dirname(path), f"cpu_{name}")
    if not os.path.exists(cpu_path):
        return {}
    samples = {}
    with open(cpu_path) as f:
        for row in csv.DictReader(f):
            try:
                when, ram = float(row["istante_ms"]), float(row["ram_mb"])
            except (KeyError, TypeError, ValueError):
                continue
            if begin <= when <= end:
                samples.setdefault(row["lato"], []).append(ram)
    return {side: float(np.mean(values)) for side, values in samples.items() if values}


def aggregate(key, values):
    """Valore di una metrica da un insieme di campioni: deviazione standard per il jitter, media per le altre."""
    return float(np.std(values)) if key == "jitter_ms" else float(np.mean(values))


def window_values(key, values):
    """Valore della metrica in ogni finestra da WINDOW_S secondi, a partire da campioni (secondo, valore)."""
    if len(values) == 0:
        return {}
    windows = (values[:, 0] // WINDOW_S).astype(int) * WINDOW_S
    groups = {}
    for w, v in zip(windows, values[:, 1]):
        groups.setdefault(int(w), []).append(v)
    return {w: aggregate(key, np.array(v)) for w, v in groups.items()}


def anomalous_runs(runs):
    """Prove con una latenza media molto lontana da quella delle altre prove della stessa configurazione.

    Si usa la regola dei quartili: è anomala una prova fuori da [Q1 - 3 IQR, Q3 + 3 IQR],
    dove IQR = Q3 - Q1. Con 3 invece del solito 1,5 si scartano solo i casi estremi (per
    esempio una prova disturbata dalla rete). Servono almeno 4 prove. Restituisce, per
    l'indice di ogni prova anomala, il motivo.
    """
    flagged = {}
    for k in ("e2e_ms",):
        values = [run["means"][k] for run in runs if k in run["means"]]
        if len(values) < 4:
            continue
        q1, q3 = np.percentile(values, [25, 75])
        low, high = q1 - 3 * (q3 - q1), q3 + 3 * (q3 - q1)
        for index, run in enumerate(runs):
            value = run["means"].get(k)
            if value is not None and not low <= value <= high and index not in flagged:
                flagged[index] = f"esecuzione anomala: {k} medio {value:.2f}, fuori da [{low:.2f}, {high:.2f}] calcolato sulle esecuzioni della stessa configurazione"
    return flagged


def measured(value):
    """Valore di una misura del registro, o None se manca o è «sconosciuto»."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def clock_corrections(folder):
    """Scarto tra gli orologi di client e server (ms) per ogni CSV, letto dal registro della campagna.

    La latenza è l'ora di arrivo sul client meno l'ora di invio sul server: se l'orologio del
    client è avanti rispetto a quello del server, la latenza misurata è più alta del vero
    proprio di quello scarto. Si usa la misura diretta tra le due macchine fatta prima e dopo
    la prova (scarto_orologi.py, colonne scarto_host_*), con la media delle due quando ci sono
    entrambe; nei registri delle campagne precedenti, che non la hanno, si usa la differenza
    tra gli scarti da NTP letti con chrony. Il registro si cerca nella cartella dei CSV e in
    quella sopra. Restituisce le correzioni, quante vengono da ciascuna delle due misure e, per
    le prove con entrambe le misure dirette, di quanto è cambiato lo scarto durante la prova.
    """
    corrections, jumps = {}, {}
    sources = {"diretta": 0, "chrony": 0}
    for candidate in (os.path.join(folder, "registro.csv"), os.path.join(os.path.dirname(os.path.abspath(folder)), "registro.csv")):
        if not os.path.exists(candidate):
            continue
        with open(candidate) as f:
            for row in csv.DictReader(f):
                name = (row.get("file") or "").removesuffix(".gz")
                if not name:
                    continue
                direct = [measured(row.get(k)) for k in ("scarto_host_prima_ms", "scarto_host_dopo_ms")]
                direct = [v for v in direct if v is not None]
                if direct:
                    # Lo scarto diretto è l'ora del server meno quella del client.
                    corrections[name] = -sum(direct) / len(direct)
                    if len(direct) == 2:
                        jumps[name] = abs(direct[1] - direct[0])
                    sources["diretta"] += 1
                    continue
                try:
                    corrections[name] = float(row["orologio_client_ms"]) - float(row["orologio_server_ms"])
                    sources["chrony"] += 1
                except (KeyError, TypeError, ValueError):
                    continue
        break
    return corrections, sources, jumps


def unstable_or_distant(runs, jumps):
    """Prove da scartare dopo la regola dei quartili: orologi instabili, poi latenza senza attesa
    lontana dalla mediana delle prove rimaste. Restituisce, per l'indice di ogni prova, il motivo."""
    flagged = {}
    for index, run in enumerate(runs):
        jump = jumps.get(run["name"].removesuffix(".gz"))
        if jump is not None and jump > SALTO_OROLOGIO_MS:
            flagged[index] = f"scarto tra gli orologi cambiato di {jump:.2f} ms durante la prova"
    rest = [(index, run["means"]["senza_attesa_ms"]) for index, run in enumerate(runs)
            if index not in flagged and "senza_attesa_ms" in run["means"]]
    if rest:
        median = float(np.median([v for _, v in rest]))
        for index, value in rest:
            if abs(value - median) > DISTANZA_MEDIANA_MS:
                flagged[index] = f"latenza senza attesa {value:.2f} ms, mediana della configurazione {median:.2f} ms"
    return flagged


def analyze_key(key, paths, rejected, per_run, cache, corrections, jumps):
    """Analisi di una configurazione (modello, variante, N) a partire dai CSV delle sue prove.

    Per ogni prova: campioni, correzione degli orologi, media di ogni metrica, valori per
    finestra, percentili della latenza e CPU. Poi si tolgono le prove anomale e si combinano
    le altre: media tra le prove con intervallo di confidenza, per ogni metrica e per ogni
    finestra. Le prove tenute si aggiungono a per_run, quelle scartate a rejected.
    Restituisce None se non resta nessuna prova.
    """
    runs = []
    for path, digest in paths:
        name = os.path.basename(path)
        data, reason = cached_samples(path, digest, key, cache)
        if data is None:
            rejected.append((path, name, reason))
            continue
        correction = corrections.get(name.removesuffix(".gz"))
        if correction is not None:
            for k in CLIENT_CLOCK:
                if len(data[k]):
                    corrected = data[k].copy()
                    corrected[:, 1] -= correction
                    data = data | {k: corrected}
        if data["outside"] > 0:
            print(f"Attenzione: {name} contiene {data['outside']} posizioni fuori dal raggio su {data['checked']}")
        means, windows, counts = {}, {}, {}
        for k, _ in METRICS:
            # Il jitter si calcola dagli stessi campioni della latenza.
            values = data["e2e_ms" if k == "jitter_ms" else k]
            counts[k] = len(values)
            if len(values):
                means[k] = aggregate(k, values[:, 1])
                windows[k] = window_values(k, values)
        p95 = float(np.percentile(data["e2e_ms"][:, 1], 95)) if len(data["e2e_ms"]) else None
        p99 = {"e2e_p99_ms": float(np.percentile(data["e2e_ms"][:, 1], 99))} if len(data["e2e_ms"]) else {}
        cpu = cpu_percent(path, data["begin"], data["end"])
        memory = memory_mib(path, data["begin"], data["end"])
        scalars = p99 | {f"cpu_{side}_pct": value for side, value in cpu.items()} | {f"ram_{side}_mb": value for side, value in memory.items()}
        runs.append({"path": path, "name": name, "means": means, "windows": windows, "counts": counts, "p95": p95, "scalars": scalars, "correction": correction})
    flagged = anomalous_runs(runs)
    for index in sorted(flagged):
        rejected.append((runs[index]["path"], runs[index]["name"], flagged[index]))
    runs = [run for index, run in enumerate(runs) if index not in flagged]
    flagged = unstable_or_distant(runs, jumps)
    kept = []
    for index, run in enumerate(runs):
        if index in flagged:
            rejected.append((run["path"], run["name"], flagged[index]))
            continue
        kept.append(run)
        per_run.append((*key, run_of(run["name"]), run["name"], run["means"], run["counts"], run["scalars"], run["correction"]))
    if not kept:
        return None
    result = {"runs": len(kept), "samples": {k: sum(run["counts"][k] for run in kept) for k, _ in METRICS}, "series": {}}
    p95 = [run["p95"] for run in kept if run["p95"] is not None]
    result["p95"] = float(np.mean(p95)) if p95 else float("nan")
    for k, _ in SCALARS:
        result[k] = mean_ci([run["scalars"][k] for run in kept if k in run["scalars"]])
    for k, _ in METRICS:
        result[k] = mean_ci([run["means"][k] for run in kept if k in run["means"]])
        # Serie nel tempo: per ogni finestra la media tra le prove con il suo intervallo.
        rows = []
        for w in range(0, MEASURE_S, WINDOW_S):
            values = [run["windows"][k][w] for run in kept if k in run["windows"] and w in run["windows"][k]]
            if values:
                mean, _, half, count = mean_ci(values)
                rows.append((w + WINDOW_S / 2, mean, 0.0 if math.isnan(half) else half, count))
        result["series"][k] = rows
    return result


def decimal_comma(ax):
    """Numeri dell'asse verticale con la virgola decimale, come si scrive in italiano."""
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}".replace(".", ",")))


def style():
    """Stile comune a tutti i grafici: niente bordi in alto e a destra, griglia chiara, PDF con testo modificabile."""
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10.5,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.edgecolor": "#9a998f",
            "axes.linewidth": 0.8,
            "axes.labelcolor": INK,
            "xtick.color": INK2,
            "ytick.color": INK2,
            "xtick.major.size": 0,
            "ytick.major.size": 0,
            "axes.grid": True,
            "grid.color": GRID,
            "grid.linewidth": 0.8,
            "axes.axisbelow": True,
            "legend.frameon": False,
            "savefig.bbox": "tight",
            "pdf.fonttype": 42,
            "savefig.dpi": 220,
        }
    )


def series_style(model, variant):
    """Colore, simbolo e tratto della serie di un modello in una variante."""
    # La variante principale ha il colore del modello, le altre colore, simbolo e tratto propri.
    if variant == MODEL_VARIANTS[model][0]:
        return COLOR[model], MARKER[model], "-"
    return VARIANT_STYLE[(model, variant)]


def layer(model, variant):
    """Livello di disegno della serie: A sopra B sopra C e, per lo stesso modello, la variante principale sopra le altre."""
    return LAYER[model] - VARIANTS.index(variant) / 10


def legend(ax, shown):
    """Legenda sopra il grafico, su una riga, con una voce per ogni serie disegnata."""
    handles = [Line2D([], [], color=color, lw=2, ls=line, marker=marker, ms=6) for color, marker, line, _ in shown]
    ax.legend(handles, [label for *_, label in shown], loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=max(1, len(shown)), fontsize=9, handlelength=2.2, columnspacing=1.6)


def finish(fig, ax, title, unit, xlabel, path, shown, log=False):
    """Completa un grafico (titolo, assi, scala, legenda) e lo salva in PDF e PNG.

    Con valori tutti positivi l'asse verticale parte da 0, così le differenze tra le serie
    non sembrano più grandi di quello che sono.
    """
    ax.set_title(title, fontsize=15, fontweight="bold", color=INK, pad=30)
    ax.set_xlabel(xlabel, color=INK2)
    ax.set_ylabel(f"Media ± IC [{unit}]", color=INK2)
    if log:
        ax.set_yscale("log")
    elif ax.dataLim.y0 >= 0:
        ax.set_ylim(bottom=0.0)
    decimal_comma(ax)
    legend(ax, shown)
    fig.savefig(path + ".pdf")
    fig.savefig(path + ".png")
    plt.close(fig)


# Le serie dei grafici principali: ogni modello nella sua prima variante (A e B to_send, C quadrati).
MAIN_SERIES = [((model, MODEL_VARIANTS[model][0]), NAME[model]) for model in "ABC"]


def variant_series(model):
    """Serie dei grafici di confronto di un modello: una per variante."""
    return [((model, variant), VARIANT_NAME[variant]) for variant in MODEL_VARIANTS[model]]


def has_variants(summary, model):
    """Vero se ci sono risultati del modello in una variante diversa da quella principale."""
    return any(key[0] == model and key[1] != MODEL_VARIANTS[model][0] for key in summary)


def plot_vs_n(summary, ns, key, title, path, series, always=True):
    """Grafico di una metrica al variare di N: per ogni serie la media con l'intervallo di confidenza.

    Con always=False, se nessuna serie ha dati il grafico non si crea (serve per i confronti
    tra varianti, che possono mancare).
    """
    fig, ax = plt.subplots(figsize=(8, 4.2))
    shown = []
    for (model, variant), label in series:
        points = [(n, summary[(model, variant, n)][key][0], summary[(model, variant, n)][key][2]) for n in ns if (model, variant, n) in summary and not math.isnan(summary[(model, variant, n)][key][0])]
        if not points:
            continue
        color, marker, line = series_style(model, variant)
        shown.append((color, marker, line, label))
        xs, ys, err = zip(*points)
        # Con una sola esecuzione l'intervallo non esiste: si disegna senza barra.
        err = [0 if math.isnan(e) else e for e in err]
        ax.errorbar(xs, ys, yerr=err, color=color, lw=2, ls=line, marker=marker, ms=6, capsize=3, elinewidth=1.2, zorder=layer(model, variant), clip_on=False)
    if not shown and not always:
        plt.close(fig)
        return
    ax.set_xticks(ns)
    # La scala logaritmica serve solo quando c'è C: senza C (confronti tra le varianti di A o
    # di B) tutti i valori sono vicini a 20 e la scala lineare da 0 si legge meglio.
    log = key in LOG_SCALE and any(model == "C" for (model, _), _ in series)
    finish(fig, ax, title, UNIT[key], "N bot nella mappa", path, shown, log)


def plot_time(summary, ns, key, title, folder, series, name, always=True):
    """Grafici di una metrica nel tempo, uno per ogni N: un punto per finestra con l'intervallo tra le prove."""
    os.makedirs(folder, exist_ok=True)
    for n in ns:
        fig, ax = plt.subplots(figsize=(8, 4.2))
        shown = []
        for (model, variant), label in series:
            if (model, variant, n) not in summary:
                continue
            data = summary[(model, variant, n)]["series"][key]
            if not data:
                continue
            color, marker, line = series_style(model, variant)
            shown.append((color, marker, line, label))
            xs, ys, hs, cs = zip(*data)
            ax.errorbar(xs, ys, yerr=hs, color=color, lw=1.6, ls=line, marker=marker, ms=3.5, capsize=2, elinewidth=0.9, zorder=layer(model, variant))
        if not shown and not always:
            plt.close(fig)
            continue
        ax.set_xlim(0, MEASURE_S)
        ax.xaxis.set_major_locator(MultipleLocator(20 if MEASURE_S > 60 else 10))
        finish(fig, ax, f"{title}, N = {n}", UNIT[key], "Tempo [s]", os.path.join(folder, f"{name}_N{n}"), shown)


def order(key):
    """Chiave di ordinamento delle configurazioni: modello, variante (la principale per prima), N."""
    model, variant, n = key[:3]
    return model, VARIANTS.index(variant), n


def write_runs(per_run, out):
    """Scrive esecuzioni.csv: per ogni prova tenuta le medie delle metriche, i campioni, i valori singoli e la correzione degli orologi."""
    per_run.sort(key=lambda r: (*order(r), r[3] if r[3] is not None else -1, r[4]))
    with open(os.path.join(out, "esecuzioni.csv"), "w") as f:
        f.write("modello,variante,N,esecuzione,csv," + ",".join(f"{k}_media,{k}_campioni" for k, _ in METRICS) + "," + ",".join(k for k, _ in SCALARS) + ",correzione_orologio_ms\n")
        for model, variant, n, run, name, means, counts, scalars, correction in per_run:
            cells = []
            for k, _ in METRICS:
                cells.append(f"{means[k]:.3f}" if k in means else "")
                cells.append(str(counts[k]))
            scalar_cells = ",".join(f"{scalars[k]:.2f}" if k in scalars else "" for k, _ in SCALARS)
            correction_cell = "" if correction is None else f"{correction:.3f}"
            f.write(f"{model},{variant},{n},{'' if run is None else run},{name}," + ",".join(cells) + f",{scalar_cells},{correction_cell}\n")


def write_windows(summary, ns, out):
    """Scrive finestre.csv con i valori dei grafici nel tempo."""
    # I valori dei grafici nel tempo, una riga per secondo, per ogni modello, variante e N.
    with open(os.path.join(out, "finestre.csv"), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["metrica", "modello", "variante", "N", "secondo", "media", "ic95", "esecuzioni"])
        for key, _ in METRICS:
            if key not in TIME_METRICS:
                continue
            for n in ns:
                for model, variant, _ in sorted((k for k in summary if k[2] == n), key=order):
                    for x, y, h, c in summary[(model, variant, n)]["series"][key]:
                        writer.writerow([key, model, variant, n, f"{x:.1f}", f"{y:.3f}", f"{h:.3f}", c])


def main():
    """Legge gli argomenti, analizza tutte le configurazioni e scrive tabelle e grafici."""
    global MEASURE_S, SKIP_S
    if len(sys.argv) not in (3, 4, 5) or not all(a.isdigit() for a in sys.argv[3:]):
        print("Uso: python3 bench/analizza_misure.py <cartella dei CSV> <cartella di uscita> [secondi di misura, predefinito 120] [secondi di warm-up, predefinito 30]")
        sys.exit(1)
    folder, out = sys.argv[1:3]
    # I grafici vanno nella cartella plot del progetto, o in PLOTS_DIR se è indicata.
    project = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    plots_out = os.environ.get("PLOTS_DIR", os.path.join(project, "plot"))
    if len(sys.argv) >= 4:
        MEASURE_S = int(sys.argv[3])
    if len(sys.argv) == 5:
        SKIP_S = int(sys.argv[4])
    os.makedirs(out, exist_ok=True)
    os.makedirs(plots_out, exist_ok=True)
    by_key, rejected = find_files(folder)
    corrections, sources, jumps = clock_corrections(folder)
    if not corrections:
        print("Attenzione: registro.csv non trovato, latenze senza correzione degli orologi")
    else:
        print(f"Correzione degli orologi: {sources['diretta']} prove con la misura diretta, {sources['chrony']} con gli scarti di chrony")
    summary, per_run = {}, []
    for key in sorted(by_key, key=order):
        result = analyze_key(key, by_key[key], rejected, per_run, os.path.join(folder, ".cache_analisi"), corrections, jumps)
        if result is not None:
            summary[key] = result
    rejected.sort()
    # I motivi contengono virgole: il modulo csv li mette tra virgolette.
    with open(os.path.join(out, "scartati.csv"), "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["csv", "motivo"])
        for _, name, reason in rejected:
            writer.writerow([name, reason])
            print(f"Scartato: {name} ({reason})")
    with open(os.path.join(out, "riepilogo.csv"), "w") as f:
        f.write("modello,variante,N,esecuzioni," + ",".join(f"{k}_media,{k}_dev_std,{k}_ic95,{k}_campioni" for k, _ in METRICS) + ",e2e_p95_ms," + ",".join(f"{k}_media,{k}_ic95" for k, _ in SCALARS) + "\n")
        for model, variant, n in sorted(summary, key=order):
            row = summary[(model, variant, n)]
            scalar_cells = ",".join(f"{row[k][0]:.2f},{row[k][2]:.2f}" for k, _ in SCALARS)
            f.write(f"{model},{variant},{n},{row['runs']}," + ",".join(f"{row[k][0]:.3f},{row[k][1]:.3f},{row[k][2]:.3f},{row['samples'][k]}" for k, _ in METRICS) + f",{row['p95']:.3f},{scalar_cells}\n")
    write_runs(per_run, out)
    if not summary:
        print("Nessuna prova valida da analizzare: tutti i CSV sono stati scartati (vedi scartati.csv).")
        return
    ns = sorted({n for _, _, n in summary})
    style()
    # Grafici principali: A e B con to_send, C con le celle quadrate.
    for key, label in METRICS + SCALARS:
        plot_vs_n(summary, ns, key, label, os.path.join(plots_out, key), MAIN_SERIES)
    for key, label in METRICS:
        if key in TIME_METRICS:
            plot_time(summary, ns, key, label, os.path.join(plots_out, "nel_tempo"), MAIN_SERIES, key)
    # Grafici di confronto tra le varianti di un modello (oggi solo C), se ce ne sono le misure.
    for model in "ABC":
        if not has_variants(summary, model):
            continue
        folder_v = os.path.join(plots_out, "varianti")
        os.makedirs(folder_v, exist_ok=True)
        for key, label in METRICS + SCALARS:
            plot_vs_n(summary, ns, key, f"{label}, modello {model}", os.path.join(folder_v, f"{key}_{model}"), variant_series(model), always=False)
        for key, label in METRICS:
            if key in TIME_METRICS:
                plot_time(summary, ns, key, f"{label}, modello {model}", os.path.join(plots_out, "nel_tempo", "varianti"), variant_series(model), f"{key}_{model}", always=False)
    write_windows(summary, ns, out)
    print(open(os.path.join(out, "riepilogo.csv")).read())


if __name__ == "__main__":
    main()
