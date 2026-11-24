"""Grafici della tesi: python3 bench/grafici_tesi.py <riepilogo.csv> <cartella di uscita> [attesi.json] [--stima riepilogo_senza_attesa.csv] [--da N]

Legge il riepilogo scritto da analizza_misure.py e disegna i grafici del capitolo dei risultati
con le sei configurazioni confrontate: A e B nelle varianti a raggio (to_send) e a griglia,
C nelle varianti a celle quadrate e a celle esagonali. Ogni grafico
ha due pannelli o un pannello solo, con la media tra le prove e l'intervallo di confidenza al 95%.

Se il riepilogo ha le latenze senza attesa del tick (registro dei tick di A e B) e la memoria,
disegna anche la latenza senza attesa di tutti i modelli, le sue due parti in A e B (dal bot al
server e dal server al client) e la memoria di server e client.
Con attesi.json (bot nel raggio, nelle celle quadrate e nelle celle esagonali osservate,
ricalcolati dallo scenario per ogni N) disegna anche il confronto tra bot ricevuti e attesi
e la riduzione attesa con le celle esagonali. Con --stima prende la latenza senza attesa di A e B
dalla stima calcolata dai dati senza registro dei tick, e per C usa la latenza end-to-end.

Ogni modello ha un solo colore. Quando le due varianti di un modello stanno nello stesso pannello
la variante a griglia o a celle esagonali ha la linea tratteggiata e il simbolo vuoto; quando
stanno in pannelli diversi hanno lo stesso tratto e le distingue il titolo. Con --da N si disegnano solo i valori da N in su.
"""

import csv
import json
import math
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, MultipleLocator

INK, INK2, GRID = "#2b2b29", "#5f5e58", "#e6e5de"
# Serie: (modello, variante nel riepilogo), nome in legenda, colore, simbolo, tratto, simbolo pieno.
# La seconda variante di ogni modello ha la linea tratteggiata e il simbolo vuoto.
SERIES = {
    "A": (("A", "to_send"), "A · WebSocket", "#2a78d6", "o", "-", True),
    "Ag": (("A", "griglia"), "A · WebSocket, griglia", "#2a78d6", "o", "--", False),
    "B": (("B", "to_send"), "B · modulo AoI", "#eb6834", "s", "-", True),
    "Bg": (("B", "griglia"), "B · modulo AoI, griglia", "#eb6834", "s", "--", False),
    "Cq": (("C", "quadrati"), "C · celle quadrate", "#1baf7a", "^", "-", True),
    "Ch": (("C", "esagoni"), "C · celle esagonali", "#1baf7a", "v", "--", False),
}
T_MS = 50.0
AB, C = ["A", "Ag", "B", "Bg"], ["Cq", "Ch"]
ALL = AB + C
# Varianti a raggio e a celle quadrate (BASE) e varianti a griglia e a celle esagonali (HEX), per i grafici divisi in due pannelli.
BASE, HEX = ["A", "B", "Cq"], ["Ag", "Bg", "Ch"]


def style():
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 13,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.edgecolor": "#9a998f", "axes.linewidth": 0.8, "axes.labelcolor": INK,
        "xtick.color": INK2, "ytick.color": INK2, "xtick.major.size": 0, "ytick.major.size": 0,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
        "legend.frameon": False, "savefig.bbox": "tight", "pdf.fonttype": 42, "savefig.dpi": 220,
    })


def comma(ax):
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}".replace(".", ",")))


def load_csv(path):
    data = {}
    keys = ("e2e_ms", "jitter_ms", "bandwidth_kib_s", "upload_kib_s", "messages_s", "e2e_p99_ms", "cpu_client_pct", "cpu_server_pct",
            "senza_attesa_ms", "server_client_ms", "bot_server_ms", "ram_client_mb", "ram_server_mb")
    for row in csv.DictReader(open(path)):
        for name, ((model, variant), *_rest) in SERIES.items():
            if row["modello"] == model and row["variante"] == variant:
                for k in keys:
                    # Le colonne nuove mancano nei riepiloghi vecchi; un valore vuoto o nan si salta.
                    try:
                        mean = float(row[f"{k}_media"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    if math.isnan(mean):
                        continue
                    ci = row.get(f"{k}_ic95")
                    ci = float(ci) if ci not in (None, "", "nan") else 0.0
                    data.setdefault((name, k), []).append((int(row["N"]), mean, 0.0 if math.isnan(ci) else ci))
    for v in data.values():
        v.sort()
    return data


def draw(ax, data, names, key, scale=1.0, uniform=False, sizes=None):
    """Disegna le serie. Con uniform tutte hanno linea continua e simbolo pieno del modello: serve
    quando le due varianti stanno in pannelli diversi e il titolo basta a distinguerle. Con sizes
    ogni modello ha un simbolo di dimensione diversa, così le serie che coincidono restano visibili."""
    for name in names:
        pts = data.get((name, key))
        if not pts:
            continue
        _, _, color, marker, line, filled = SERIES[name]
        if uniform:
            marker, line, filled = MODELS[name[0]][2], "-", True
        xs = [p[0] for p in pts]; ys = [p[1] * scale for p in pts]; es = [(p[2] or 0.0) * scale for p in pts]
        ms = sizes.get(name[0], 6) if sizes else 6
        ax.errorbar(xs, ys, yerr=es, color=color, lw=2.0, ls=line, marker=marker, ms=ms, capsize=2.5, elinewidth=1.0, capthick=1.0,
                    mfc=color if filled else "white", mec=color, clip_on=False)


MODELS = {"A": ("A · WebSocket", "#2a78d6", "o"), "B": ("B · MoQ, modulo AoI", "#eb6834", "s"), "C": ("C · MoQ, celle", "#1baf7a", "^")}


def legend(fig, names, extra=(), versions=True):
    """Legenda sopra la figura: un colore per modello e, se servono, i due tratti delle varianti."""
    models = [m for m in "ABC" if any(n[0] == m for n in names)]
    items = [(Line2D([], [], color=MODELS[m][1], lw=2.2, marker=MODELS[m][2], ms=6), MODELS[m][0]) for m in models]
    base = any(SERIES[n][5] for n in names); hexa = any(not SERIES[n][5] for n in names)
    if versions and base and hexa:
        # Nomi delle varianti come nel capitolo dei modelli: raggio e griglia per A e B, celle per C.
        ab = any(n[0] in "AB" for n in names); c = any(n[0] == "C" for n in names)
        if ab and c:
            first, second = "raggio (A, B), celle quadrate (C)", "griglia (A, B), celle esagonali (C)"
        elif ab:
            first, second = "variante a raggio", "variante a griglia"
        else:
            first, second = "variante a celle quadrate", "variante a celle esagonali"
        items.append((Line2D([], [], color=INK2, lw=1.8, ls="-", marker="o", ms=5.5), first))
        items.append((Line2D([], [], color=INK2, lw=1.8, ls="--", marker="o", ms=5.5, mfc="white"), second))
    versions = items[len(models):]
    items = items[:len(models)]
    # Prima riga i modelli, poi i tratti delle versioni e le linee di riferimento (in una riga a parte se sono più d'una).
    rows = [items, versions + list(extra)] if len(extra) < 2 else [items, versions, list(extra)]
    rows = [r for r in rows if r]
    ncol = max(len(r) for r in rows)
    blank = (Line2D([], [], alpha=0), "")
    rows = [r + [blank] * (ncol - len(r)) for r in rows]
    ordered = [rows[r][c] for c in range(ncol) for r in range(len(rows))]
    fig.legend([h for h, _ in ordered], [l for _, l in ordered], loc="lower center", bbox_to_anchor=(0.5, 1.0),
               ncol=ncol, fontsize=12, handlelength=2.6, columnspacing=2.0)


def axes(ax, title, unit, ns, bottom0=True, log=False, label=None):
    ax.set_title(title, fontsize=13, color=INK, pad=8)
    ax.set_xlabel("N bot nella mappa", color=INK2)
    ax.set_ylabel(f"{label} [{unit}]" if label else f"Media ± IC [{unit}]", color=INK2)
    ax.set_xticks(ns)
    ax.tick_params(axis="x", labelsize=10.5)
    if log:
        ax.set_yscale("log")
    elif bottom0:
        ax.set_ylim(bottom=0)
    if not log:
        comma(ax)


def save(fig, out, name):
    fig.tight_layout()
    fig.savefig(os.path.join(out, name + ".pdf"))
    fig.savefig(os.path.join(out, name + ".png"))
    plt.close(fig)


def load_estimate(path, data):
    """Latenza senza attesa di A e B stimata senza registro dei tick; per C coincide con quella end-to-end."""
    for row in csv.DictReader(open(path)):
        for name, ((model, variant), *_rest) in SERIES.items():
            if row["modello"] == model and row["variante"] == variant:
                data.setdefault((name, "senza_attesa_ms"), []).append(
                    (int(row["N"]), float(row["senza_attesa_ms_media"]), float(row["senza_attesa_ms_ic95"])))
    for name in C:
        if (name, "e2e_ms") in data:
            data[(name, "senza_attesa_ms")] = list(data[(name, "e2e_ms")])
    for v in data.values():
        v.sort()


def main():
    args = sys.argv[1:]
    estimate = None
    if "--stima" in args:
        k = args.index("--stima")
        estimate = args[k + 1]
        del args[k:k + 2]
    first_n = 0
    if "--da" in args:
        k = args.index("--da")
        first_n = int(args[k + 1])
        del args[k:k + 2]
    src, out = args[0], args[1]
    att = json.load(open(args[2])) if len(args) > 2 else None
    data = load_csv(src)
    if estimate:
        load_estimate(estimate, data)
    # Si tengono solo i valori di N da first_n in su.
    for k in list(data):
        data[k] = [p for p in data[k] if p[0] >= first_n]
    if att:
        att = {n: v for n, v in att.items() if int(n) >= first_n}
    os.makedirs(out, exist_ok=True)
    style()
    ns = sorted({p[0] for v in data.values() for p in v})
    ref = lambda lab: (Line2D([], [], color=INK2, lw=1.2, ls=":"), lab)
    has = lambda key, names: any((n, key) in data for n in names)
    half = lambda ax: ax.yaxis.set_major_locator(MultipleLocator(0.5))
    five = lambda ax: ax.yaxis.set_major_locator(MultipleLocator(5))

    def by_version(key, unit, name, locator=None, log=False, extra=(), ref_line=None, bottom0=True, label=None, ylim=None, note=None, sizes=None):
        """Due pannelli con lo stesso asse: (a) varianti a raggio e a celle quadrate, (b) a griglia e a celle esagonali.
        Con note si scrive un'indicazione sopra le serie di A e B, utile quando sono schiacciate in basso."""
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(10.4, 3.9), sharey=True)
        for ax, names, title in ((a1, BASE, "(a) Raggio e celle quadrate"), (a2, HEX, "(b) Griglia e celle esagonali")):
            if ref_line is not None:
                ax.axhline(ref_line, color=INK2, lw=1.2, ls=":")
            draw(ax, data, names, key, uniform=True, sizes=sizes); axes(ax, title, unit, ns, log=log, bottom0=bottom0, label=label)
            if locator:
                ax.yaxis.set_major_locator(MultipleLocator(locator))
            if ylim:
                ax.set_ylim(*ylim)
            if note:
                low = max(p[1] for n in names if n[0] in "AB" for p in data.get((n, key), []))
                ax.text(ns[-1], low + 0.04 * ax.get_ylim()[1], note, fontsize=11, color=INK2, va="bottom", ha="right")
        a2.set_ylabel("")
        a2.tick_params(labelleft=True)
        legend(fig, ALL, extra, versions=False); save(fig, out, name)

    def grid2x2(key_top, key_bottom, unit, name, titles, locator=None, ref_top=None, extra=(), ylims=None, label=None):
        """Quattro pannelli: in alto il lato server, in basso il client; a sinistra raggio e celle quadrate, a destra griglia e celle esagonali."""
        fig, axs = plt.subplots(2, 2, figsize=(10.4, 7.4), sharey="row")
        for row, key in enumerate((key_top, key_bottom)):
            for col, names in enumerate((BASE, HEX)):
                ax = axs[row][col]
                if row == 0 and ref_top is not None:
                    ax.axhline(ref_top, color=INK2, lw=1.2, ls=":")
                draw(ax, data, names, key, uniform=True)
                axes(ax, titles[row][col], unit, ns, bottom0=(row == 0), label=label)
                if locator:
                    ax.yaxis.set_major_locator(MultipleLocator(locator[row]))
                if ylims and ylims[row]:
                    ax.set_ylim(*ylims[row])
                ax.tick_params(labelleft=True)
                if col == 1:
                    ax.set_ylabel("")
        legend(fig, ALL, extra, versions=False); save(fig, out, name)

    # Latenza senza l'attesa del tick, un pannello per gruppo di varianti, una tacca ogni 0,5 ms
    if has("senza_attesa_ms", ALL):
        by_version("senza_attesa_ms", "ms", "latenza_senza_attesa", locator=0.5, label="Latenza senza attesa", ylim=(0, 3.5))
    # Le due parti della latenza senza attesa in A e B: dal bot al server e dal server al client
    if has("server_client_ms", AB) and has("bot_server_ms", AB):
        fig, (a1, a2) = plt.subplots(1, 2, figsize=(10.4, 3.9))
        draw(a1, data, AB, "bot_server_ms"); axes(a1, "(a) Dal bot al server", "ms", ns, label="Latenza")
        a1.yaxis.set_major_locator(MultipleLocator(0.1))
        draw(a2, data, AB, "server_client_ms"); axes(a2, "(b) Dal server al client", "ms", ns, label="Latenza"); half(a2)
        legend(fig, AB); save(fig, out, "latenza_parti")

    # Jitter: A e B con la deviazione standard dell'attesa del tick, C a parte per la scala diversa
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10.4, 3.9))
    a1.axhline(T_MS / math.sqrt(12), color=INK2, lw=1.2, ls=":")
    draw(a1, data, AB, "jitter_ms"); axes(a1, "(a) Modelli A e B", "ms", ns, label="Jitter")
    a1.yaxis.set_major_locator(MultipleLocator(1)); a1.set_ylim(10, 17)
    draw(a2, data, C, "jitter_ms"); axes(a2, "(b) Modello C", "ms", ns, label="Jitter"); half(a2)
    legend(fig, ALL, [ref("T/√12 ≈ 14,43 ms")]); save(fig, out, "jitter")

    # Larghezza di banda verso il client
    # Le serie coincidenti hanno simboli di dimensione decrescente (A sotto, C sopra), così si vedono tutte
    NESTED = {"A": 10, "B": 7, "C": 4.5}
    by_version("bandwidth_kib_s", "KiB/s", "banda", locator=50, label="Larghezza di banda", sizes=NESTED)

    # Messaggi ricevuti dal client, in scala lineare
    ab_msg = [p[1] for n in AB for p in data.get((n, "messages_s"), [])]
    note = f"A e B: {round(sum(ab_msg) / len(ab_msg))} msg/s" if ab_msg else None
    by_version("messages_s", "msg/s", "messaggi", locator=1000, label="Messaggi", note=note, sizes=NESTED)

    # CPU dell'host e del client, con una tacca ogni 5 punti percentuali
    grid2x2("cpu_server_pct", "cpu_client_pct", "%", "cpu",
            (("(a) Processo lato server\nraggio e celle quadrate", "(b) Processo lato server\ngriglia e celle esagonali"),
             ("(c) Browser del client\nraggio e celle quadrate", "(d) Browser del client\ngriglia e celle esagonali")),
            locator=(5, 5), ref_top=25, extra=[ref("un core dell'host")], ylims=(None, (55, 65)), label="CPU")

    # Memoria del processo lato server e del browser del client
    if has("ram_server_mb", ALL) or has("ram_client_mb", ALL):
        grid2x2("ram_server_mb", "ram_client_mb", "MiB", "ram",
                (("(a) Processo lato server\nraggio e celle quadrate", "(b) Processo lato server\ngriglia e celle esagonali"),
                 ("(c) Browser del client\nraggio e celle quadrate", "(d) Browser del client\ngriglia e celle esagonali")),
                locator=(10, 50), label="Memoria")

    if att is None:
        return
    att = {int(k): v for k, v in att.items()}

    # Bot ricevuti per tick, misurati e attesi dallo scenario, e loro rapporto
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(10, 3.9))
    for idx, ls in ((0, ":"), (1, "--"), (2, "-.")):
        ax.plot(ns, [att[n][idx] for n in ns], color=INK2, lw=1.2, ls=ls)
    measured = {}
    for name in C:
        measured[name] = [(n, m / 20.0, (e or 0) / 20.0) for n, m, e in data[(name, "messages_s")]]
    # Dimensione media di una voce, dal modello C con lo stesso N: byte per datagramma meno le parentesi.
    entry = {n: bw * 1024.0 / m - 2.0 for (n, bw, _), (_, m, _) in zip(data[("Cq", "bandwidth_kib_s")], data[("Cq", "messages_s")])}
    for name in AB:
        bw = data[(name, "bandwidth_kib_s")]; ms = dict((n, m) for n, m, _ in data[(name, "messages_s")])
        measured[name] = [(n, (b * 1024.0 - ms[n]) / (entry[n] + 1.0) / 20.0, (e or 0) * 1024.0 / (entry[n] + 1.0) / 20.0) for n, b, e in bw]
    draw(ax, {(k, "bots"): v for k, v in measured.items()}, ALL, "bots")
    axes(ax, "(a) Bot ricevuti per tick", "bot", ns, log=True)
    ax.set_ylabel("Bot per tick", color=INK2)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}".replace(".", ",")))
    # Atteso di riferimento: il raggio per to_send, le celle esagonali per la griglia e per C esagoni.
    idx = {"A": 0, "B": 0, "Ag": 2, "Bg": 2, "Cq": 1, "Ch": 2}
    ratio = {(k, "r"): [(n, 100.0 * v / att[n][idx[k]], 0.0) for n, v, _ in pts] for k, pts in measured.items()}
    ax2.axhline(100, color=INK2, lw=1.2, ls=":")
    draw(ax2, ratio, ALL, "r")
    axes(ax2, "(b) Rapporto tra bot ricevuti e attesi", "%", ns, bottom0=False)
    ax2.set_ylabel("Ricevuti / attesi [%]", color=INK2)
    ax2.set_ylim(94, 101)
    legend(fig, ALL, [(Line2D([], [], color=INK2, lw=1.2, ls=":"), "attesi nel raggio"),
                      (Line2D([], [], color=INK2, lw=1.2, ls="--"), "attesi, celle quadrate"),
                      (Line2D([], [], color=INK2, lw=1.2, ls="-."), "attesi, celle esagonali")])
    save(fig, out, "bot_ricevuti")
    json.dump({k: v for k, v in measured.items()}, open(os.path.join(out, "bot_ricevuti.json"), "w"), indent=1)

    # Riduzione con le celle esagonali rispetto alle celle quadrate nel modello C
    fig, ax = plt.subplots(figsize=(7.2, 3.8))
    cols = {"bandwidth_kib_s": ("larghezza di banda verso il client", "#1baf7a", "o"),
            "messages_s": ("messaggi al client", "#0f6e4b", "s"),
            "cpu_server_pct": ("CPU del relay", "#7d55c7", "D")}
    for key, (lab, color, marker) in cols.items():
        q = dict((n, m) for n, m, _ in data[("Cq", key)]); h = dict((n, m) for n, m, _ in data[("Ch", key)])
        ax.plot(ns, [100 * (1 - h[n] / q[n]) for n in ns], color=color, lw=1.8, marker=marker, ms=5.5, label=lab)
    ax.plot(ns, [100 * (1 - att[n][2] / att[n][1]) for n in ns], color=INK2, lw=1.2, ls=":", label="attesa dallo scenario")
    axes(ax, "", "%", ns)
    ax.set_ylabel("Riduzione con celle esagonali [%]", color=INK2)
    ax.set_ylim(0, 20)
    h, l = ax.get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2, fontsize=11.5)
    save(fig, out, "esagoni")


if __name__ == "__main__":
    main()
