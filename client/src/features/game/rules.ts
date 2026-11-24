// Regole di GeMoQuest che non dipendono né dal disegno né dalla rete: misure della mappa,
// percorsi delle guardie, lettura dello stato della partita e classifica.

/** Lato della mappa quadrata, uguale a quello delle prove (1000×1000 pixel). */
export const WORLD_SIZE = 1000;

/** Raggio di visibilità del giocatore, uguale al raggio di interesse delle prove. */
export const TORCH_RADIUS = 140;

/** Gemme di una partita, uguale a GEM_COUNT in server/src/bin/game_bots.rs. */
export const GEM_COUNT = 5;

/** Distanza entro cui una guardia vede un giocatore. */
export const GUARD_DETECT_RADIUS = 70;

/** Velocità delle guardie, in pixel al secondo. */
export const GUARD_SPEED = 90;

export interface Point {
  x: number;
  y: number;
}

/**
 * I percorsi chiusi delle due guardie, una nella parte sinistra e una nella parte destra della
 * mappa. Il giocatore parte dal centro, a più di 70 pixel da entrambi.
 */
export const GUARD_PATHS: Point[][] = [
  [
    { x: 140, y: 200 },
    { x: 325, y: 200 },
    { x: 325, y: 760 },
    { x: 140, y: 760 },
  ],
  [
    { x: 860, y: 260 },
    { x: 675, y: 260 },
    { x: 675, y: 720 },
    { x: 860, y: 720 },
  ],
];

/**
 * Posizione di una guardia all'istante `timeMs` (millisecondi dell'orologio della macchina).
 *
 * La guardia percorre il giro a velocità costante e ripassa dal primo punto ogni volta che il
 * tempo è un multiplo della durata del giro. La posizione dipende solo dall'orario, per cui
 * tutti i client vedono le guardie nello stesso punto senza che vengano trasmesse.
 */
export function guardPosition(path: Point[], timeMs: number, speed: number = GUARD_SPEED): Point {
  const lengths = path.map((p, i) => {
    const q = path[(i + 1) % path.length];
    return Math.hypot(q.x - p.x, q.y - p.y);
  });
  const perimeter = lengths.reduce((a, b) => a + b, 0);
  let s = (((timeMs / 1000) * speed) % perimeter + perimeter) % perimeter;
  for (let i = 0; i < path.length; i++) {
    if (s <= lengths[i] || i === path.length - 1) {
      const p = path[i];
      const q = path[(i + 1) % path.length];
      const f = lengths[i] === 0 ? 0 : Math.min(s / lengths[i], 1);
      return { x: p.x + (q.x - p.x) * f, y: p.y + (q.y - p.y) * f };
    }
    s -= lengths[i];
  }
  return { ...path[0] };
}

/** Vero se una delle guardie vede il punto `p` all'istante `timeMs`. */
export function seenByGuard(p: Point, timeMs: number): boolean {
  return GUARD_PATHS.some((path) => {
    const g = guardPosition(path, timeMs);
    return Math.hypot(g.x - p.x, g.y - p.y) < GUARD_DETECT_RADIUS;
  });
}

/** Stato della partita pubblicato da game-bots sulla traccia state di spatial/{stanza}/match. */
export interface MatchState {
  /** Numero della partita. */
  round: number;
  /** Id delle gemme della partita. */
  gems: string[];
  /** Per ogni gemma raccolta, il giocatore che l'ha presa. */
  collected: Record<string, string>;
  /** Vero quando tutte le gemme sono state raccolte. */
  finished: boolean;
}

/** Legge lo stato della partita; undefined se il testo non ha la forma attesa. */
export function parseMatchState(text: string): MatchState | undefined {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  if (!value || typeof value !== "object") return undefined;
  const { round, gems, collected: claims, finished } = value as Record<string, unknown>;
  if (typeof round !== "number" || !Array.isArray(gems) || typeof finished !== "boolean") return undefined;
  if (!claims || typeof claims !== "object") return undefined;
  const collected: Record<string, string> = {};
  for (const [gem, player] of Object.entries(claims)) {
    if (typeof player === "string") collected[gem] = player;
  }
  return {
    round,
    gems: gems.filter((gem): gem is string => typeof gem === "string"),
    collected,
    finished,
  };
}

/** Classifica della partita: gemme raccolte da ogni giocatore, dalla più alta. */
export function ranking(state: MatchState): { player: string; gems: number }[] {
  const counts = new Map<string, number>();
  for (const player of Object.values(state.collected)) counts.set(player, (counts.get(player) ?? 0) + 1);
  return [...counts.entries()]
    .map(([player, gems]) => ({ player, gems }))
    .sort((a, b) => b.gems - a.gems || a.player.localeCompare(b.player));
}

/** Vincitori: chi ha raccolto più gemme, più di uno in caso di pareggio. */
export function winners(state: MatchState): string[] {
  const table = ranking(state);
  if (table.length === 0) return [];
  return table.filter((row) => row.gems === table[0].gems).map((row) => row.player);
}
