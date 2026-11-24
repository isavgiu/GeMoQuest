// Formato dei messaggi di posizione dei modelli A, B e C.
//
// Un messaggio è un array JSON di voci e ogni voce è a sua volta un array [id, x, y, t], dove t
// è l'istante di invio in millisecondi: `[["e12",431.5,220.25,1762460000123.4]]`. Lo stesso
// formato è scritto dai programmi Rust (position_entry in server/src/lib.rs).
//
// Nei modelli A e B il server manda anche voci di rimozione con il solo id, `["e12"]`: l'entità
// è uscita dal gioco e va tolta dalla mappa (removal_entry in server/src/aoi.rs).

/** Una posizione letta da un messaggio, come la usano il registratore e il disegno. */
export interface PositionUpdate {
  id: string;
  x: number;
  y: number;
  t: number;
}

/** Voce di posizione [id, x, y, t] da mandare. */
export function positionEntry(id: string, x: number, y: number, t: number): [string, number, number, number] {
  return [id, x, y, t];
}

/**
 * Posizioni contenute in un messaggio. Restituisce undefined se il messaggio non è un array;
 * una voce che non è [testo, numero, numero, numero] si salta.
 */
export function readPositions(text: string): PositionUpdate[] | undefined {
  const items: unknown = JSON.parse(text);
  if (!Array.isArray(items)) return undefined;
  const positions: PositionUpdate[] = [];
  for (const item of items) {
    if (!Array.isArray(item) || item.length !== 4) continue;
    const [id, x, y, t] = item;
    if (typeof id === "string" && Number.isFinite(x) && Number.isFinite(y) && Number.isFinite(t)) {
      positions.push({ id, x, y, t });
    }
  }
  return positions;
}

/**
 * Id delle entità da togliere contenuti in un messaggio, cioè delle voci di rimozione [id].
 * Restituisce una lista vuota se il messaggio non è un array o non ne contiene.
 */
export function readRemovals(text: string): string[] {
  const items: unknown = JSON.parse(text);
  if (!Array.isArray(items)) return [];
  const removed: string[] = [];
  for (const item of items) {
    if (Array.isArray(item) && item.length === 1 && typeof item[0] === "string") removed.push(item[0]);
  }
  return removed;
}
