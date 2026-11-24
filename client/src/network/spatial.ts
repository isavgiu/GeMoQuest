// Celle esagonali della variante esagoni del modello C, uguali a quelle di server/src/spatial.rs.
//
// Gli esagoni sono flat-top (un lato in alto e uno in basso). La distanza fra i centri di due
// celle adiacenti vale cellSize (140, come il raggio del client) e il lato vale cellSize / √3.
// Una cella si identifica con le coordinate assiali (q, r) e si chiama `hex-q-r`; il centro
// della cella (q, r) è (1,5 · lato · q, cellSize · (r + q / 2)).

/**
 * Coordinate assiali (q, r) della cella che contiene il punto (x, y). Si arrotonda in
 * coordinate cubiche con floor(v + 0,5), come in spatial.rs, così client e bot danno sempre lo
 * stesso nome alla stessa cella, anche sui bordi.
 */
export function hexCoordinates(x: number, y: number, cellSize: number): [number, number] {
  const side = cellSize / Math.sqrt(3);
  const q = (2 * x) / (3 * side);
  const r = (-x / 3 + (Math.sqrt(3) * y) / 3) / side;
  const s = -q - r;
  let rq = Math.floor(q + 0.5);
  let rr = Math.floor(r + 0.5);
  const rs = Math.floor(s + 0.5);
  const dq = Math.abs(rq - q);
  const dr = Math.abs(rr - r);
  const ds = Math.abs(rs - s);
  if (dq > dr && dq > ds) rq = -rr - rs;
  else if (dr > ds) rr = -rq - rs;
  return [rq, rr];
}

/** Nome della cella che contiene il punto (x, y). */
export function hexCell(x: number, y: number, cellSize: number): string {
  const [q, r] = hexCoordinates(x, y, cellSize);
  return `hex-${q}-${r}`;
}

/** I sei vertici della cella (q, r). */
export function hexVertices(q: number, r: number, cellSize: number): { x: number; y: number }[] {
  const side = cellSize / Math.sqrt(3);
  const cx = 1.5 * side * q;
  const cy = cellSize * (r + q / 2);
  return Array.from({ length: 6 }, (_, i) => ({
    x: cx + side * Math.cos((i * Math.PI) / 3),
    y: cy + side * Math.sin((i * Math.PI) / 3),
  }));
}

/**
 * Le celle che il cerchio di centro (x, y) e raggio `radius` interseca: la cella che contiene il
 * centro e ogni cella con almeno un lato a distanza non superiore al raggio. Con raggio uguale a
 * cellSize sono da 7 a 9, in media 8,6, e coprono circa 2,4 volte l'area del cerchio (le 9 celle
 * quadrate del modello C ne coprono 2,9). Le celle contengono anche bot fuori dal raggio:
 * il disegno della pagina li scarta.
 */
export function hexCellsInRadius(x: number, y: number, radius: number, cellSize: number): string[] {
  const side = cellSize / Math.sqrt(3);
  const [ownQ, ownR] = hexCoordinates(x, y, cellSize);
  const cells: string[] = [];
  // Intervallo di q e r che contiene sicuramente tutte le celle vicine.
  const minQ = Math.floor((x - radius - side) / (1.5 * side));
  const maxQ = Math.ceil((x + radius + side) / (1.5 * side));
  for (let q = minQ; q <= maxQ; q++) {
    const minR = Math.floor((y - radius - cellSize / 2) / cellSize - q / 2);
    const maxR = Math.ceil((y + radius + cellSize / 2) / cellSize - q / 2);
    for (let r = minR; r <= maxR; r++) {
      const vertices = hexVertices(q, r, cellSize);
      // Distanza dal centro del cerchio a ciascun lato, come segmento.
      const intersects =
        (q === ownQ && r === ownR) ||
        vertices.some((a, i) => {
          const b = vertices[(i + 1) % 6];
          const dx = b.x - a.x;
          const dy = b.y - a.y;
          const t = Math.max(0, Math.min(1, ((x - a.x) * dx + (y - a.y) * dy) / (dx * dx + dy * dy)));
          return Math.hypot(x - a.x - t * dx, y - a.y - t * dy) <= radius + 1e-9;
        });
      if (intersects) cells.push(`hex-${q}-${r}`);
    }
  }
  return cells;
}
