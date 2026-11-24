import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule } from './load.mjs';

const { hexCoordinates, hexCell, hexCellsInRadius, hexVertices } = await loadModule('network/spatial.ts');
const SIZE = 140;

test('Con il cerchio centrato in una cella: la cella e le sei adiacenti', () => {
  assert.equal(hexCellsInRadius(0, 0, SIZE, SIZE).length, 7);
});

test('Centri e punti interni vanno nella cella giusta, anche fuori dalla mappa', () => {
  for (let q = -10; q <= 10; q++) {
    for (let r = -10; r <= 10; r++) {
      const x = ((1.5 * SIZE) / Math.sqrt(3)) * q;
      const y = SIZE * (r + q / 2);
      assert.deepEqual(hexCoordinates(x, y, SIZE), [q, r]);
      for (const v of hexVertices(q, r, SIZE)) {
        assert.equal(hexCell(x + (v.x - x) * 0.999, y + (v.y - y) * 0.999, SIZE), `hex-${q}-${r}`);
      }
    }
  }
});

test('Le celle scelte coprono tutto il cerchio, per centri casuali, sui bordi e sui vertici', () => {
  let seed = 123;
  const random = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed / 2 ** 32;
  };
  const centers = [{ x: 0, y: 0 }, ...hexVertices(0, 0, SIZE), { x: 0, y: 70 }, { x: 1000, y: 1000 }];
  for (let i = 0; i < 250; i++) centers.push({ x: random() * 1400 - 200, y: random() * 1400 - 200 });
  for (const { x, y } of centers) {
    const cells = new Set(hexCellsInRadius(x, y, SIZE, SIZE));
    for (let i = 0; i < 1200; i++) {
      const angle = (i * Math.PI * 2) / 1200;
      // Un punto sulla circonferenza e uno a caso dentro il cerchio.
      for (const radius of [SIZE, SIZE * Math.sqrt(random())]) {
        const cell = hexCell(x + radius * Math.cos(angle), y + radius * Math.sin(angle), SIZE);
        assert(cells.has(cell), `punto scoperto con centro ${x}, ${y}`);
      }
    }
  }
});

test('Da 7 a 9 celle per cerchio, in media circa 8,6', () => {
  let total = 0;
  let min = Infinity;
  let max = 0;
  const samples = 2000;
  for (let i = 0; i < samples; i++) {
    const n = hexCellsInRadius((i * 7.31) % 1000, (i * 3.77) % 1000, SIZE, SIZE).length;
    total += n;
    min = Math.min(min, n);
    max = Math.max(max, n);
  }
  assert.equal(min, 7);
  assert.equal(max, 9);
  assert(Math.abs(total / samples - 8.6) < 0.15, `media ${total / samples}`);
});
