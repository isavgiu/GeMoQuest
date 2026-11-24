import assert from 'node:assert/strict';
import test from 'node:test';
import { loadModule } from './load.mjs';

const rules = await loadModule('features/game/rules.ts');
const { GUARD_PATHS, GUARD_SPEED, WORLD_SIZE, guardPosition, seenByGuard, parseMatchState, ranking, winners } = rules;

const perimeter = (path) =>
  path.reduce((sum, p, i) => sum + Math.hypot(path[(i + 1) % path.length].x - p.x, path[(i + 1) % path.length].y - p.y), 0);

test('Una guardia percorre il giro a velocità costante e dipende solo dall’orario', () => {
  const path = GUARD_PATHS[0];
  const period = (perimeter(path) / GUARD_SPEED) * 1000;
  assert.deepEqual(guardPosition(path, 0), path[0]);
  // Dopo il primo lato è sul secondo punto, dopo un giro intero di nuovo sul primo.
  const firstSide = (Math.hypot(path[1].x - path[0].x, path[1].y - path[0].y) / GUARD_SPEED) * 1000;
  const p1 = guardPosition(path, firstSide);
  assert.ok(Math.abs(p1.x - path[1].x) < 1e-6 && Math.abs(p1.y - path[1].y) < 1e-6);
  const back = guardPosition(path, 1762460000000 + period);
  const now = guardPosition(path, 1762460000000);
  assert.ok(Math.abs(back.x - now.x) < 1e-6 && Math.abs(back.y - now.y) < 1e-6);
  // Lo stesso istante dà lo stesso punto, su qualunque client.
  assert.deepEqual(guardPosition(path, 1762460012345), guardPosition(path, 1762460012345));
});

test('Le guardie restano sul loro percorso, dentro la mappa', () => {
  for (const path of GUARD_PATHS) {
    const xs = path.map((p) => p.x), ys = path.map((p) => p.y);
    for (let t = 0; t < 60000; t += 37) {
      const g = guardPosition(path, t);
      assert.ok(g.x >= Math.min(...xs) - 1e-9 && g.x <= Math.max(...xs) + 1e-9);
      assert.ok(g.y >= Math.min(...ys) - 1e-9 && g.y <= Math.max(...ys) + 1e-9);
      assert.ok(g.x > 0 && g.x < WORLD_SIZE && g.y > 0 && g.y < WORLD_SIZE);
    }
  }
});

test('Il centro, da cui parte il giocatore, non è mai visto; vicino a una guardia sì', () => {
  for (let t = 0; t < 60000; t += 50) assert.equal(seenByGuard({ x: WORLD_SIZE / 2, y: WORLD_SIZE / 2 }, t), false);
  const g = guardPosition(GUARD_PATHS[1], 5000);
  assert.equal(seenByGuard({ x: g.x + 60, y: g.y }, 5000), true);
  assert.equal(seenByGuard({ x: g.x + 75, y: g.y }, 5000), false);
});

test('Stato della partita, classifica e vincitori', () => {
  const text = JSON.stringify({
    round: 2,
    gems: ['gem-2-0', 'gem-2-1', 'gem-2-2', 'gem-2-3', 'gem-2-4'],
    collected: { 'gem-2-0': 'player-b', 'gem-2-1': 'player-a', 'gem-2-3': 'player-b' },
    finished: false,
  });
  const state = parseMatchState(text);
  assert.equal(state.round, 2);
  assert.equal(state.gems.length, 5);
  assert.deepEqual(ranking(state), [{ player: 'player-b', gems: 2 }, { player: 'player-a', gems: 1 }]);
  assert.deepEqual(winners(state), ['player-b']);
  // Pareggio: vincono entrambi.
  state.collected['gem-2-4'] = 'player-a';
  assert.deepEqual(winners(state), ['player-a', 'player-b']);
  assert.deepEqual(winners({ round: 1, gems: [], collected: {}, finished: false }), []);
  assert.equal(parseMatchState('rotto'), undefined);
  assert.equal(parseMatchState('{"round":1}'), undefined);
});
