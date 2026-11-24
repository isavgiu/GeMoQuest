// GeMoQuest: i giocatori della stessa stanza raccolgono cinque gemme condivise evitando due
// guardie. Basta essere visti da una delle due per essere eliminati.
//
// Non c'è un server di gioco. Ogni client muove il proprio giocatore, calcola le guardie
// dall'orario (rules.ts) e controlla da solo se viene visto. Attraverso il relay MoQ:
// - pubblica la propria posizione nella cella in cui si trova e riceve solo le celle intorno a
//   sé (cells.ts), dove trova gli altri giocatori e le gemme;
// - pubblica le proprie raccolte e legge lo stato della partita (match.ts), tenuto dal
//   programma game-bots (server/src/bin/game_bots.rs), che pubblica anche le gemme.
//
// Quando tutte le gemme sono state raccolte la partita finisce per tutti e vince chi ne ha
// prese di più. Un giocatore eliminato smette di pubblicare e sparisce dalle mappe degli
// altri; se il client cade, il relay se ne accorge allo scadere del suo timeout di inattività.

import { useEffect, useRef, useState } from "react";
import kaplay from "kaplay";
import type { GameObj, OpacityComp, OutlineComp, PosComp } from "kaplay";
import { CELL_MARGIN, DEFAULT_ROOM_ID, publishPositionInCell, subscribeNearby } from "../../network/cells";
import { joinMatch } from "../../network/match";
import {
  GEM_COUNT,
  GUARD_DETECT_RADIUS,
  GUARD_PATHS,
  type MatchState,
  TORCH_RADIUS,
  WORLD_SIZE,
  guardPosition,
  ranking,
  seenByGuard,
  winners,
} from "./rules";

// Velocità del giocatore (pixel al secondo) e opacità di ciò che sta fuori dalla torcia.
const PLAYER_SPEED = 220;
const DARK_OPACITY = 0.05;
const decoder = new TextDecoder();

// Schermata mostrata: iniziale, partita in corso, eliminazione o fine della partita.
type Screen = "start" | "playing" | "eliminated" | "ended";

/** La scheda "Gioco": mappa, giocatore, gemme, guardie e altri giocatori. */
export function GameCanvas() {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const startRef = useRef<() => void>(() => {});
  const [screen, setScreen] = useState<Screen>("start");
  const [match, setMatch] = useState<MatchState | undefined>();
  // Stato con cui è finita l'ultima partita giocata, per la schermata di fine partita.
  const [result, setResult] = useState<MatchState | undefined>();
  const [eliminatedRound, setEliminatedRound] = useState(0);
  const [netError, setNetError] = useState(false);
  // Id casuale del proprio giocatore, usato come nome delle sue tracce.
  const [myPlayerId] = useState(() => `player-${Math.random().toString(36).slice(2, 10)}`);

  // Tutto il gioco vive in questo effetto, che parte quando la scheda viene aperta e si chiude
  // quando si cambia scheda.
  useEffect(() => {
    if (!canvasRef.current) return;

    const k = kaplay({
      canvas: canvasRef.current,
      width: WORLD_SIZE,
      height: WORLD_SIZE,
      background: "#1c2333",
      global: false,
      crisp: true,
    });

    // Il prato su cui si muove il giocatore.
    k.add([
      k.rect(WORLD_SIZE - 40, WORLD_SIZE - 40),
      k.pos(20, 20),
      k.color(35, 54, 45),
      k.outline(2, k.rgb(70, 110, 90)),
    ]);

    // Il giocatore (cerchio arancione) e il bordo della sua torcia, nascosti fuori dalla partita.
    const center = () => k.vec2(WORLD_SIZE / 2, WORLD_SIZE / 2);
    const player = k.add([
      k.circle(16),
      k.pos(center()),
      k.anchor("center"),
      k.color(217, 119, 87),
      k.scale(),
      k.opacity(0),
      k.area(),
      "player",
    ]);
    const torchRing = k.add([
      k.pos(player.pos.x, player.pos.y),
      k.circle(TORCH_RADIUS, { fill: false }),
      k.anchor("center"),
      k.outline(1, k.rgb(90, 95, 120)),
      k.opacity(0),
    ]);

    // Le due guardie, con il cerchio di avvistamento. La posizione viene dall'orario.
    type GuardObj = { obj: GameObj<PosComp | OpacityComp>; ring: GameObj<PosComp | OutlineComp | OpacityComp> };
    const guards: GuardObj[] = GUARD_PATHS.map((path) => ({
      obj: k.add([k.circle(16), k.pos(path[0].x, path[0].y), k.anchor("center"), k.color(170, 70, 95), k.opacity(DARK_OPACITY)]),
      ring: k.add([
        k.pos(path[0].x, path[0].y),
        k.circle(GUARD_DETECT_RADIUS, { fill: false }),
        k.anchor("center"),
        k.outline(2, k.rgb(150, 60, 70)),
        k.opacity(DARK_OPACITY),
      ]),
    }));

    // Gemme e altri giocatori ricevuti dalle celle intorno.
    type Drawn = GameObj<PosComp | OpacityComp>;
    const gems = new Map<string, Drawn>();
    const otherPlayers = new Map<string, Drawn>();

    // Stato locale: schermata, ultimo stato della partita, partita giocata e gemme toccate.
    let phase: Screen = "start";
    let state: MatchState | undefined;
    let myRound = 0;
    const claimed = new Set<string>();

    // Una gemma si disegna solo se è della partita in corso e nessuno l'ha ancora presa.
    const gemAvailable = (id: string) =>
      state !== undefined && state.gems.includes(id) && state.collected[id] === undefined && !claimed.has(id);

    function removeGem(id: string) {
      gems.get(id)?.destroy();
      gems.delete(id);
    }

    function clearMap() {
      for (const id of [...gems.keys()]) removeGem(id);
      for (const dot of otherPlayers.values()) dot.destroy();
      otherPlayers.clear();
    }

    // Una posizione ricevuta dalle celle: dall'id si capisce se è una gemma o un altro giocatore.
    function onEntityPosition(entity: { id: string; x: number; y: number }) {
      if (phase !== "playing") return;
      if (entity.id.startsWith("gem-")) {
        if (!gemAvailable(entity.id)) return;
        let gem = gems.get(entity.id);
        if (!gem) {
          gem = k.add([
            k.rect(14, 14),
            k.pos(entity.x, entity.y),
            k.anchor("center"),
            k.color(242, 201, 76),
            k.opacity(DARK_OPACITY),
            k.area(),
            "collectible",
            { gemId: entity.id },
          ]);
          gems.set(entity.id, gem);
        }
        gem.pos.x = entity.x;
        gem.pos.y = entity.y;
        return;
      }
      if (entity.id.startsWith("player-")) {
        let dot = otherPlayers.get(entity.id);
        if (!dot) {
          dot = k.add([k.circle(14), k.pos(entity.x, entity.y), k.anchor("center"), k.color(120, 170, 220), k.opacity(DARK_OPACITY)]);
          otherPlayers.set(entity.id, dot);
        }
        dot.pos.x = entity.x;
        dot.pos.y = entity.y;
      }
    }

    // Il relay ha ritirato l'annuncio: un giocatore eliminato o caduto, o una gemma raccolta.
    function onEntityRemoved(entityId: string) {
      if (entityId.startsWith("player-")) {
        otherPlayers.get(entityId)?.destroy();
        otherPlayers.delete(entityId);
        return;
      }
      removeGem(entityId);
    }

    let stopSubscription: () => void = () => {};
    let stopPublish: () => void = () => {};
    let matchHandle: { claim: (gemId: string) => void; stop: () => void } | undefined;
    let cancelled = false;

    // Nuovo stato della partita: si tolgono le gemme raccolte e, se la partita giocata è finita
    // o ne è cominciata un'altra, si torna alla schermata di fine partita.
    function onState(next: MatchState) {
      const previous = state;
      state = next;
      setMatch(next);
      for (const id of [...gems.keys()]) if (!gemAvailable(id)) removeGem(id);
      if (phase === "playing" && (next.finished || next.round !== myRound)) {
        setResult(next.round === myRound ? next : previous);
        leave("ended");
      }
    }

    joinMatch({ roomId: DEFAULT_ROOM_ID, playerId: myPlayerId, onState })
      .then((handle) => {
        if (cancelled) handle.stop();
        else matchHandle = handle;
      })
      .catch(() => {
        if (!cancelled) setNetError(true);
      });

    // Iscrizione alle celle intorno al giocatore (3×3 celle da 140, stream).
    function startSubscription() {
      subscribeNearby({
        roomId: DEFAULT_ROOM_ID,
        localId: myPlayerId,
        viewer: () => player.pos,
        viewRadius: TORCH_RADIUS,
        margin: CELL_MARGIN,
        onPosition: (payload) => {
          const entities: unknown = JSON.parse(decoder.decode(payload));
          if (!Array.isArray(entities)) return;
          for (const entity of entities) {
            if (entity && typeof entity.id === "string" && Number.isFinite(entity.x) && Number.isFinite(entity.y)) {
              onEntityPosition(entity);
            }
          }
        },
        onRemove: onEntityRemoved,
      })
        .then((stop) => {
          if (cancelled || phase !== "playing") stop();
          else stopSubscription = stop;
        })
        .catch(() => {
          if (!cancelled) setNetError(true);
        });
    }

    // Pubblicazione della posizione del proprio giocatore, 10 volte al secondo.
    function startPublishing() {
      publishPositionInCell(DEFAULT_ROOM_ID, myPlayerId, () => player.pos)
        .then((stop) => {
          if (cancelled || phase !== "playing") stop();
          else stopPublish = stop;
        })
        .catch(() => {
          if (!cancelled) setNetError(true);
        });
    }

    // Entra nella partita in corso, se ce n'è una e il giocatore non ne è già stato eliminato.
    function start() {
      if (phase === "playing" || !state || state.finished) return;
      myRound = state.round;
      claimed.clear();
      phase = "playing";
      player.pos = center();
      player.opacity = 1;
      torchRing.opacity = 0.35;
      startPublishing();
      startSubscription();
      setScreen("playing");
    }
    startRef.current = start;

    // Esce dalla partita: smette di pubblicare (gli altri tolgono il giocatore dalla mappa) e di
    // ricevere le celle, e mostra la schermata di eliminazione o di fine partita.
    function leave(next: "eliminated" | "ended") {
      phase = next;
      stopPublish();
      stopPublish = () => {};
      stopSubscription();
      stopSubscription = () => {};
      clearMap();
      player.opacity = 0;
      torchRing.opacity = 0;
      if (next === "eliminated") setEliminatedRound(myRound);
      setScreen(next);
    }

    // Il giocatore tocca una gemma: la raccolta si pubblica e la gemma sparisce subito. Il
    // contatore cambia quando arriva lo stato con la raccolta registrata.
    player.onCollide("collectible", (hit) => {
      if (phase !== "playing") return;
      const gemId = (hit as unknown as { gemId: string }).gemId;
      if (!gemAvailable(gemId)) return;
      claimed.add(gemId);
      matchHandle?.claim(gemId);
      removeGem(gemId);
    });

    // A ogni fotogramma: guardie, movimento del giocatore, visibilità e avvistamento.
    k.onUpdate(() => {
      const now = Date.now();
      GUARD_PATHS.forEach((path, i) => {
        const g = guardPosition(path, now);
        guards[i].obj.pos = k.vec2(g.x, g.y);
        guards[i].ring.pos = k.vec2(g.x, g.y);
        const visible = phase === "playing" && player.pos.dist(guards[i].obj.pos) < TORCH_RADIUS;
        guards[i].obj.opacity = visible ? 1 : DARK_OPACITY;
        guards[i].ring.opacity = visible ? 0.45 : DARK_OPACITY;
      });
      if (phase !== "playing") return;

      // Direzione dai tasti WASD o dalle frecce; il giocatore resta dentro il prato.
      const dir = k.vec2(0, 0);
      if (k.isKeyDown("left") || k.isKeyDown("a")) dir.x -= 1;
      if (k.isKeyDown("right") || k.isKeyDown("d")) dir.x += 1;
      if (k.isKeyDown("up") || k.isKeyDown("w")) dir.y -= 1;
      if (k.isKeyDown("down") || k.isKeyDown("s")) dir.y += 1;
      if (dir.x !== 0 || dir.y !== 0) {
        player.pos = player.pos.add(dir.unit().scale(PLAYER_SPEED * k.dt()));
        player.scale = k.vec2(1, 1 - Math.abs(Math.sin(k.time() * 12)) * 0.12);
      } else {
        player.scale = k.vec2(1, 1);
      }
      player.pos.x = k.clamp(player.pos.x, 36, WORLD_SIZE - 36);
      player.pos.y = k.clamp(player.pos.y, 36, WORLD_SIZE - 36);
      torchRing.pos = player.pos.clone();

      // Gemme e altri giocatori si vedono solo dentro la torcia.
      for (const gem of gems.values()) gem.opacity = player.pos.dist(gem.pos) < TORCH_RADIUS ? 1 : DARK_OPACITY;
      for (const dot of otherPlayers.values()) dot.opacity = player.pos.dist(dot.pos) < TORCH_RADIUS ? 1 : DARK_OPACITY;

      // Basta una delle due guardie per essere eliminati.
      if (seenByGuard(player.pos, now)) leave("eliminated");
    });

    // Chiusura della scheda: si fermano partita, iscrizione, pubblicazione e motore di gioco.
    return () => {
      cancelled = true;
      stopSubscription();
      stopPublish();
      matchHandle?.stop();
      k.quit();
    };
  }, [myPlayerId]);

  // Nella schermata di fine partita si mostra il risultato, altrove la partita in corso.
  const shown = screen === "ended" ? result : match;
  const table = shown ? ranking(shown) : [];
  const name = (player: string) => (player === myPlayerId ? "tu" : `giocatore ${player.slice(-4)}`);
  const myGems = match ? (ranking(match).find((row) => row.player === myPlayerId)?.gems ?? 0) : 0;
  const remaining = match ? match.gems.filter((gem) => match.collected[gem] === undefined).length : GEM_COUNT;
  const canPlay = match !== undefined && !match.finished && match.round !== eliminatedRound;

  let headline = "GeMoQuest";
  if (screen === "eliminated") headline = "Una guardia ti ha vista: sei eliminata";
  if (screen === "ended" && result) {
    const best = winners(result);
    headline = best.length === 0 ? "Partita finita" : `Partita finita, vince ${best.map(name).join(" e ")}`;
  }
  let note = "Raccogli più gemme degli altri senza farti vedere dalle due guardie.";
  if (netError) note = "Connessione al relay non riuscita.";
  else if (!match) note = "In attesa dello stato della partita (serve game-bots attivo).";
  else if (match.finished) note = "La prossima partita comincia tra pochi secondi.";
  else if (match.round === eliminatedRound) note = "Potrai giocare dalla prossima partita.";

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
      <div style={{ display: "flex", justifyContent: "space-between", fontSize: 13, color: "#b7bcd6", flexWrap: "wrap", gap: 6 }}>
        <span>
          💎 le tue gemme: {myGems} · gemme rimaste: {remaining}/{GEM_COUNT}
          {match ? ` · partita ${match.round}` : ""}
        </span>
        <span style={{ color: "#8f97b3" }}>WASD/frecce · la torcia mostra solo ciò che hai intorno</span>
      </div>

      <div style={{ position: "relative", display: "inline-block", alignSelf: "flex-start" }}>
        <canvas
          ref={canvasRef}
          style={{ borderRadius: 8, display: "block", maxWidth: "100%", maxHeight: "75vh", width: "auto", height: "auto" }}
        />
        {screen !== "playing" && (
          <div
            style={{
              position: "absolute",
              inset: 0,
              display: "flex",
              flexDirection: "column",
              alignItems: "center",
              justifyContent: "center",
              gap: 12,
              padding: 16,
              textAlign: "center",
              background: "rgba(18,20,28,0.78)",
              borderRadius: 8,
              color: "#d7dbee",
            }}
          >
            <span style={{ fontSize: 22, fontWeight: 700, color: screen === "eliminated" ? "#e8677a" : "#f2c94c" }}>{headline}</span>
            <span style={{ fontSize: 13, color: "#8f97b3" }}>{note}</span>
            {table.length > 0 && (
              <ol style={{ margin: 0, paddingLeft: 20, fontSize: 14, textAlign: "left" }}>
                {table.map((row) => (
                  <li key={row.player}>
                    {name(row.player)}: {row.gems} {row.gems === 1 ? "gemma" : "gemme"}
                  </li>
                ))}
              </ol>
            )}
            <button
              onClick={() => startRef.current()}
              disabled={!canPlay}
              style={{
                padding: "8px 18px",
                borderRadius: 6,
                border: "1px solid #3a4160",
                background: canPlay ? "#d97757" : "#3a4160",
                color: "#12141c",
                fontWeight: 600,
                cursor: canPlay ? "pointer" : "default",
              }}
            >
              Gioca
            </button>
          </div>
        )}
      </div>
    </div>
  );
}
