// Raccolte e stato della partita di GeMoQuest.
//
// Il client pubblica le proprie raccolte nel broadcast spatial/{stanza}/collections/{id}, traccia
// "collection": ogni raccolta è un frame ["gem-…","player-…"], con il solo id della gemma e del
// giocatore. Tutti i frame stanno in un solo gruppo, perché i frame di un gruppo arrivano tutti
// e in ordine, mentre un gruppo superato da uno più recente può essere saltato.
//
// Il programma game-bots tiene il registro e pubblica lo stato della partita nel broadcast
// spatial/{stanza}/match, traccia "state": numero della partita, gemme, chi le ha raccolte e
// se la partita è finita. Il client legge solo l'ultimo stato.

import * as Moq from "@moq/net";
import { type MatchState, parseMatchState } from "../features/game/rules";
import { DEFAULT_RELAY_URL, connectRelay } from "./relay";

const decoder = new TextDecoder();

/** Attesa prima di riprovare a leggere lo stato, per esempio se game-bots non è ancora attivo. */
const RETRY_MS = 1000;

export interface MatchOptions {
  roomId: string;
  playerId: string;
  /** Chiamata a ogni nuovo stato della partita. */
  onState: (state: MatchState) => void;
  relayUrl?: string;
}

/**
 * Si collega al relay, pubblica il broadcast delle raccolte e legge lo stato della partita.
 * Restituisce la funzione per raccogliere una gemma e quella che chiude tutto.
 */
export async function joinMatch({ roomId, playerId, onState, relayUrl = DEFAULT_RELAY_URL }: MatchOptions) {
  const connection = await connectRelay(relayUrl);
  let stopped = false;

  const broadcast = new Moq.Broadcast.Producer();
  connection.publish(Moq.Path.from("spatial", roomId, "collections", playerId), broadcast);
  const track = broadcast.createTrack("collection");
  const group = track.appendGroup();

  // Legge l'ultimo stato finché la pagina resta aperta; se la traccia si chiude o non c'è
  // ancora, riprova dopo un secondo.
  void (async () => {
    while (!stopped) {
      const stateTrack = connection.consume(Moq.Path.from("spatial", roomId, "match")).subscribe("state");
      try {
        for (;;) {
          const frame = await stateTrack.readFrame();
          if (frame === undefined || stopped) break;
          const state = parseMatchState(decoder.decode(frame.payload));
          if (state) onState(state);
        }
      } catch {
        // Traccia chiusa o non ancora annunciata: si riprova sotto.
      } finally {
        stateTrack.close();
      }
      if (!stopped) await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
    }
  })();

  return {
    /** Pubblica la raccolta della gemma `gemId`. */
    claim(gemId: string) {
      if (!stopped) group.writeJson([gemId, playerId]);
    },
    stop() {
      stopped = true;
      try {
        group.close();
        track.close();
        broadcast.close();
        connection.close();
      } catch {
        // La connessione poteva essere già chiusa.
      }
    },
  };
}
