import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = process.env.PORT || 8787;

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".svg": "image/svg+xml",
  ".webp": "image/webp",
  ".ico": "image/x-icon",
  ".pdf": "application/pdf",
  ".txt": "text/plain; charset=utf-8",
  ".woff2": "font/woff2",
  ".woff": "font/woff"
};

function serveStaticFile(req, res) {
  if (req.method !== "GET" && req.method !== "HEAD") {
    res.writeHead(405, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Méthode non autorisée");
    return;
  }

  const rawPath = (req.url || "/").split("?")[0];
  let decodedPath;
  try {
    decodedPath = decodeURIComponent(rawPath);
  } catch {
    res.writeHead(400, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("URL invalide");
    return;
  }

  if (decodedPath === "/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, service: "lexicartes-ws" }));
    return;
  }

  const relativePath = decodedPath === "/" ? "index.html" : decodedPath.replace(/^\/+/, "");
  const rootDir = path.resolve(__dirname);
  const filePath = path.resolve(rootDir, relativePath);

  if (filePath !== rootDir && !filePath.startsWith(rootDir + path.sep)) {
    res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Accès refusé");
    return;
  }

  fs.stat(filePath, (statErr, stats) => {
    if (statErr || !stats.isFile()) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Fichier introuvable");
      return;
    }

    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, {
      "Content-Type": MIME_TYPES[ext] || "application/octet-stream",
      "Cache-Control": ext === ".html" ? "no-cache" : "public, max-age=3600"
    });

    if (req.method === "HEAD") {
      res.end();
      return;
    }

    fs.createReadStream(filePath).pipe(res);
  });
}

const server = http.createServer(serveStaticFile);

const wss = new WebSocketServer({ server });
const rooms = new Map();

const uid = (len = 6) =>
  crypto.randomBytes(len).toString("base64url").slice(0, len).toUpperCase();

function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

const DECK_CFG = [
  ["E", 12, 1], ["S", 6, 1], ["A", 6, 1], ["N", 5, 1], ["I", 5, 1], ["T", 5, 1],
  ["R", 5, 1], ["U", 5, 1], ["L", 4, 1], ["O", 2, 2], ["D", 2, 1], ["C", 2, 3],
  ["P", 2, 3], ["M", 2, 3], ["Q", 1, 8], ["V", 1, 4], ["G", 1, 3], ["F", 1, 4],
  ["B", 1, 4], ["H", 1, 4], ["X", 1, 10], ["Y", 1, 10], ["J", 1, 8], ["Z", 1, 10],
  ["K", 1, 10], ["W", 1, 10]
];

const VAL_MAP = Object.fromEntries(DECK_CFG.map(([l, , v]) => [l, v]));

function buildDeck() {
  const deck = [];
  for (const [letter, freq, val] of DECK_CFG) {
    for (let i = 1; i <= freq; i++) {
      deck.push({
        id: `${letter}-${i}`,
        letter,
        isJoker: false,
        baseValue: val,
        pts: val,
        assignedLetter: null
      });
    }
  }
  for (let j = 1; j <= 2; j++) {
    deck.push({
      id: `JOKER-${j}`,
      letter: null,
      isJoker: true,
      baseValue: 0,
      pts: 0,
      assignedLetter: null
    });
  }
  return shuffle(deck);
}

function buildTapisTextureSlots() {
  return Array.from({ length: 8 }, (_, idx) => ({
    id: `TAPIS-TEX-${idx + 1}`,
    slot: idx + 1,
    isTextureBack: true
  }));
}

function createRoom(hostName, maxPlayers = 4, mode = "solo") {
  const id = uid(5);
  const room = {
    id,
    version: 1,
    phase: "lobby", // "lobby" | "ready_to_deal" | "playing" | "round_end" | "ended"
    maxPlayers: Math.min(4, Math.max(2, Number(maxPlayers) || 4)),
    mode, // "solo" | "teams"
    dealerIndex: 0,
    turnIndex: 0,
    round: 1,
    cycleTriggerSeat: null,
    cycleNotice: null,
    deck: [],
    table: [],
    tableFaceDown: false,
    discard: [],
    boardWords: [],
    lastWord: null,
    players: [] // { token, name, seat, team, hand, score, connected, ready, ws }
  };
  rooms.set(id, room);
  return room;
}

function getEffectiveDealerIndex(room) {
  if (!room.players.length) return 0;
  const dealer = room.players[room.dealerIndex];
  if (dealer && dealer.connected) return room.dealerIndex;
  return 0;
}

function canDealOrNextRound(room, seat) {
  return seat === getEffectiveDealerIndex(room);
}

function sanitizeStateForPlayer(room, player) {
  const dealer = room.players[room.dealerIndex] || null;
  return {
    roomId: room.id,
    version: room.version,
    phase: room.phase,
    mode: room.mode,
    maxPlayers: room.maxPlayers,
    round: room.round,
    dealerIndex: room.dealerIndex,
    dealerName: dealer ? dealer.name : null,
    effectiveDealerIndex: getEffectiveDealerIndex(room),
    turnIndex: room.turnIndex,
    cycleTriggerSeat: room.cycleTriggerSeat,
    cycleNotice: room.cycleNotice,
    deckCount: room.deck.length,
    table: room.table,
    tableFaceDown: room.tableFaceDown,
    discardTop: room.discard.at(-1) || null,
    boardWords: room.boardWords,
    lastWord: room.lastWord,
    mySeat: player.seat,
    myHand: player.hand,
    players: room.players.map((p) => ({
      seat: p.seat,
      name: p.name,
      team: p.team,
      score: p.score,
      handCount: p.hand.length,
      connected: p.connected,
      ready: p.ready,
      isMe: p.token === player.token
    }))
  };
}

function broadcastRoom(room) {
  room.version += 1;
  for (const p of room.players) {
    if (p.connected && p.ws?.readyState === 1) {
      p.ws.send(JSON.stringify({
        type: "STATE_SYNC",
        state: sanitizeStateForPlayer(room, p)
      }));
    }
  }
}

function sendError(ws, reason) {
  if (ws?.readyState === 1) {
    ws.send(JSON.stringify({ type: "ACTION_REJECTED", reason }));
  }
}

function prepareTableForDraw(room) {
  room.deck = buildDeck();
  room.table = buildTapisTextureSlots();
  room.tableFaceDown = true;
  room.discard = [];
  room.boardWords = [];
  room.lastWord = null;
  room.cycleTriggerSeat = null;
  room.cycleNotice = null;
  room.dealerIndex = Math.floor(Math.random() * room.players.length);
  room.turnIndex = (room.dealerIndex + 1) % room.players.length;
  for (const p of room.players) {
    p.score = 0;
    p.hand = [];
  }
}

function dealRound(room, resetScores = false) {
  if (resetScores || room.deck.length === 0) {
    room.deck = buildDeck();
  }
  room.table = room.deck.splice(0, Math.min(8, room.deck.length));
  room.tableFaceDown = false;
  room.discard = [];
  room.boardWords = [];
  room.lastWord = null;
  room.cycleTriggerSeat = null;
  room.cycleNotice = null;
  room.turnIndex = (room.dealerIndex + 1) % room.players.length;

  for (const p of room.players) {
    if (resetScores) p.score = 0;
    p.hand = room.deck.splice(0, Math.min(6, room.deck.length));
  }
}

function flushRemainingHandsToTable(room) {
  let movedCount = 0;
  for (const p of room.players) {
    if (p.hand.length > 0) {
      for (const c of p.hand) c.assignedLetter = null;
      room.table.push(...p.hand);
      movedCount += p.hand.length;
      p.hand = [];
    }
  }
  return movedCount;
}

function canDealFullCycle(room) {
  const needed = room.players.length * 6;
  return room.deck.length >= needed;
}

function dealSixCardsKeepTable(room) {
  for (const p of room.players) {
    p.hand = room.deck.splice(0, Math.min(6, room.deck.length));
  }
  room.cycleTriggerSeat = null;
  room.lastWord = null;
  room.turnIndex = (room.dealerIndex + 1) % room.players.length;
}

function resolveCycleOrEndTurn(room, actingPlayer) {
  if (actingPlayer.hand.length === 0 && room.cycleTriggerSeat === null) {
    room.cycleTriggerSeat = room.dealerIndex;
    room.cycleNotice = `${actingPlayer.name} a vidé sa main — fin de cycle au distributeur.`;
  }

  const reachedDealer = room.cycleTriggerSeat !== null && room.turnIndex === room.cycleTriggerSeat;
  if (reachedDealer) {
    const moved = flushRemainingHandsToTable(room);
    if (canDealFullCycle(room)) {
      dealSixCardsKeepTable(room);
      room.cycleNotice = `Cycle terminé (${moved} carte(s) posées sur le tapis) — 6 cartes redistribuées, tapis conservé.`;
      room.phase = "playing";
      return;
    }
    room.cycleTriggerSeat = null;
    room.cycleNotice = `Sabot insuffisant (${room.deck.length} carte(s)) — fin de manche.`;
    room.phase = "round_end";
    return;
  }

  const allHandsEmpty = room.players.every((p) => p.hand.length === 0);
  if (room.deck.length === 0 && allHandsEmpty) {
    room.cycleTriggerSeat = null;
    room.phase = "round_end";
    return;
  }

  room.turnIndex = (room.turnIndex + 1) % room.players.length;
  if (room.turnIndex === 0) room.round += 1;
}

function normalizeWord(word) {
  return String(word || "")
    .normalize("NFD")
    .replace(/\p{Diacritic}/gu, "")
    .toUpperCase()
    .replace(/[^A-Z]/g, "");
}

wss.on("connection", (ws) => {
  let currentRoom = null;
  let currentPlayer = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return sendError(ws, "JSON invalide.");
    }

    const { type } = msg;

    if (type === "CREATE_ROOM") {
      const name = String(msg.name || "Joueur 1").slice(0, 20);
      const room = createRoom(name, msg.maxPlayers, msg.mode);
      const token = crypto.randomUUID();
      const player = {
        token,
        name,
        seat: 0,
        team: "A",
        hand: [],
        score: 0,
        connected: true,
        ready: true,
        ws
      };
      room.players.push(player);
      currentRoom = room;
      currentPlayer = player;

      ws.send(JSON.stringify({
        type: "ROOM_JOINED",
        roomId: room.id,
        seatIndex: 0,
        playerToken: token
      }));
      return broadcastRoom(room);
    }

    if (type === "JOIN_ROOM") {
      const room = rooms.get(String(msg.roomId || "").toUpperCase());
      if (!room) return sendError(ws, "Salon introuvable.");

      if (msg.playerToken) {
        const existing = room.players.find((p) => p.token === msg.playerToken);
        if (existing) {
          existing.ws = ws;
          existing.connected = true;
          currentRoom = room;
          currentPlayer = existing;
          ws.send(JSON.stringify({
            type: "ROOM_JOINED",
            roomId: room.id,
            seatIndex: existing.seat,
            playerToken: existing.token
          }));
          return broadcastRoom(room);
        }
      }

      if (room.phase !== "lobby") return sendError(ws, "Partie déjà en cours.");
      if (room.players.length >= room.maxPlayers) return sendError(ws, "Salon complet.");

      const seat = room.players.length;
      const token = crypto.randomUUID();
      const player = {
        token,
        name: String(msg.name || `Joueur ${seat + 1}`).slice(0, 20),
        seat,
        team: room.mode === "teams" ? (seat % 2 === 0 ? "A" : "B") : null,
        hand: [],
        score: 0,
        connected: true,
        ready: false,
        ws
      };
      room.players.push(player);
      currentRoom = room;
      currentPlayer = player;

      ws.send(JSON.stringify({
        type: "ROOM_JOINED",
        roomId: room.id,
        seatIndex: seat,
        playerToken: token
      }));
      return broadcastRoom(room);
    }

    if (!currentRoom || !currentPlayer) {
      return sendError(ws, "Rejoignez d'abord un salon.");
    }

    if (type === "SET_READY") {
      currentPlayer.ready = Boolean(msg.ready);
      return broadcastRoom(currentRoom);
    }

    if (type === "START_GAME") {
      if (currentPlayer.seat !== 0) return sendError(ws, "Seul l'hôte peut lancer la partie.");
      if (currentRoom.players.length < 2) return sendError(ws, "Il faut au moins 2 joueurs.");
      currentRoom.round = 1;
      prepareTableForDraw(currentRoom);
      currentRoom.phase = "ready_to_deal";
      return broadcastRoom(currentRoom);
    }

    if (type === "DEAL_ROUND" || type === "REMATCH") {
      if (!canDealOrNextRound(currentRoom, currentPlayer.seat)) {
        return sendError(ws, "Seul le joueur désigné pour distribuer peut lancer la partie.");
      }
      if (type === "REMATCH") {
        currentRoom.round = 1;
        prepareTableForDraw(currentRoom);
        currentRoom.phase = "ready_to_deal";
        return broadcastRoom(currentRoom);
      }
      dealRound(currentRoom, currentRoom.round === 1 && currentRoom.phase === "ready_to_deal");
      currentRoom.phase = "playing";
      return broadcastRoom(currentRoom);
    }

    if (type === "NEXT_ROUND") {
      if (!canDealOrNextRound(currentRoom, currentPlayer.seat)) {
        return sendError(ws, "Seul le joueur désigné peut lancer la manche suivante.");
      }
      if (currentRoom.phase !== "round_end") {
        return sendError(ws, "La manche n'est pas terminée.");
      }
      currentRoom.round += 1;
      currentRoom.dealerIndex = (currentRoom.dealerIndex + 1) % currentRoom.players.length;
      dealRound(currentRoom, false);
      currentRoom.phase = "playing";
      return broadcastRoom(currentRoom);
    }

    if (type === "PLAY_WORD") {
      if (currentRoom.phase !== "playing") return sendError(ws, "Partie non active.");
      if (currentRoom.turnIndex !== currentPlayer.seat) return sendError(ws, "Ce n'est pas votre tour.");

      const cardIds = Array.isArray(msg.cardIds) ? msg.cardIds : [];
      if (cardIds.length < 2) return sendError(ws, "Sélectionnez au moins 2 cartes.");

      const handPool = new Map(currentPlayer.hand.map((c) => [c.id, c]));
      const tablePool = new Map(currentRoom.table.map((c) => [c.id, c]));
      const lastPool = new Map((currentRoom.lastWord?.cards || []).map((c) => [c.id, c]));

      const chosen = [];
      const fromHand = new Set();
      const fromTable = new Set();
      const fromLast = new Set();

      for (const id of cardIds) {
        if (handPool.has(id)) {
          chosen.push(handPool.get(id));
          fromHand.add(id);
        } else if (tablePool.has(id)) {
          chosen.push(tablePool.get(id));
          fromTable.add(id);
        } else if (lastPool.has(id)) {
          chosen.push(lastPool.get(id));
          fromLast.add(id);
        } else {
          return sendError(ws, `Carte invalide ou indisponible : ${id}`);
        }
      }

      if (fromHand.size === 0) {
        return sendError(ws, "Incluez au moins 1 carte de votre main.");
      }

      const assignments = msg.jokerAssignments || {};
      const letters = chosen.map((c) => {
        if (c.isJoker) {
          const val = normalizeWord(assignments[c.id]).slice(0, 1);
          c.assignedLetter = val || c.assignedLetter || "A";
          return c.assignedLetter;
        }
        return normalizeWord(c.letter);
      });

      const word = letters.join("");
      const pts = chosen.reduce((sum, c) => {
        if (c.isJoker) return sum + (VAL_MAP[c.assignedLetter] || 0);
        return sum + (c.baseValue ?? c.pts ?? 1);
      }, 0) + word.length;

      currentPlayer.hand = currentPlayer.hand.filter((c) => !fromHand.has(c.id));
      currentRoom.table = currentRoom.table.filter((c) => !fromTable.has(c.id));
      currentRoom.discard.push(...chosen);

      // Pioche normale uniquement hors fin de cycle déclenchée
      if (currentRoom.cycleTriggerSeat === null) {
        const needed = Math.max(0, 6 - currentPlayer.hand.length);
        if (needed > 0 && currentRoom.deck.length > 0) {
          currentPlayer.hand.push(...currentRoom.deck.splice(0, needed));
        }
      }

      currentPlayer.score += pts;
      const entry = {
        word,
        pts,
        bySeat: currentPlayer.seat,
        byName: currentPlayer.name,
        cards: chosen
      };
      currentRoom.boardWords.push(entry);
      currentRoom.lastWord = entry;

      resolveCycleOrEndTurn(currentRoom, currentPlayer);
      return broadcastRoom(currentRoom);
    }

    if (type === "PASS_TURN") {
      if (currentRoom.phase !== "playing") return sendError(ws, "Partie non active.");
      if (currentRoom.turnIndex !== currentPlayer.seat) return sendError(ws, "Ce n'est pas votre tour.");

      const cardIds = Array.isArray(msg.cardIds) ? msg.cardIds : [];
      if (cardIds.length > 0) {
        const ids = new Set(cardIds);
        const moved = currentPlayer.hand.filter((c) => ids.has(c.id));
        if (moved.length > 0) {
          currentPlayer.hand = currentPlayer.hand.filter((c) => !ids.has(c.id));
          moved.forEach((c) => { c.assignedLetter = null; });
          currentRoom.table.push(...moved);
          currentRoom.lastWord = null;
        }
      }

      resolveCycleOrEndTurn(currentRoom, currentPlayer);
      return broadcastRoom(currentRoom);
    }
  });

  ws.on("close", () => {
    if (currentPlayer && currentRoom) {
      currentPlayer.connected = false;
      currentPlayer.ws = null;
      broadcastRoom(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`LexiCartes WS server listening on ws://localhost:${PORT}`);
});
