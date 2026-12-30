// LexiCartes — Serveur WebSocket complet (Node.js + express + ws)
// Règles appliquées :
// - Au moins 1 carte de la Main
// - Si reprise du mot précédent : TOUTES les lettres du mot précédent (n'importe quel ordre), tapis optionnel
// - Sinon : au moins 1 carte du Tapis
// - Vérification des jokers, du dictionnaire (si activé) et fin de manche/partie (109 pts)

const fs = require('fs');
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const express = require('express');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT || 8787);
const TARGET_SCORE = 109;
const INITIAL_HAND_SIZE = 7;
const INITIAL_TABLE_SIZE = 8;

const DECK_CFG = [
  ['E', 12, 1], ['S', 6, 1], ['A', 6, 1], ['N', 5, 1], ['I', 5, 1], ['T', 5, 1], ['R', 5, 1], ['U', 5, 1],
  ['L', 4, 1], ['O', 2, 2], ['D', 2, 1], ['C', 2, 3], ['P', 2, 3], ['M', 2, 3], ['Q', 1, 8], ['V', 1, 4],
  ['G', 1, 3], ['F', 1, 4], ['B', 1, 4], ['H', 1, 4], ['X', 1, 10], ['Y', 1, 10], ['J', 1, 8], ['Z', 1, 10],
  ['K', 1, 10], ['W', 1, 10]
];
const VAL_MAP = Object.fromEntries(DECK_CFG.map(([l, , v]) => [l, v]));
const ACCENT_MAP = {
  'Ç': 'C', 'É': 'E', 'È': 'E', 'Ê': 'E', 'Ë': 'E', 'À': 'A', 'Â': 'A', 'Á': 'A', 'Ã': 'A', 'Ä': 'A', 'Å': 'A',
  'Î': 'I', 'Ï': 'I', 'Ì': 'I', 'Í': 'I', 'Ô': 'O', 'Ò': 'O', 'Ó': 'O', 'Õ': 'O', 'Ö': 'O', 'Ù': 'U', 'Û': 'U', 'Ü': 'U', 'Ú': 'U'
};
const FALLBACK_WORDS = ['MOT', 'CARTE', 'CARTES', 'JEU', 'JEUX', 'TABLE', 'TAPIS', 'MAIN', 'LETTRES', 'QUI', 'DIT', 'MIEUX', 'TOUT', 'POUR', 'MOI'];

const normalize = (raw) => [...String(raw || '').toUpperCase()]
  .map((ch) => ACCENT_MAP[ch] || ch)
  .filter((ch) => ch >= 'A' && ch <= 'Z')
  .join('');

function loadDictionary() {
  const candidates = [
    path.join(__dirname, 'dico', 'francais.txt'),
    path.join(__dirname, 'francais.txt')
  ];
  for (const filePath of candidates) {
    try {
      if (!fs.existsSync(filePath)) continue;
      const content = fs.readFileSync(filePath, 'utf8');
      const set = new Set();
      for (const rawLine of content.split(/\r?\n/)) {
        let line = rawLine.trim();
        if (!line || line.startsWith('#') || line.startsWith('//')) continue;
        line = line.split(/[\t\s\/,;|]+/)[0];
        const w = normalize(line);
        if (w.length >= 2) set.add(w);
      }
      if (set.size >= 20) {
        console.log(`[dico] Chargé ${set.size} mots depuis ${filePath}`);
        return set;
      }
    } catch (err) {
      console.warn(`[dico] Erreur lecture ${filePath}:`, err.message);
    }
  }
  console.warn('[dico] Dictionnaire de secours utilisé.');
  return new Set(FALLBACK_WORDS);
}

const dictionary = loadDictionary();

function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}

function buildDeck() {
  const deck = [];
  for (const [letter, count, pts] of DECK_CFG) {
    for (let i = 1; i <= count; i++) {
      deck.push({ id: `${letter}${i}`, letter, baseValue: pts, isJoker: false, assignedLetter: null });
    }
  }
  // 2 jokers
  for (let i = 1; i <= 2; i++) {
    deck.push({ id: `JOKER${i}`, letter: '*', baseValue: 0, isJoker: true, assignedLetter: null });
  }
  return shuffle(deck);
}

function makeRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let out = '';
  for (let i = 0; i < 4; i++) out += chars[Math.floor(Math.random() * chars.length)];
  return out;
}

function cardValue(c, jokerAssignments = {}) {
  if (!c) return 0;
  if (c.isJoker) {
    const l = normalize(jokerAssignments[c.id] || c.assignedLetter || '').slice(0, 1);
    return l ? (VAL_MAP[l] || 0) : 0;
  }
  return typeof c.baseValue === 'number' ? c.baseValue : (VAL_MAP[c.letter] || 0);
}

function cardLetter(c, jokerAssignments = {}) {
  if (!c) return '';
  if (c.isJoker) return normalize(jokerAssignments[c.id] || c.assignedLetter || '').slice(0, 1);
  return c.letter || '';
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sendActionRejected(player, reason) {
  sendJson(player?.ws, { type: 'ACTION_REJECTED', reason });
}

const rooms = new Map();

function getPublicStateFor(room, seatIndex) {
  const player = room.players[seatIndex];
  return {
    roomId: room.id,
    version: room.version,
    phase: room.phase,
    mode: room.mode,
    isTeam: room.mode === 'teams',
    maxPlayers: room.maxPlayers,
    round: room.round,
    dealerIndex: room.dealerIndex,
    effectiveDealerIndex: room.dealerIndex,
    turnIndex: room.turnIndex,
    deckCount: room.deck.length,
    table: room.table,
    tableFaceDown: room.tableFaceDown,
    lastWord: room.lastWord,
    boardWords: room.boardWords,
    winnerLabel: room.winnerLabel,
    cycleNotice: room.cycleNotice,
    mySeat: seatIndex,
    myHand: player ? player.hand : [],
    players: room.players.map((p, idx) => ({
      seat: idx,
      name: p.name,
      team: room.mode === 'teams' ? ((idx % 2) === 0 ? 'A' : 'B') : undefined,
      score: p.score,
      handCount: p.hand.length,
      connected: Boolean(p.ws && p.ws.readyState === WebSocket.OPEN)
    }))
  };
}

function broadcastState(room) {
  room.version += 1;
  room.players.forEach((p, idx) => {
    if (p.ws && p.ws.readyState === WebSocket.OPEN) {
      sendJson(p.ws, { type: 'STATE_SYNC', state: getPublicStateFor(room, idx) });
    }
  });
}

function drawUpTo(room, player, targetCount = INITIAL_HAND_SIZE) {
  while (player.hand.length < targetCount && room.deck.length > 0) {
    player.hand.push(room.deck.pop());
  }
}

function refillTable(room, targetCount = INITIAL_TABLE_SIZE) {
  while (room.table.length < targetCount && room.deck.length > 0) {
    room.table.push(room.deck.pop());
  }
}

function checkGameOver(room) {
  if (room.mode === 'teams' && room.players.length === 4) {
    const scoreA = Math.max(room.players[0].score, room.players[2].score);
    const scoreB = Math.max(room.players[1].score, room.players[3].score);
    if (scoreA >= TARGET_SCORE || scoreB >= TARGET_SCORE) {
      room.phase = 'GAME_OVER';
      room.winnerLabel = scoreA >= scoreB ? 'Équipe A (1 & 3)' : 'Équipe B (2 & 4)';
      return true;
    }
    return false;
  }
  const leader = [...room.players].sort((a, b) => b.score - a.score)[0];
  if (leader && leader.score >= TARGET_SCORE) {
    room.phase = 'GAME_OVER';
    room.winnerLabel = `${leader.name} (${leader.score} pts)`;
    return true;
  }
  return false;
}

function addScore(room, seatIndex, pts) {
  if (room.mode === 'teams' && room.players.length === 4) {
    const teamId = seatIndex % 2;
    room.players.forEach((p, i) => {
      if (i % 2 === teamId) p.score += pts;
    });
  } else {
    room.players[seatIndex].score += pts;
  }
}

function dealRound(room) {
  room.deck = buildDeck();
  room.table = [];
  room.lastWord = null;
  room.boardWords = [];
  room.tableFaceDown = false;
  room.cycleNotice = null;
  room.players.forEach((p) => { p.hand = []; });

  for (let i = 0; i < INITIAL_HAND_SIZE; i++) {
    for (const p of room.players) {
      if (room.deck.length > 0) p.hand.push(room.deck.pop());
    }
  }
  refillTable(room, INITIAL_TABLE_SIZE);
  room.turnIndex = (room.dealerIndex + 1) % room.players.length;
  room.phase = 'PLAYING';
  broadcastState(room);
}

// Validation complète de PLAY_WORD côté serveur
function validatePlayWordSelection(room, player, msg) {
  const rawCardIds = Array.isArray(msg.cardIds) ? msg.cardIds : [];
  if (rawCardIds.length < 2) {
    return { ok: false, reason: 'Sélectionnez au moins 2 cartes.' };
  }
  const uniqueIds = new Set(rawCardIds);
  if (uniqueIds.size !== rawCardIds.length) {
    return { ok: false, reason: 'Sélection invalide (carte en double).' };
  }

  const handMap = new Map((player.hand || []).map((c) => [c.id, c]));
  const tableMap = new Map((room.table || []).map((c) => [c.id, c]));
  const prevCards = Array.isArray(room.lastWord?.cards) ? room.lastWord.cards : [];
  const prevMap = new Map(prevCards.map((c) => [c.id, c]));

  const usedFromHand = [];
  const usedFromTable = [];
  const usedFromPrev = [];
  const orderedCards = [];

  for (const id of rawCardIds) {
    if (handMap.has(id)) {
      const c = handMap.get(id);
      usedFromHand.push(c);
      orderedCards.push(c);
    } else if (tableMap.has(id)) {
      const c = tableMap.get(id);
      usedFromTable.push(c);
      orderedCards.push(c);
    } else if (prevMap.has(id)) {
      const c = prevMap.get(id);
      usedFromPrev.push(c);
      orderedCards.push(c);
    } else {
      return { ok: false, reason: `Carte introuvable ou non autorisée : ${id}` };
    }
  }

  // Règle 1 : au moins 1 carte de la Main
  if (usedFromHand.length < 1) {
    return { ok: false, reason: 'Vous devez utiliser au moins une carte de votre main.' };
  }

  // Règle 2 : si reprise du mot précédent -> TOUTES ses lettres (tapis optionnel) ; sinon >= 1 carte du Tapis
  if (usedFromPrev.length > 0) {
    if (usedFromPrev.length !== prevCards.length) {
      return { ok: false, reason: 'Vous devez utiliser toutes les lettres du mot précédent.' };
    }
  } else if (usedFromTable.length < 1) {
    return { ok: false, reason: 'Utilisez au moins une carte du tapis (ou toutes celles du mot précédent).' };
  }

  const jokerAssignments = msg.jokerAssignments && typeof msg.jokerAssignments === 'object' ? msg.jokerAssignments : {};
  let word = '';
  for (const c of orderedCards) {
    const l = cardLetter(c, jokerAssignments);
    if (!l) {
      return { ok: false, reason: 'Attribuez une lettre à chaque joker.' };
    }
    word += l;
  }

  if (word.length < 2) {
    return { ok: false, reason: 'Le mot doit contenir au moins 2 lettres.' };
  }

  const strictDict = msg.strictDict !== false;
  if (strictDict && dictionary.size > 0 && !dictionary.has(word)) {
    return { ok: false, reason: `"${word}" absent du dictionnaire (${dictionary.size} mots).` };
  }

  return { ok: true, word, orderedCards, usedFromHand, usedFromTable, usedFromPrev, jokerAssignments };
}

function handlePlayWord(room, seatIndex, player, msg) {
  if (room.phase !== 'PLAYING') return sendActionRejected(player, 'La manche n\'est pas en cours.');
  if (room.turnIndex !== seatIndex) return sendActionRejected(player, 'Ce n\'est pas votre tour.');

  const check = validatePlayWordSelection(room, player, msg);
  if (!check.ok) return sendActionRejected(player, check.reason);

  const { word, orderedCards, usedFromHand, usedFromTable, usedFromPrev, jokerAssignments } = check;

  // Appliquer les assignations de jokers sur les cartes posées
  const playedCards = orderedCards.map((c) => (
    c.isJoker ? { ...c, assignedLetter: cardLetter(c, jokerAssignments) } : { ...c }
  ));

  const handUsedIds = new Set(usedFromHand.map((c) => c.id));
  const tableUsedIds = new Set(usedFromTable.map((c) => c.id));

  player.hand = player.hand.filter((c) => !handUsedIds.has(c.id));
  room.table = room.table.filter((c) => !tableUsedIds.has(c.id));

  const basePts = playedCards.reduce((sum, c) => sum + cardValue(c, jokerAssignments), 0);
  const bonus = usedFromPrev.length > 0 ? Math.min(10, playedCards.length) : 0;
  const totalPts = basePts + bonus;

  addScore(room, seatIndex, totalPts);
  room.lastWord = { word, cards: playedCards, seatIndex };
  room.boardWords.push({ word, seatIndex, points: basePts, bonus, qdmBonus: 0, tpmBonus: 0 });
  room.cycleNotice = `${player.name} joue "${word}" (+${totalPts} pts${bonus ? ` dont +${bonus} bonus reprise` : ''})`;

  drawUpTo(room, player, INITIAL_HAND_SIZE);
  refillTable(room, INITIAL_TABLE_SIZE);

  if (checkGameOver(room)) {
    return broadcastState(room);
  }
  if (player.hand.length === 0 && room.deck.length === 0) {
    room.phase = 'ROUND_END';
    return broadcastState(room);
  }

  room.turnIndex = (room.turnIndex + 1) % room.players.length;
  broadcastState(room);
}

function handlePassTurn(room, seatIndex, player, msg) {
  if (room.phase !== 'PLAYING') return sendActionRejected(player, 'La manche n\'est pas en cours.');
  if (room.turnIndex !== seatIndex) return sendActionRejected(player, 'Ce n\'est pas votre tour.');

  const cardIds = Array.isArray(msg.cardIds) ? msg.cardIds : [];
  if (cardIds.length < 1) return sendActionRejected(player, 'Sélectionnez au moins 1 carte de votre main.');

  const handMap = new Map(player.hand.map((c) => [c.id, c]));
  const discarded = [];
  for (const id of new Set(cardIds)) {
    if (!handMap.has(id)) return sendActionRejected(player, 'Carte invalide pour la défausse.');
    discarded.push(handMap.get(id));
  }

  const discardIds = new Set(discarded.map((c) => c.id));
  player.hand = player.hand.filter((c) => !discardIds.has(c.id));
  room.table.push(...discarded);
  drawUpTo(room, player, INITIAL_HAND_SIZE);

  room.cycleNotice = `${player.name} pose ${discarded.length} carte(s) et passe.`;
  room.turnIndex = (room.turnIndex + 1) % room.players.length;
  broadcastState(room);
}

const app = express();
app.use(express.static(__dirname));
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  let currentRoom = null;
  let currentToken = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(String(raw)); } catch { return; }

    if (msg.type === 'CREATE_ROOM') {
      let roomId = makeRoomCode();
      while (rooms.has(roomId)) roomId = makeRoomCode();

      const maxPlayers = [2, 3, 4].includes(Number(msg.maxPlayers)) ? Number(msg.maxPlayers) : 2;
      const mode = msg.mode === 'teams' && maxPlayers === 4 ? 'teams' : 'solo';
      const token = crypto.randomBytes(12).toString('hex');

      const room = {
        id: roomId,
        version: 0,
        phase: 'LOBBY',
        mode,
        maxPlayers,
        round: 1,
        dealerIndex: 0,
        turnIndex: 0,
        deck: [],
        table: [],
        tableFaceDown: true,
        lastWord: null,
        boardWords: [],
        winnerLabel: null,
        cycleNotice: null,
        players: [{
          token,
          name: String(msg.name || 'Hôte').trim().slice(0, 24) || 'Hôte',
          score: 0,
          hand: [],
          ws
        }]
      };
      rooms.set(roomId, room);
      currentRoom = room;
      currentToken = token;
      sendJson(ws, { type: 'ROOM_JOINED', roomId, playerToken: token, seatIndex: 0 });
      broadcastState(room);
      return;
    }

    if (msg.type === 'JOIN_ROOM') {
      const roomId = String(msg.roomId || '').trim().toUpperCase();
      const room = rooms.get(roomId);
      if (!room) return sendJson(ws, { type: 'ACTION_REJECTED', reason: `Salon "${roomId}" introuvable.` });

      if (msg.playerToken) {
        const idx = room.players.findIndex((p) => p.token === msg.playerToken);
        if (idx >= 0) {
          room.players[idx].ws = ws;
          currentRoom = room;
          currentToken = msg.playerToken;
          sendJson(ws, { type: 'ROOM_JOINED', roomId, playerToken: msg.playerToken, seatIndex: idx });
          broadcastState(room);
          return;
        }
      }

      if (room.phase !== 'LOBBY' && room.phase !== 'IDLE') {
        return sendJson(ws, { type: 'ACTION_REJECTED', reason: 'La partie a déjà commencé.' });
      }
      if (room.players.length >= room.maxPlayers) {
        return sendJson(ws, { type: 'ACTION_REJECTED', reason: 'Ce salon est complet.' });
      }

      const token = crypto.randomBytes(12).toString('hex');
      const seatIndex = room.players.length;
      room.players.push({
        token,
        name: String(msg.name || `Joueur ${seatIndex + 1}`).trim().slice(0, 24),
        score: 0,
        hand: [],
        ws
      });
      currentRoom = room;
      currentToken = token;
      sendJson(ws, { type: 'ROOM_JOINED', roomId, playerToken: token, seatIndex });
      broadcastState(room);
      return;
    }

    if (!currentRoom || !currentToken) return;
    const seatIndex = currentRoom.players.findIndex((p) => p.token === currentToken);
    if (seatIndex < 0) return;
    const player = currentRoom.players[seatIndex];

    if (msg.type === 'START_GAME') {
      if (seatIndex !== 0) return sendActionRejected(player, 'Seul l\'hôte peut lancer ou réinitialiser.');
      if (currentRoom.players.length < 2) return sendActionRejected(player, 'Il faut au moins 2 joueurs.');
      currentRoom.round = 1;
      currentRoom.winnerLabel = null;
      currentRoom.players.forEach((p) => { p.score = 0; p.hand = []; });
      currentRoom.dealerIndex = Math.floor(Math.random() * currentRoom.players.length);
      currentRoom.table = [];
      currentRoom.tableFaceDown = true;
      currentRoom.lastWord = null;
      currentRoom.boardWords = [];
      currentRoom.phase = 'READY_TO_DEAL';
      broadcastState(currentRoom);
      return;
    }

    if (msg.type === 'DEAL_ROUND') {
      if (seatIndex !== currentRoom.dealerIndex) return sendActionRejected(player, 'Seul le distributeur peut distribuer.');
      if (currentRoom.phase !== 'READY_TO_DEAL' && currentRoom.phase !== 'GAME_OVER') {
        return sendActionRejected(player, 'Impossible de distribuer maintenant.');
      }
      if (currentRoom.phase === 'GAME_OVER') {
        currentRoom.round = 1;
        currentRoom.winnerLabel = null;
        currentRoom.players.forEach((p) => { p.score = 0; });
      }
      dealRound(currentRoom);
      return;
    }

    if (msg.type === 'NEXT_ROUND') {
      if (seatIndex !== currentRoom.dealerIndex) return sendActionRejected(player, 'Seul le distributeur peut lancer la manche suivante.');
      if (currentRoom.phase !== 'ROUND_END') return sendActionRejected(player, 'La manche n\'est pas terminée.');
      currentRoom.round += 1;
      currentRoom.dealerIndex = (currentRoom.dealerIndex + 1) % currentRoom.players.length;
      currentRoom.phase = 'READY_TO_DEAL';
      currentRoom.tableFaceDown = true;
      broadcastState(currentRoom);
      return;
    }

    if (msg.type === 'PLAY_WORD') {
      handlePlayWord(currentRoom, seatIndex, player, msg);
      return;
    }

    if (msg.type === 'PASS_TURN') {
      handlePassTurn(currentRoom, seatIndex, player, msg);
      return;
    }
  });

  ws.on('close', () => {
    if (!currentRoom || !currentToken) return;
    const p = currentRoom.players.find((x) => x.token === currentToken);
    if (p && p.ws === ws) {
      p.ws = null;
      broadcastState(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`LexiCartes server running on http://localhost:${PORT}`);
});
