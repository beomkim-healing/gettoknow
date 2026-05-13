import express from 'express';
import { createServer } from 'node:http';
import { Server } from 'socket.io';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { networkInterfaces } from 'node:os';
import { randomBytes } from 'node:crypto';

const __dirname = dirname(fileURLToPath(import.meta.url));

const PRESET_QUESTIONS = JSON.parse(
  readFileSync(join(__dirname, 'questions.json'), 'utf8'),
);

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, { cors: { origin: '*' } });

app.use(express.static(join(__dirname, 'public')));

const rooms = new Map(); // code -> room

function newRoomCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (rooms.has(code));
  return code;
}

function shuffle(arr) {
  const a = [...arr];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function makeRoom(hostSocketId) {
  const code = newRoomCode();
  const room = {
    code,
    hostSocketId,
    phase: 'lobby', // lobby | question | reveal | gameEnd
    players: new Map(), // playerId -> { name, score, socketId, connected }
    questions: PRESET_QUESTIONS.map((text, i) => ({
      id: `p${i}`,
      text,
      selected: true,
      custom: false,
    })),
    currentQuestionIdx: -1,
    currentQuestion: null, // { id, text }
    answers: new Map(), // playerId -> string (for current question)
    revealOrder: [], // playerIds, shuffled
    revealIdx: -1,
    currentReveal: null, // { playerId, answer, guesses: Map(guesserId -> targetId), revealed }
  };
  rooms.set(code, room);
  return room;
}

function selectedQuestions(room) {
  return room.questions.filter((q) => q.selected);
}

function publicPlayers(room) {
  return [...room.players.values()].map((p) => ({
    id: p.id,
    name: p.name,
    score: p.score,
    connected: p.connected,
    hasAnswered:
      room.phase === 'question' ? room.answers.has(p.id) : false,
    hasGuessed:
      room.phase === 'reveal' && room.currentReveal && !room.currentReveal.revealed
        ? room.currentReveal.guesses.has(p.id)
        : false,
  }));
}

function publicState(room) {
  const sel = selectedQuestions(room);
  return {
    code: room.code,
    phase: room.phase,
    players: publicPlayers(room),
    questions: room.questions,
    selectedCount: sel.length,
    totalQuestions: sel.length,
    currentQuestionIdx: room.currentQuestionIdx,
    currentQuestion: room.currentQuestion,
    reveal:
      room.phase === 'reveal' && room.currentReveal
        ? {
            answer: room.currentReveal.answer,
            revealed: room.currentReveal.revealed,
            revealedPlayerId: room.currentReveal.revealed
              ? room.currentReveal.playerId
              : null,
            revealIdx: room.revealIdx,
            totalReveals: room.revealOrder.length,
            guesses: [...room.currentReveal.guesses.entries()].map(
              ([guesserId, targetId]) => ({ guesserId, targetId }),
            ),
          }
        : null,
    answersCount: room.answers.size,
    totalAnswers: [...room.players.values()].filter((p) => p.connected).length,
  };
}

function broadcastState(room) {
  io.to(room.code).emit('state', publicState(room));
  // private: per-socket info
  for (const p of room.players.values()) {
    if (!p.connected) continue;
    io.to(p.socketId).emit('private', {
      myAnswer:
        room.phase === 'question'
          ? room.answers.get(p.id) ?? ''
          : null,
      isCurrentAnswerer:
        room.phase === 'reveal' && room.currentReveal
          ? room.currentReveal.playerId === p.id
          : false,
      answeredThisQuestion:
        room.phase === 'reveal' ? room.answers.has(p.id) : false,
    });
  }
}

function activePlayerIds(room) {
  return [...room.players.values()]
    .filter((p) => p.connected)
    .map((p) => p.id);
}

function nextQuestion(room) {
  const sel = selectedQuestions(room);
  room.currentQuestionIdx += 1;
  if (room.currentQuestionIdx >= sel.length) {
    room.phase = 'gameEnd';
    room.currentQuestion = null;
    return;
  }
  room.currentQuestion = sel[room.currentQuestionIdx];
  room.phase = 'question';
  room.answers = new Map();
  room.revealOrder = [];
  room.revealIdx = -1;
  room.currentReveal = null;
}

function startReveals(room) {
  // build reveal order from players who actually answered + are connected
  const ids = activePlayerIds(room).filter((id) => room.answers.has(id));
  room.revealOrder = shuffle(ids);
  room.revealIdx = -1;
  room.phase = 'reveal';
  advanceReveal(room);
}

function advanceReveal(room) {
  room.revealIdx += 1;
  if (room.revealIdx >= room.revealOrder.length) {
    // done with this question, go to next
    nextQuestion(room);
    return;
  }
  const playerId = room.revealOrder[room.revealIdx];
  const answer = room.answers.get(playerId);
  room.currentReveal = {
    playerId,
    answer,
    guesses: new Map(),
    revealed: false,
  };
}

function revealCurrent(room) {
  if (!room.currentReveal) return;
  room.currentReveal.revealed = true;
  // award points
  const correctId = room.currentReveal.playerId;
  for (const [guesserId, targetId] of room.currentReveal.guesses.entries()) {
    if (guesserId === correctId) continue; // can't earn from own answer
    if (targetId === correctId) {
      const p = room.players.get(guesserId);
      if (p) p.score += 1;
    }
  }
}

function findRoomBySocket(socketId) {
  for (const room of rooms.values()) {
    if (room.hostSocketId === socketId) return { room, role: 'host' };
    for (const p of room.players.values()) {
      if (p.socketId === socketId) return { room, role: 'player', playerId: p.id };
    }
  }
  return null;
}

function newPlayerId() {
  return randomBytes(6).toString('hex');
}

io.on('connection', (socket) => {
  socket.on('host:create', (_, cb) => {
    const room = makeRoom(socket.id);
    socket.join(room.code);
    cb?.({ ok: true, code: room.code });
    broadcastState(room);
  });

  socket.on('host:reclaim', ({ code }, cb) => {
    const room = rooms.get(code);
    if (!room) return cb?.({ ok: false, error: '방을 찾을 수 없어요' });
    room.hostSocketId = socket.id;
    socket.join(room.code);
    cb?.({ ok: true });
    broadcastState(room);
  });

  socket.on('player:join', ({ code, name, playerId }, cb) => {
    const room = rooms.get(code);
    if (!room) return cb?.({ ok: false, error: '방 코드가 올바르지 않아요' });
    if (!name || !name.trim()) return cb?.({ ok: false, error: '이름을 입력해 주세요' });

    let player;
    if (playerId && room.players.has(playerId)) {
      player = room.players.get(playerId);
      player.socketId = socket.id;
      player.connected = true;
      player.name = name.trim();
    } else {
      // disallow duplicate name (case-insensitive)
      const dup = [...room.players.values()].find(
        (p) => p.name.toLowerCase() === name.trim().toLowerCase() && p.connected,
      );
      if (dup) return cb?.({ ok: false, error: '같은 이름이 이미 있어요' });
      const id = newPlayerId();
      player = {
        id,
        name: name.trim(),
        score: 0,
        socketId: socket.id,
        connected: true,
      };
      room.players.set(id, player);
    }
    socket.join(room.code);
    cb?.({ ok: true, playerId: player.id });
    broadcastState(room);
  });

  socket.on('host:toggleQuestion', ({ questionId }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'lobby') return;
    const q = room.questions.find((x) => x.id === questionId);
    if (!q) return;
    q.selected = !q.selected;
    broadcastState(room);
  });

  socket.on('host:selectAll', ({ value }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'lobby') return;
    for (const q of room.questions) q.selected = !!value;
    broadcastState(room);
  });

  socket.on('host:addQuestion', ({ text }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'lobby') return;
    const trimmed = (text || '').trim();
    if (!trimmed) return;
    room.questions.push({
      id: 'c' + randomBytes(3).toString('hex'),
      text: trimmed,
      selected: true,
      custom: true,
    });
    broadcastState(room);
  });

  socket.on('host:removeQuestion', ({ questionId }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'lobby') return;
    const idx = room.questions.findIndex((x) => x.id === questionId);
    if (idx < 0) return;
    if (!room.questions[idx].custom) return; // only custom can be removed
    room.questions.splice(idx, 1);
    broadcastState(room);
  });

  socket.on('host:start', () => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'lobby') return;
    if (selectedQuestions(room).length === 0) return;
    if (room.players.size === 0) return;
    room.currentQuestionIdx = -1;
    nextQuestion(room);
    broadcastState(room);
  });

  socket.on('host:forceReveal', () => {
    // host can skip waiting (e.g., afk player) and reveal answers anyway
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'question') return;
    if (room.answers.size === 0) return; // need at least one answer
    startReveals(room);
    broadcastState(room);
  });

  socket.on('host:revealNow', () => {
    // during reveal phase, show who wrote the current answer
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'reveal' || !room.currentReveal) return;
    if (room.currentReveal.revealed) return;
    revealCurrent(room);
    broadcastState(room);
  });

  socket.on('host:nextReveal', () => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    if (room.phase !== 'reveal' || !room.currentReveal) return;
    if (!room.currentReveal.revealed) {
      revealCurrent(room);
    }
    advanceReveal(room);
    broadcastState(room);
  });

  socket.on('host:playAgain', () => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'host') return;
    const { room } = found;
    // reset to lobby, keep players (scores reset)
    room.phase = 'lobby';
    room.currentQuestionIdx = -1;
    room.currentQuestion = null;
    room.answers = new Map();
    room.revealOrder = [];
    room.revealIdx = -1;
    room.currentReveal = null;
    for (const p of room.players.values()) p.score = 0;
    broadcastState(room);
  });

  socket.on('player:answer', ({ answer }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'player') return;
    const { room, playerId } = found;
    if (room.phase !== 'question') return;
    const trimmed = (answer || '').trim();
    if (!trimmed) return;
    room.answers.set(playerId, trimmed);
    // auto-advance to reveal if everyone connected has answered
    const expected = activePlayerIds(room).length;
    if (room.answers.size >= expected) {
      startReveals(room);
    }
    broadcastState(room);
  });

  socket.on('player:guess', ({ targetId }) => {
    const found = findRoomBySocket(socket.id);
    if (!found || found.role !== 'player') return;
    const { room, playerId } = found;
    if (room.phase !== 'reveal' || !room.currentReveal) return;
    if (room.currentReveal.revealed) return;
    if (!room.players.has(targetId)) return;
    // a player can't guess on their own answer
    if (room.currentReveal.playerId === playerId) return;
    // late joiners who didn't answer this question can't guess
    if (!room.answers.has(playerId)) return;
    room.currentReveal.guesses.set(playerId, targetId);
    // auto-reveal if everyone eligible (answered, connected, not the answerer) has guessed
    const eligible = activePlayerIds(room).filter(
      (id) => id !== room.currentReveal.playerId && room.answers.has(id),
    );
    if (room.currentReveal.guesses.size >= eligible.length) {
      revealCurrent(room);
    }
    broadcastState(room);
  });

  socket.on('disconnect', () => {
    const found = findRoomBySocket(socket.id);
    if (!found) return;
    const { room, role } = found;
    if (role === 'player') {
      const p = [...room.players.values()].find(
        (x) => x.socketId === socket.id,
      );
      if (p) p.connected = false;
      broadcastState(room);
    }
    // host disconnect: leave room intact; reclaim via host:reclaim
  });
});

const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, () => {
  const nets = networkInterfaces();
  const ips = [];
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] ?? []) {
      if (net.family === 'IPv4' && !net.internal) {
        ips.push(net.address);
      }
    }
  }
  console.log('\n  🎲 겟투노우 서버 실행 중');
  console.log('  ─────────────────────────────');
  console.log(`  로컬:   http://localhost:${PORT}`);
  for (const ip of ips) {
    console.log(`  LAN:    http://${ip}:${PORT}`);
  }
  console.log('\n  같은 WiFi에서 위 LAN 주소로 폰 접속');
  console.log('  외부 노출이 필요하면 다른 터미널에서:  npm run tunnel\n');
});
