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

const rooms = new Map();

function newRoomCode() {
  let code;
  do {
    code = String(Math.floor(1000 + Math.random() * 9000));
  } while (rooms.has(code));
  return code;
}

function newPlayerId() {
  return randomBytes(6).toString('hex');
}

function makeRoom(hostSocketId) {
  const code = newRoomCode();
  const room = {
    code,
    hostSocketId,
    phase: 'lobby', // lobby | vote | result | gameEnd
    players: new Map(), // playerId -> { id, name, score, socketId, connected }
    questions: PRESET_QUESTIONS.map((text, i) => ({
      id: `p${i}`,
      text,
      selected: true,
      custom: false,
    })),
    currentQuestionIdx: -1,
    currentQuestion: null,
    votes: new Map(), // voterId -> targetId (current question)
    result: null,    // computed at end of vote
  };
  rooms.set(code, room);
  return room;
}

function selectedQuestions(room) {
  return room.questions.filter((q) => q.selected);
}

function activePlayerIds(room) {
  return [...room.players.values()]
    .filter((p) => p.connected)
    .map((p) => p.id);
}

function publicPlayers(room) {
  return [...room.players.values()].map((p) => ({
    id: p.id,
    name: p.name,
    score: p.score,
    connected: p.connected,
    hasVoted: room.phase === 'vote' ? room.votes.has(p.id) : false,
    isOnSpotlight:
      room.phase === 'result' && room.result
        ? room.result.topPlayerIds.includes(p.id)
        : false,
  }));
}

function computeResult(room) {
  // tally votes (only count active players' votes)
  const counts = new Map(); // targetId -> { count, voters: [voterId] }
  for (const [voterId, targetId] of room.votes.entries()) {
    if (!room.players.has(targetId)) continue;
    if (!counts.has(targetId)) counts.set(targetId, { count: 0, voters: [] });
    counts.get(targetId).count += 1;
    counts.get(targetId).voters.push(voterId);
  }
  const tally = [...counts.entries()]
    .map(([playerId, v]) => ({ playerId, count: v.count, voters: v.voters }))
    .sort((a, b) => b.count - a.count);
  const top = tally.length > 0 ? tally[0].count : 0;
  const topPlayerIds = tally.filter((t) => t.count === top).map((t) => t.playerId);
  return { tally, topPlayerIds, topCount: top };
}

function publicState(room) {
  const sel = selectedQuestions(room);
  const totalVoters = activePlayerIds(room).length; // every connected player votes
  return {
    code: room.code,
    phase: room.phase,
    players: publicPlayers(room),
    questions: room.questions,
    selectedCount: sel.length,
    totalQuestions: sel.length,
    currentQuestionIdx: room.currentQuestionIdx,
    currentQuestion: room.currentQuestion,
    vote: room.phase === 'vote' ? {
      voted: room.votes.size,
      total: totalVoters,
    } : null,
    result: room.phase === 'result' && room.result ? {
      tally: room.result.tally,
      topPlayerIds: room.result.topPlayerIds,
      topCount: room.result.topCount,
    } : null,
  };
}

function broadcastState(room) {
  io.to(room.code).emit('state', publicState(room));
  for (const p of room.players.values()) {
    if (!p.connected) continue;
    io.to(p.socketId).emit('private', {
      myVote: room.phase === 'vote' ? room.votes.get(p.id) ?? null : null,
      isSpotlight:
        room.phase === 'result' && room.result
          ? room.result.topPlayerIds.includes(p.id)
          : false,
    });
  }
}

function nextQuestion(room) {
  const sel = selectedQuestions(room);
  room.currentQuestionIdx += 1;
  if (room.currentQuestionIdx >= sel.length) {
    room.phase = 'gameEnd';
    room.currentQuestion = null;
    room.votes = new Map();
    room.result = null;
    return;
  }
  room.currentQuestion = sel[room.currentQuestionIdx];
  room.phase = 'vote';
  room.votes = new Map();
  room.result = null;
}

function finalizeVote(room) {
  room.result = computeResult(room);
  // award +1 to every top-tied player
  for (const id of room.result.topPlayerIds) {
    const p = room.players.get(id);
    if (p) p.score += 1;
  }
  room.phase = 'result';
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
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'lobby') return;
    const q = room.questions.find((x) => x.id === questionId);
    if (q) { q.selected = !q.selected; broadcastState(room); }
  });

  socket.on('host:selectAll', ({ value }) => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'lobby') return;
    for (const q of room.questions) q.selected = !!value;
    broadcastState(room);
  });

  socket.on('host:addQuestion', ({ text }) => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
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
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'lobby') return;
    const idx = room.questions.findIndex((x) => x.id === questionId);
    if (idx < 0) return;
    if (!room.questions[idx].custom) return;
    room.questions.splice(idx, 1);
    broadcastState(room);
  });

  socket.on('host:start', () => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'lobby') return;
    if (selectedQuestions(room).length === 0) return;
    if (room.players.size === 0) return;
    room.currentQuestionIdx = -1;
    nextQuestion(room);
    broadcastState(room);
  });

  socket.on('host:forceResult', () => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'vote') return;
    if (room.votes.size === 0) return; // need at least one vote
    finalizeVote(room);
    broadcastState(room);
  });

  socket.on('host:nextQuestion', () => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    if (room.phase !== 'result') return;
    nextQuestion(room);
    broadcastState(room);
  });

  socket.on('host:playAgain', () => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'host') return;
    const { room } = f;
    room.phase = 'lobby';
    room.currentQuestionIdx = -1;
    room.currentQuestion = null;
    room.votes = new Map();
    room.result = null;
    for (const p of room.players.values()) p.score = 0;
    broadcastState(room);
  });

  socket.on('player:vote', ({ targetId }) => {
    const f = findRoomBySocket(socket.id);
    if (!f || f.role !== 'player') return;
    const { room, playerId } = f;
    if (room.phase !== 'vote') return;
    if (!room.players.has(targetId)) return;
    if (targetId === playerId) return; // can't vote for self
    room.votes.set(playerId, targetId);
    // auto-advance to result when all connected players have voted
    const expected = activePlayerIds(room).length;
    if (room.votes.size >= expected) {
      finalizeVote(room);
    }
    broadcastState(room);
  });

  socket.on('disconnect', () => {
    const f = findRoomBySocket(socket.id);
    if (!f) return;
    const { room, role } = f;
    if (role === 'player') {
      const p = [...room.players.values()].find((x) => x.socketId === socket.id);
      if (p) p.connected = false;
      // re-check auto-advance if vote phase (disconnected player no longer expected)
      if (room.phase === 'vote') {
        const expected = activePlayerIds(room).length;
        if (room.votes.size >= expected && expected > 0) {
          finalizeVote(room);
        }
      }
      broadcastState(room);
    }
  });
});

const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, () => {
  const nets = networkInterfaces();
  const ips = [];
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] ?? []) {
      if (net.family === 'IPv4' && !net.internal) ips.push(net.address);
    }
  }
  console.log('\n  🎲 겟투노우 서버 실행 중 (페르소나 투표 모드)');
  console.log('  ─────────────────────────────');
  console.log(`  로컬:   http://localhost:${PORT}`);
  for (const ip of ips) console.log(`  LAN:    http://${ip}:${PORT}`);
  console.log('\n  같은 WiFi에서 위 LAN 주소로 폰 접속');
  console.log('  외부 노출이 필요하면 다른 터미널에서:  npm run tunnel\n');
});
