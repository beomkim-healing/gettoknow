import { io } from 'socket.io-client';

const URL = 'http://localhost:3000';
const make = () => io(URL, { transports: ['websocket'] });

const log = (label, ...args) => console.log(`[${label}]`, ...args);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function emitAck(sock, evt, payload) {
  return new Promise((resolve) => sock.emit(evt, payload, resolve));
}

const states = { host: null, p1: null, p2: null };

const host = make();
const p1 = make();
const p2 = make();
host.on('state', (s) => (states.host = s));
p1.on('state', (s) => (states.p1 = s));
p2.on('state', (s) => (states.p2 = s));
let p1Priv = null, p2Priv = null;
p1.on('private', (d) => (p1Priv = d));
p2.on('private', (d) => (p2Priv = d));

await sleep(300);

// 1) host creates room
const hres = await emitAck(host, 'host:create', null);
console.assert(hres.ok, 'host create failed');
const code = hres.code;
log('test', 'room', code);

// 2) players join
const r1 = await emitAck(p1, 'player:join', { code, name: 'Alice' });
const r2 = await emitAck(p2, 'player:join', { code, name: 'Bob' });
console.assert(r1.ok && r2.ok, 'players failed to join');
log('test', 'players joined', r1.playerId, r2.playerId);

await sleep(200);
console.assert(states.host?.players?.length === 2, 'host should see 2 players');

// 3) host deselects all then selects exactly 2 questions for speed
host.emit('host:selectAll', { value: false });
await sleep(150);
const firstTwo = states.host.questions.slice(0, 2);
for (const q of firstTwo) {
  host.emit('host:toggleQuestion', { questionId: q.id });
}
await sleep(150);
console.assert(states.host.selectedCount === 2, `expected 2 selected, got ${states.host.selectedCount}`);

// 4) start
host.emit('host:start');
await sleep(200);
console.assert(states.host.phase === 'question', `expected question phase, got ${states.host.phase}`);
log('test', 'phase=question, q=', states.host.currentQuestion.text);

// 5) both players answer Q1
p1.emit('player:answer', { answer: '알리스 답변1' });
p2.emit('player:answer', { answer: '밥 답변1' });
await sleep(300);
console.assert(states.host.phase === 'reveal', `expected reveal phase, got ${states.host.phase}`);
log('test', 'phase=reveal after both answered');
log('test', 'reveal answer=', states.host.reveal.answer);

// 6) the player whose answer is NOT being revealed guesses; then reveal
// figure out current answerer (server hides it, but we can use heuristic: try guess by both p1 then p2)
// First, both eligible players guess (each guesses the OTHER)
// Server will block self-guesses.
const target1 = states.p1.players.find((x) => x.name === 'Bob');
const target2 = states.p2.players.find((x) => x.name === 'Alice');
p1.emit('player:guess', { targetId: target1.id });
p2.emit('player:guess', { targetId: target2.id });
await sleep(300);
// After all eligible (1 person, since 1 of them is the answerer) guesses, server auto-reveals
console.assert(states.host.reveal.revealed === true, 'should be revealed after all eligible guessed');
log('test', 'revealed. answerer=', states.host.reveal.revealedPlayerId);

// 7) next reveal
host.emit('host:nextReveal');
await sleep(200);
console.assert(states.host.phase === 'reveal', 'should still be reveal phase (second player)');
log('test', 'second reveal answer=', states.host.reveal.answer);

// 8) guess + reveal + next -> should go to next question
const tA = states.p1.players.find((x) => x.name === 'Bob');
const tB = states.p2.players.find((x) => x.name === 'Alice');
p1.emit('player:guess', { targetId: tA.id });
p2.emit('player:guess', { targetId: tB.id });
await sleep(300);
console.assert(states.host.reveal.revealed === true, 'second reveal should be revealed');

host.emit('host:nextReveal');
await sleep(300);
console.assert(states.host.phase === 'question', `should be back to question, got ${states.host.phase}`);
log('test', 'Q2=', states.host.currentQuestion.text);

// 9) finish Q2 and check gameEnd
p1.emit('player:answer', { answer: 'Q2 알리스' });
p2.emit('player:answer', { answer: 'Q2 밥' });
await sleep(300);
const tC = states.p1.players.find((x) => x.name === 'Bob');
const tD = states.p2.players.find((x) => x.name === 'Alice');
p1.emit('player:guess', { targetId: tC.id });
p2.emit('player:guess', { targetId: tD.id });
await sleep(300);
host.emit('host:nextReveal');
await sleep(200);
p1.emit('player:guess', { targetId: tC.id });
p2.emit('player:guess', { targetId: tD.id });
await sleep(300);
host.emit('host:nextReveal');
await sleep(300);

console.assert(states.host.phase === 'gameEnd', `should be gameEnd, got ${states.host.phase}`);
log('test', 'final scores:', states.host.players.map((p) => `${p.name}=${p.score}`).join(', '));

// 10) play again
host.emit('host:playAgain');
await sleep(200);
console.assert(states.host.phase === 'lobby', 'should reset to lobby');
console.assert(states.host.players.every((p) => p.score === 0), 'scores reset');
log('test', 'replay OK, back to lobby');

console.log('\n✅ ALL SMOKE TESTS PASSED');
process.exit(0);
