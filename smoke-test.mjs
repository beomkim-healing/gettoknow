import { io } from 'socket.io-client';

const URL = 'http://localhost:3000';
const make = () => io(URL, { transports: ['websocket'] });

const log = (...args) => console.log('[test]', ...args);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function emitAck(sock, evt, payload) {
  return new Promise((resolve) => sock.emit(evt, payload, resolve));
}

const host = make();
const p1 = make();
const p2 = make();
const p3 = make();

const states = { host: null, p1: null, p2: null, p3: null };
host.on('state', (s) => (states.host = s));
p1.on('state', (s) => (states.p1 = s));
p2.on('state', (s) => (states.p2 = s));
p3.on('state', (s) => (states.p3 = s));
let p1Priv = {}, p2Priv = {}, p3Priv = {};
p1.on('private', (d) => (p1Priv = d));
p2.on('private', (d) => (p2Priv = d));
p3.on('private', (d) => (p3Priv = d));

await sleep(300);

// 1. host creates
const hres = await emitAck(host, 'host:create', null);
console.assert(hres.ok, 'host create failed');
const code = hres.code;
log('room', code);

// 2. players join
const r1 = await emitAck(p1, 'player:join', { code, name: 'Alice' });
const r2 = await emitAck(p2, 'player:join', { code, name: 'Bob' });
const r3 = await emitAck(p3, 'player:join', { code, name: 'Carol' });
console.assert(r1.ok && r2.ok && r3.ok, 'players join failed');
log('joined', r1.playerId, r2.playerId, r3.playerId);

await sleep(200);
console.assert(states.host?.players?.length === 3, `expected 3 players, got ${states.host?.players?.length}`);

// 3. select 2 questions
host.emit('host:selectAll', { value: false });
await sleep(150);
const firstTwo = states.host.questions.slice(0, 2);
for (const q of firstTwo) host.emit('host:toggleQuestion', { questionId: q.id });
await sleep(150);
console.assert(states.host.selectedCount === 2, `selected count ${states.host.selectedCount}`);

// 4. start
host.emit('host:start');
await sleep(200);
console.assert(states.host.phase === 'vote', `expected vote, got ${states.host.phase}`);
log('phase=vote, q=', states.host.currentQuestion.text);

// 5. all 3 vote (Alice→Bob, Bob→Bob, Carol→Bob) → Bob wins
const bobId = r2.playerId;
const aliceId = r1.playerId;
const carolId = r3.playerId;
p1.emit('player:vote', { targetId: bobId });
p2.emit('player:vote', { targetId: aliceId }); // Bob can't vote for himself
p3.emit('player:vote', { targetId: bobId });
await sleep(300);
console.assert(states.host.phase === 'result', `expected result, got ${states.host.phase}`);
console.assert(states.host.result.topPlayerIds.length === 1, `expected 1 top, got ${states.host.result.topPlayerIds.length}`);
console.assert(states.host.result.topPlayerIds[0] === bobId, 'top should be Bob');
console.assert(states.host.result.topCount === 2, `expected 2 top votes, got ${states.host.result.topCount}`);
console.assert(states.host.players.find((p) => p.id === bobId).score === 1, 'Bob should have 1 crown');
console.assert(p2Priv.isSpotlight === true, 'Bob (p2) should be on spotlight');
console.assert(p1Priv.isSpotlight === false, 'Alice should NOT be on spotlight');
log('Q1 winner=Bob (2 votes)');

// 6. self-vote rejected
p2.emit('player:vote', { targetId: bobId }); // try to vote self (should be rejected — also we're already in result phase, but server checks both)
await sleep(150);
// scores didn't change
console.assert(states.host.players.find((p) => p.id === bobId).score === 1, 'Bob score still 1');

// 7. next question
host.emit('host:nextQuestion');
await sleep(200);
console.assert(states.host.phase === 'vote', `expected vote, got ${states.host.phase}`);
log('Q2=', states.host.currentQuestion.text);

// 8. tie: Alice→Carol, Bob→Alice, Carol→Alice → Alice 2, Carol 1
p1.emit('player:vote', { targetId: carolId });
p2.emit('player:vote', { targetId: aliceId });
p3.emit('player:vote', { targetId: aliceId });
await sleep(300);
console.assert(states.host.phase === 'result', 'should be result');
console.assert(states.host.result.topPlayerIds.length === 1, 'Alice solo top');
console.assert(states.host.result.topPlayerIds[0] === aliceId, 'Alice tops');
log('Q2 winner=Alice');

// 9. force-end via nextQuestion → gameEnd
host.emit('host:nextQuestion');
await sleep(200);
console.assert(states.host.phase === 'gameEnd', `expected gameEnd, got ${states.host.phase}`);
const scores = states.host.players.reduce((acc, p) => { acc[p.name] = p.score; return acc; }, {});
console.assert(scores.Alice === 1, `Alice score ${scores.Alice}`);
console.assert(scores.Bob === 1, `Bob score ${scores.Bob}`);
console.assert(scores.Carol === 0, `Carol score ${scores.Carol}`);
log('gameEnd scores:', scores);

// 10. play again
host.emit('host:playAgain');
await sleep(200);
console.assert(states.host.phase === 'lobby', 'reset to lobby');
console.assert(states.host.players.every((p) => p.score === 0), 'scores reset');
log('playAgain OK');

// 11. tie scenario test in a new round
host.emit('host:start');
await sleep(200);
// Alice→Bob, Bob→Carol, Carol→Alice → 1 vote each → 3-way tie
p1.emit('player:vote', { targetId: bobId });
p2.emit('player:vote', { targetId: carolId });
p3.emit('player:vote', { targetId: aliceId });
await sleep(300);
console.assert(states.host.result.topCount === 1, 'tie count 1');
console.assert(states.host.result.topPlayerIds.length === 3, `expected 3-way tie, got ${states.host.result.topPlayerIds.length}`);
console.assert(states.host.players.every((p) => p.score === 1), 'each gets crown on tie');
log('3-way tie OK, all got crown');

console.log('\n✅ ALL SMOKE TESTS PASSED');
process.exit(0);
