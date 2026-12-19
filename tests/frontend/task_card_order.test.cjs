const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const script = fs.readFileSync(process.env.TASK_CARD_JS || path.join(__dirname, '../../src/funding_arb/server/static/app.js'), 'utf8');
const start = script.indexOf('  function groupTasksForDisplay(tasks)');
const end = script.indexOf('  function taskCardHeaderSignature(', start);
assert.ok(start >= 0 && end > start);
function screen() {
  const state = {venue: 'okx', activeTaskCardOrderByVenue: Object.create(null)};
  const group = vm.runInNewContext(script.slice(start, end) + '\ngroupTasksForDisplay;', {state});
  return {state, group};
}
function task(id, ts, active = true, extra = {}) {
  return {task_id: id, action: 'close', is_active: active, updated_ts_ms: ts,
    state: active ? 'PAUSED_BASIS' : 'HALTED', ...extra};
}
const ids = entries => Array.from(entries, e => e.cardId);

test('WLFI/CFX/APE retain their positions through alternating price and risk updates', () => {
  const {group} = screen();
  const w = task('wlfi', 300, true, {ccy: 'WLFI', close_verification: {reason: 'WLFI residual'}});
  const c = task('cfx', 200, true, {ccy: 'CFX', close_verification: {reason: 'CFX residual'}});
  const a = task('ape', 100, true, {ccy: 'APE', close_verification: {reason: 'APE residual'}});
  assert.deepEqual(ids(group([w,c,a])), ['wlfi','cfx','ape']);
  for (let i = 0; i < 30; i++) {
    const changed = [c,a,w][i % 3];
    changed.updated_ts_ms = 1000 + i;
    changed.state = i % 2 ? 'RUNNING' : 'PAUSED_BASIS';
    const rows = group([a,c,w]);
    assert.deepEqual(ids(rows), ['wlfi','cfx','ape']);
    for (const row of rows) {
      assert.strictEqual(row.displayTask, row.primary);
      assert.equal(row.primary.close_verification.reason, row.primary.ccy + ' residual');
    }
    assert.equal(rows.find(r => r.cardId === changed.task_id).displayTask.state, changed.state);
  }
});

test('new active cards append without displacing existing active cards', () => {
  const {group} = screen();
  const w = task('wlfi', 200), c = task('cfx', 100), a = task('ape', 900);
  group([w,c]);
  assert.deepEqual(ids(group([a,c,w])), ['wlfi','cfx','ape']);
});

test('stopping and explicitly reactivating a task preserve the other running positions', () => {
  const {group} = screen();
  const w = task('wlfi', 300), c = task('cfx', 200), a = task('ape', 100);
  group([w,c,a]);
  c.is_active = false; c.state = 'HALTED'; c.updated_ts_ms = 1000;
  assert.deepEqual(ids(group([c,a,w])), ['wlfi','ape','cfx']);
  c.is_active = true; c.state = 'RUNNING';
  assert.deepEqual(ids(group([c,a,w])), ['wlfi','ape','cfx']);
});

test('history continues sorting by latest update and active cards remain first', () => {
  const {group} = screen();
  const live = task('live', 1), h1 = task('history-1', 100, false), h2 = task('history-2', 200, false);
  assert.deepEqual(ids(group([h1,h2,live])), ['live','history-2','history-1']);
  h1.updated_ts_ms = 300;
  assert.deepEqual(ids(group([h2,live,h1])), ['live','history-1','history-2']);
});

test('linked closes retain parent card identity and the correct live task', () => {
  const {group} = screen();
  const parent = task('open-wlfi', 1, false, {action: 'open', can_create_close: true});
  const close = task('close-wlfi', 200, true, {source_open_task_id: 'open-wlfi', ccy: 'WLFI'});
  const cfx = task('close-cfx', 100, true, {ccy: 'CFX'});
  const first = group([parent,close,cfx]);
  assert.deepEqual(ids(first), ['open-wlfi','close-cfx']);
  assert.strictEqual(first[0].displayTask, close);
  cfx.updated_ts_ms = 300;
  const next = group([cfx,close,parent]);
  assert.deepEqual(ids(next), ['open-wlfi','close-cfx']);
  assert.strictEqual(next[0].displayTask, close);
  assert.equal(next[0].mode, 'closing');
});

test('venue switching cannot reuse another venue ordering', () => {
  const {state,group} = screen();
  const w = task('wlfi', 300), c = task('cfx', 200), a = task('ape', 100);
  group([w,c,a]);
  state.venue = 'binance'; c.updated_ts_ms = 900;
  assert.deepEqual(ids(group([a,c,w])), ['cfx','wlfi','ape']);
  state.venue = 'okx'; a.updated_ts_ms = 1000;
  assert.deepEqual(ids(group([a,c,w])), ['wlfi','cfx','ape']);
});

test('equal timestamps initialize deterministically and stale ranks are pruned', () => {
  const {state,group} = screen();
  assert.deepEqual(ids(group([task('wlfi',1),task('ape',1),task('cfx',1)])), ['ape','cfx','wlfi']);
  group([task('wlfi',3)]);
  assert.deepEqual(Array.from(state.activeTaskCardOrderByVenue.okx), ['wlfi']);
  group([]);
  assert.deepEqual(Array.from(state.activeTaskCardOrderByVenue.okx), []);
});
