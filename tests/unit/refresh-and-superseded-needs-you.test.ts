import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import {
  SNAPSHOT_LIMIT_BYTES,
  type CheckpointRow,
  type EventRow,
  type EventsPageResponse,
  type LinkRow,
  type Snapshot,
  type SourceHealth,
} from '../../src/protocol';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build as esbuild } from 'esbuild';
import { scanBotItems } from '../../src/worker/adapters/bot-items-db';
import { openReadOnly, probe } from '../../src/worker/adapters/schema-probe';
import { project } from '../../src/worker/domain/projection';
import { EventStore } from '../../src/worker/store/event-store';
import {
  buildAttentionItems,
  buildDisplaySnapshot,
  buildRoleCardModels,
  formatPrimaryBucket,
} from '../../src/ui/human-display';

const tempDir = (prefix = 'observer-refresh-reg-') => mkdtempSync(join(tmpdir(), prefix));

const baseCp = (source_instance = 'fixture-refresh-reg'): CheckpointRow => ({
  source_instance,
  generation: 1,
  cursor_json: {},
  last_state_hash: null,
  last_success_at: null,
  last_error_code: null,
  open_gap_since: null,
  gap_reason: null,
});

const okSource = (id: string, at: string): SourceHealth => ({
  id,
  last_success_at: at,
  poll_ms: 2000,
  state: 'ok',
  message: 'ok',
  stale: false,
});

const bindingLink = (
  link_id: string,
  from_type: LinkRow['from_type'],
  from_id: string,
  to_type: LinkRow['to_type'],
  to_id: string,
  valid_from: string,
  evidence_ref: string | null = 'ev-bind',
): LinkRow => ({
  link_id,
  from_type,
  from_id,
  to_type,
  to_id,
  relation: 'binding',
  evidence_ref,
  confidence: 'exact',
  valid_from,
  valid_to: null,
});

const makeEvent = (overrides: Partial<EventRow> & Pick<EventRow, 'event_id' | 'observed_at'>): EventRow => ({
  source: 'synthetic',
  source_instance: 'fixture-refresh-reg',
  source_key: overrides.event_id,
  type: 'state_observed',
  source_time: overrides.observed_at,
  entity_json: {},
  payload_redacted: {},
  evidence_type: 'observed_event',
  confidence: 'exact',
  source_version: 'v1',
  ...overrides,
});

const waitFor = async (predicate: () => boolean, label: string, timeoutMs = 4000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 15));
  }
  assert.fail(`timed out waiting for: ${label}`);
};

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

let sharedIsolatedRoot: string | null = null;
let savedEnv: { HOME?: string; XDG_DATA_HOME?: string; XDG_CONFIG_HOME?: string } | null = null;
let sharedWorkerPromise: Promise<typeof import('../../src/worker/index')> | null = null;

function ensureIsolatedHome(): string {
  if (sharedIsolatedRoot) return sharedIsolatedRoot;
  sharedIsolatedRoot = tempDir('observer-refresh-home-');
  savedEnv = {
    HOME: process.env.HOME,
    XDG_DATA_HOME: process.env.XDG_DATA_HOME,
    XDG_CONFIG_HOME: process.env.XDG_CONFIG_HOME,
  };
  process.env.HOME = sharedIsolatedRoot;
  process.env.XDG_DATA_HOME = join(sharedIsolatedRoot, 'xdg-data');
  process.env.XDG_CONFIG_HOME = join(sharedIsolatedRoot, 'xdg-config');
  return sharedIsolatedRoot;
}

function loadIsolatedWorker(): Promise<typeof import('../../src/worker/index')> {
  ensureIsolatedHome();
  if (!sharedWorkerPromise) {
    sharedWorkerPromise = import('../../src/worker/index');
  }
  return sharedWorkerPromise;
}

after(() => {
  if (savedEnv) {
    if (savedEnv.HOME === undefined) delete process.env.HOME;
    else process.env.HOME = savedEnv.HOME;
    if (savedEnv.XDG_DATA_HOME === undefined) delete process.env.XDG_DATA_HOME;
    else process.env.XDG_DATA_HOME = savedEnv.XDG_DATA_HOME;
    if (savedEnv.XDG_CONFIG_HOME === undefined) delete process.env.XDG_CONFIG_HOME;
    else process.env.XDG_CONFIG_HOME = savedEnv.XDG_CONFIG_HOME;
    savedEnv = null;
  }
  if (sharedIsolatedRoot) {
    rmSync(sharedIsolatedRoot, { recursive: true, force: true });
    sharedIsolatedRoot = null;
  }
});

test('1. packEvents/buildSnapshot never resurrects superseded bot_items needs_you or blocked under 512 KiB budget', async () => {
  const worker = await loadIsolatedWorker();
  const dir = tempDir('observer-pack-superseded-');
  const store = new EventStore(join(dir, 'events.db'));
  try {
    const t0 = Date.parse('2026-12-23T01:00:00.000Z');
    const iso = (sec: number) => new Date(t0 + sec * 1000).toISOString();

    const seedEvents: EventRow[] = [
      // Closed item A: needs_you superseded by working
      makeEvent({
        event_id: 'bot_items:item-closed-working:1',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'needs_you',
        observed_at: iso(1),
        entity_json: { item_id: 'item-closed-working', bot_id: 'bot-wa', agy_seat: 'worker-a', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
        event_kind: 'decision',
        event_label: '等待你的决定',
        task_title: '已转入进行中的旧单据',
      }),
      // Closed item B: needs_you superseded by done
      makeEvent({
        event_id: 'bot_items:item-closed-done:1',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'needs_you',
        observed_at: iso(2),
        entity_json: { item_id: 'item-closed-done', bot_id: 'bot-wb', agy_seat: 'worker-b', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
        event_kind: 'decision',
        event_label: '等待你的决定',
        task_title: '已关闭的历史决定',
      }),
      // Closed item C: blocked superseded by done
      makeEvent({
        event_id: 'bot_items:item-closed-blocked:1',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'item_status',
        observed_at: iso(3),
        entity_json: { item_id: 'item-closed-blocked', bot_id: 'bot-qa', agy_seat: 'qa', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'blocked', item_status: 'blocked', state: 'blocked' },
        event_kind: 'blocked',
        event_label: '任务受阻',
        task_title: '已解除的历史阻塞',
      }),
      // Genuinely open item: must be retained under budget pressure
      makeEvent({
        event_id: 'bot_items:item-open-needs:1',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'needs_you',
        observed_at: iso(4),
        entity_json: { item_id: 'item-open-needs', bot_id: 'bot-asst', agy_seat: 'assistant', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
        event_kind: 'decision',
        event_label: '等待你的决定',
        task_title: '当前仍待拍板的新单据',
      }),
      // Superseding transitions placed before the large filler tail
      makeEvent({
        event_id: 'bot_items:item-closed-working:2',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'item_status',
        observed_at: iso(10),
        entity_json: { item_id: 'item-closed-working', bot_id: 'bot-wa', agy_seat: 'worker-a', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'working', item_status: 'working', state: 'working' },
        event_kind: 'other',
        event_label: '状态更新',
      }),
      makeEvent({
        event_id: 'bot_items:item-closed-done:2',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'done',
        observed_at: iso(11),
        entity_json: { item_id: 'item-closed-done', bot_id: 'bot-wb', agy_seat: 'worker-b', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'done', item_status: 'done', state: 'done' },
        event_kind: 'other',
        event_label: '任务完成',
      }),
      makeEvent({
        event_id: 'bot_items:item-closed-blocked:2',
        source: 'bot_items',
        source_instance: 'fixture-bot-items',
        type: 'done',
        observed_at: iso(12),
        entity_json: { item_id: 'item-closed-blocked', bot_id: 'bot-qa', agy_seat: 'qa', project_id: 'proj-p' },
        payload_redacted: { table: 'item_events', status: 'done', item_status: 'done', state: 'done' },
        event_kind: 'other',
        event_label: '任务完成',
      }),
    ];

    // Push total serialized payload cleanly past 512 KiB (staying under recent(1500) cap).
    const fillerText = 'SYNTH_BUDGET_FILLER_'.repeat(55); // ~1.1 KiB per event
    for (let i = 0; i < 650; i++) {
      seedEvents.push(
        makeEvent({
          event_id: `filler:${i}`,
          source: 'synthetic',
          source_instance: 'fixture-filler',
          type: 'state_observed',
          observed_at: iso(20 + i),
          entity_json: { project_id: 'proj-p', session_id: `sess-filler-${i % 8}` },
          payload_redacted: { state: 'working', note: fillerText },
          event_kind: 'other',
        }),
      );
    }

    // Append in bounded batches so EventStore accepts every row.
    const batchSize = 50;
    for (let i = 0; i < seedEvents.length; i += batchSize) {
      store.append(seedEvents.slice(i, i + batchSize), baseCp('fixture-pack-superseded'));
    }

    const snap = worker.buildSnapshot(
      store,
      [okSource('fixture-bot-items', iso(700))],
      1,
      iso(700),
    );
    const snapBytes = Buffer.byteLength(JSON.stringify(snap), 'utf8');
    assert.ok(snapBytes <= SNAPSHOT_LIMIT_BYTES, `snapshot exceeded 512 KiB: ${snapBytes}`);
    assert.equal(snap.has_more, true, 'budget pressure must actually truncate snapshot events');
    assert.ok(snap.events.length < seedEvents.length, 'snapshot must pack down total event count');

    const ids = new Set(snap.events.map(e => e.event_id));
    assert.equal(
      ids.has('bot_items:item-closed-working:1'),
      false,
      'superseded needs_you (-> working) must NOT be resurrected',
    );
    assert.equal(
      ids.has('bot_items:item-closed-done:1'),
      false,
      'superseded needs_you (-> done) must NOT be resurrected',
    );
    assert.equal(
      ids.has('bot_items:item-closed-blocked:1'),
      false,
      'superseded blocked (-> done) must NOT be resurrected',
    );
    assert.equal(
      ids.has('bot_items:item-open-needs:1'),
      true,
      'genuinely open needs_you item must remain retained under 512 KiB budget',
    );
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('2. bot-items-db waiting_ask_at resolves item_events.id FK and rejects unmatched FK / numeric strings', async () => {
  const dir = tempDir('observer-waiting-ask-');
  const dbPath = join(dir, 'bot-items.sqlite');
  const db = new DatabaseSync(dbPath);
  const tBase = Date.parse('2026-12-23T08:00:00.000Z');
  const expectedEventMs = Date.parse('2026-12-23T08:15:30.000Z');
  const expectedEventIso = new Date(expectedEventMs).toISOString();

  try {
    db.exec(`
      CREATE TABLE items (
        uid TEXT PRIMARY KEY,
        number INTEGER,
        owner_bot_id TEXT NOT NULL,
        title TEXT NOT NULL,
        description TEXT,
        close_note TEXT,
        status TEXT NOT NULL,
        question_event INTEGER,
        wait_event INTEGER,
        version INTEGER,
        last_event_id INTEGER,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        last_activity_at INTEGER,
        closed_at INTEGER,
        snoozed_until INTEGER,
        assignee_kind TEXT
      );
      CREATE TABLE item_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        item_uid TEXT NOT NULL,
        kind TEXT NOT NULL,
        data TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE item_links (
        item_uid TEXT NOT NULL,
        kind TEXT NOT NULL,
        ref TEXT NOT NULL,
        added_event INTEGER
      );
      CREATE TABLE item_waiting_asks (
        item_uid TEXT NOT NULL,
        ask TEXT NOT NULL,
        at INTEGER
      );
    `);

    const insItem = db.prepare(
      `INSERT INTO items (uid, number, owner_bot_id, title, status, created_at, updated_at, last_activity_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    );
    insItem.run('item-fk-match', 1, 'bot-asst', 'FK 命中项', 'needs_you', tBase, tBase + 5_000, tBase + 5_000);
    insItem.run('item-fk-miss', 2, 'bot-wa', 'FK 未命中项', 'needs_you', tBase, tBase + 6_000, tBase + 6_000);

    db.prepare('INSERT INTO item_events (id, item_uid, kind, data, created_at) VALUES (?, ?, ?, ?, ?)').run(
      42,
      'item-fk-match',
      'status',
      '{"to":"needs_you"}',
      expectedEventMs,
    );

    const insAsk = db.prepare('INSERT INTO item_waiting_asks (item_uid, ask, at) VALUES (?, ?, ?)');
    // Integer FK matching item_events.id = 42 -> must resolve to event_created_at
    insAsk.run('item-fk-match', 'SYNTH_ASK_MATCH', 42);
    // Unmatched integer FK -> must omit waiting_ask_at (never 1970-01-01)
    insAsk.run('item-fk-miss', 'SYNTH_ASK_MISS', 999999);
  } finally {
    db.close();
  }

  // Separate TEXT-typed column DB to guarantee SQLite preserves numeric strings as strings.
  const strDbPath = join(dir, 'bot-items-str.sqlite');
  const strDb = new DatabaseSync(strDbPath);
  try {
    strDb.exec(`
      CREATE TABLE items (
        uid TEXT PRIMARY KEY,
        owner_bot_id TEXT NOT NULL,
        title TEXT NOT NULL,
        status TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE item_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        item_uid TEXT NOT NULL,
        kind TEXT NOT NULL,
        data TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE item_waiting_asks (
        item_uid TEXT NOT NULL,
        ask TEXT NOT NULL,
        at TEXT
      );
    `);
    strDb
      .prepare('INSERT INTO items (uid, owner_bot_id, title, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)')
      .run('item-num-str-epoch', 'bot-wb', '数字字符串毫秒', 'needs_you', tBase, tBase + 7_000);
    strDb
      .prepare('INSERT INTO items (uid, owner_bot_id, title, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)')
      .run('item-num-str-fk', 'bot-qa', '数字字符串外键', 'needs_you', tBase, tBase + 8_000);
    strDb
      .prepare('INSERT INTO item_waiting_asks (item_uid, ask, at) VALUES (?, ?, ?)')
      .run('item-num-str-epoch', 'SYNTH_ASK_NUMSTR_EPOCH', '1700000000000');
    strDb
      .prepare('INSERT INTO item_waiting_asks (item_uid, ask, at) VALUES (?, ?, ?)')
      .run('item-num-str-fk', 'SYNTH_ASK_NUMSTR_FK', '42');
  } finally {
    strDb.close();
  }

  try {
    const ro = await openReadOnly(dbPath, [dir]);
    let schema: ReturnType<typeof probe>;
    try {
      schema = probe(ro);
    } finally {
      ro.close();
    }
    const res = await scanBotItems(dbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: schema.fingerprint,
      botSeatMap: {
        'bot-asst': 'assistant',
        'bot-wa': 'worker-a',
      },
    });
    assert.equal(res.reason, 'ok');

    const itemRow = (events: EventRow[], uid: string) => {
      const ev = events.find(
        e => e.entity_json.item_id === uid && e.payload_redacted.table === 'items',
      );
      assert.ok(ev, `missing items row event for ${uid}`);
      return ev;
    };

    const matched = itemRow(res.events, 'item-fk-match');
    assert.equal(matched.payload_redacted.waiting_ask_count, 1);
    assert.equal(matched.payload_redacted.waiting_ask_at, expectedEventIso);

    const missed = itemRow(res.events, 'item-fk-miss');
    assert.equal(missed.payload_redacted.waiting_ask_count, 1);
    assert.equal(
      Object.prototype.hasOwnProperty.call(missed.payload_redacted, 'waiting_ask_at'),
      false,
      'unmatched integer FK must omit waiting_ask_at instead of emitting 1970-01-01',
    );

    const roStr = await openReadOnly(strDbPath, [dir]);
    let strSchema: ReturnType<typeof probe>;
    try {
      strSchema = probe(roStr);
    } finally {
      roStr.close();
    }
    const strRes = await scanBotItems(strDbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: strSchema.fingerprint,
      botSeatMap: {
        'bot-wb': 'worker-b',
        'bot-qa': 'qa',
      },
    });
    assert.equal(strRes.reason, 'ok');

    for (const uid of ['item-num-str-epoch', 'item-num-str-fk']) {
      const numStr = itemRow(strRes.events, uid);
      assert.equal(numStr.payload_redacted.waiting_ask_count, 1);
      assert.equal(
        Object.prototype.hasOwnProperty.call(numStr.payload_redacted, 'waiting_ask_at'),
        false,
        `numeric string in item_waiting_asks.at (${uid}) must omit waiting_ask_at`,
      );
    }

    for (const ev of [...res.events, ...strRes.events]) {
      const rawAt = ev.payload_redacted.waiting_ask_at;
      if (typeof rawAt === 'string') {
        assert.equal(rawAt.startsWith('1970-'), false, `waiting_ask_at leaked epoch 1970: ${rawAt}`);
      }
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('3. activate(mockOrca) coalesces unpaginated snapshot.get with 1s cooldown, skips paginated, and refresh bypasses cooldown', async () => {
  const isolatedRoot = ensureIsolatedHome();
  const expectedPrivateDir =
    process.platform === 'darwin'
      ? join(isolatedRoot, 'Library', 'Application Support', 'seat-observer')
      : join(isolatedRoot, 'xdg-data', 'seat-observer');
  const dbPath = join(expectedPrivateDir, 'events.db');
  mkdirSync(dirname(dbPath), { recursive: true });

  const nowIso = new Date().toISOString();
  const seedStore = new EventStore(dbPath);
  seedStore.append(
    [
      makeEvent({
        event_id: 'coalesce-seed-1',
        observed_at: nowIso,
        source_instance: 'fixture-coalesce',
        entity_json: { project_id: 'proj-c', session_id: 'sess-c1', agy_seat: 'worker-a' },
        payload_redacted: { state: 'working' },
      }),
    ],
    baseCp('fixture-coalesce'),
    false,
    [bindingLink('c-link-1', 'session', 'sess-c1', 'seat', 'worker-a', nowIso, 'coalesce-seed-1')],
  );
  seedStore.close();

  const panelHandlers = new Map<string, (input: unknown) => unknown>();
  const commandHandlers = new Map<string, () => unknown>();
  let wsListCalls = 0;
  let inFlightCalls = 0;

  const mockOrca = {
    api: { major: 1, minor: 10 },
    grantedCapabilities: [] as const,
    host: {
      has: (name: string) => name === 'workspace.list' || name === 'agents.list',
      call: async (name: string) => {
        inFlightCalls += 1;
        try {
          if (name === 'workspace.list') {
            wsListCalls += 1;
            return {
              workspaces: [
                { id: 'ws-c1', name: 'child-c1', projectId: 'proj-c', status: { state: 'working', terminalCount: 1 } },
              ],
              truncated: false,
            };
          }
          if (name === 'agents.list') {
            return {
              agents: [{ sessionId: 'sess-c1', state: 'working', stateStartedAt: Date.now() - 10_000 }],
            };
          }
          return {};
        } finally {
          inFlightCalls -= 1;
        }
      },
    },
    commands: {
      register: (id: string, handler: () => unknown) => {
        commandHandlers.set(id, handler);
      },
    },
    events: {
      on: () => {},
    },
    panels: {
      handle: (name: string, handler: (input: unknown) => unknown) => {
        panelHandlers.set(name, handler);
      },
      post: () => {},
    },
    log: () => {},
  };

  let worker: typeof import('../../src/worker/index') | null = null;
  try {
    worker = await loadIsolatedWorker();
    await worker.default(mockOrca);

    // Wait for initial tick() poll to complete (sets lastFullRefreshAt).
    await waitFor(() => wsListCalls >= 1 && inFlightCalls === 0, 'initial tick poll');
    await sleep(40);
    const afterInitial = wsListCalls;

    // 3a. Immediate unpaginated snapshot.get within 1s cooldown must NOT trigger a new scan.
    const initialSnap = panelHandlers.get('snapshot.get')!(undefined) as Snapshot;
    assert.ok(initialSnap.next_cursor, 'initial snapshot should carry a valid next_cursor');
    await sleep(60);
    assert.equal(wsListCalls, afterInitial, 'unpaginated snapshot.get inside 1s cooldown must coalesce/skip');

    // 3b. Wait past the 1s cooldown (scheduler interval is 10s without active editor heartbeat).
    await sleep(1100);
    assert.equal(wsListCalls, afterInitial, 'no background tick expected during 1.1s wait');

    // Paginated snapshot.get (cursor / after_seq) MUST skip refresh even past cooldown.
    panelHandlers.get('snapshot.get')!({ cursor: initialSnap.next_cursor });
    panelHandlers.get('snapshot.get')!({ after_seq: 0 });
    await sleep(80);
    assert.equal(wsListCalls, afterInitial, 'paginated snapshot.get (cursor/after_seq) must skip refresh');

    // 3c. Unpaginated snapshot.get past cooldown triggers 1 coalesced scan.
    panelHandlers.get('snapshot.get')!(undefined);
    await waitFor(() => wsListCalls === afterInitial + 1 && inFlightCalls === 0, 'unpaginated refresh after cooldown');
    await sleep(40);

    // Second immediate unpaginated call is suppressed by the 1s cooldown.
    panelHandlers.get('snapshot.get')!({});
    await sleep(80);
    assert.equal(wsListCalls, afterInitial + 1, 'second unpaginated call within 1s cooldown must skip');

    // 3d. commands.register('refresh') MUST bypass cooldown and execute a real scan immediately.
    commandHandlers.get('refresh')!();
    await waitFor(() => wsListCalls === afterInitial + 2 && inFlightCalls === 0, 'refresh command bypasses cooldown');
  } finally {
    if (worker) await worker.deactivate();
  }
});

test('4. UI trusts authoritative live seat.needs_you=0 while preserving real needs_you, blocked, and replay', () => {
  const t0 = Date.parse('2026-12-23T09:00:00.000Z');
  const iso = (m: number) => new Date(t0 + m * 60_000).toISOString();

  const events: EventRow[] = [
    // Orphaned needs_you on scout (live seat says needs_you=0, idle)
    makeEvent({
      event_id: 'orphan-scout-need',
      seq: 1,
      source: 'bot_items',
      type: 'needs_you',
      observed_at: iso(1),
      entity_json: { item_id: 'item-orphan', bot_id: 'bot-scout', agy_seat: 'scout', project_id: 'proj-u' },
      payload_redacted: { table: 'item_events', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
      event_kind: 'decision',
      event_label: '等待你的决定',
      task_title: 'LEAKED_ORPHAN_TITLE_SHOULD_NOT_SHOW',
      summary: 'LEAKED_ORPHAN_SUMMARY',
      project_name: 'LEAKED_PROJECT',
    }),
    // Real needs_you on assistant (live seat says needs_you=1, waiting_human)
    makeEvent({
      event_id: 'real-asst-need',
      seq: 2,
      source: 'bot_items',
      type: 'needs_you',
      observed_at: iso(2),
      entity_json: { item_id: 'item-real', bot_id: 'bot-asst', agy_seat: 'assistant', project_id: 'proj-u' },
      payload_redacted: { table: 'item_events', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
      event_kind: 'decision',
      event_label: '等待你的决定',
      task_title: '真实待拍板事项',
      summary: '需要你确认继续推进',
      project_name: '协作观察台',
    }),
    // Blocked seat on worker-b (live seat says needs_you=0, blocked)
    makeEvent({
      event_id: 'real-wb-blocked',
      seq: 3,
      source: 'bot_items',
      type: 'item_status',
      observed_at: iso(3),
      entity_json: { item_id: 'item-block', bot_id: 'bot-wb', agy_seat: 'worker-b', project_id: 'proj-u' },
      payload_redacted: { table: 'items', status: 'blocked', item_status: 'blocked', state: 'blocked' },
      event_kind: 'blocked',
      event_label: '任务受阻',
      task_title: '远端环境受阻',
      summary: '等待权限恢复',
      project_name: '接口网关',
    }),
  ];

  const links: LinkRow[] = [
    bindingLink('u-b-scout', 'bot', 'bot-scout', 'seat', 'scout', iso(0), 'orphan-scout-need'),
    bindingLink('u-b-asst', 'bot', 'bot-asst', 'seat', 'assistant', iso(0), 'real-asst-need'),
    bindingLink('u-b-wb', 'bot', 'bot-wb', 'seat', 'worker-b', iso(0), 'real-wb-blocked'),
  ];

  const liveSnap: Snapshot = {
    version: 10,
    generated_at: iso(10),
    mode: 'live',
    seats: [
      { id: 'assistant', role: '主秘书', state: 'waiting_human', needs_you: 1, sessions: 1, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null, project_name: '协作观察台', task_title: '真实待拍板事项', summary: '需要你确认继续推进' },
      { id: 'coordinator', role: '协调者', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
      { id: 'worker-a', role: 'Worker A', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
      { id: 'worker-b', role: 'Worker B', state: 'blocked', needs_you: 0, sessions: 1, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null, project_name: '接口网关', task_title: '远端环境受阻', summary: '等待权限恢复' },
      { id: 'qa', role: '只读盲审 QA', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: true, usage_tokens: null, quota_fraction: null },
      { id: 'scout', role: '侦察与限额替补', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
    ],
    nodes: [],
    edges: [],
    events,
    sources: [okSource('src-u', iso(10))],
    links,
    unlinked: [],
    open_gaps: [],
    has_more: false,
    reset_required: false,
  };

  // Live mode: orphan suppressed on scout, real needs_you & blocked preserved
  const liveProjected = project(events, links, [okSource('src-u', iso(10))], iso(10), 10);
  const liveProjectedScout = liveProjected.seats.find(s => s.id === 'scout')!;
  assert.equal(liveProjectedScout.state, 'waiting_human', 'precondition: project() sees orphaned needs_you event');
  assert.equal(liveProjectedScout.needs_you, 1);

  const liveDisplay = buildDisplaySnapshot(liveProjected, liveSnap, iso(10), false);
  const scoutDisplaySeat = liveDisplay.seats.find(s => s.id === 'scout')!;
  assert.equal(scoutDisplaySeat.state, 'idle');
  assert.equal(scoutDisplaySeat.needs_you, 0);
  assert.equal(scoutDisplaySeat.task_title, null, 'live display must not leak orphaned task_title');
  assert.equal(scoutDisplaySeat.summary, null, 'live display must not leak orphaned summary');
  assert.equal(scoutDisplaySeat.project_name, null, 'live display must not leak orphaned project_name');

  const liveModels = buildRoleCardModels({
    view: liveDisplay,
    links,
    telemetryMap: new Map(),
    atIso: iso(10),
    isReplay: false,
    inReplayGap: false,
  });
  const scoutModel = liveModels.find(m => m.id === 'scout')!;
  assert.equal(scoutModel.state, 'idle');
  assert.equal(formatPrimaryBucket(scoutModel.state, scoutModel.needsYouCount, false).label, '空闲');
  assert.equal(scoutModel.needsYouCount, 0);
  assert.equal(scoutModel.taskTitle.includes('LEAKED_ORPHAN_TITLE'), false);

  const asstModel = liveModels.find(m => m.id === 'assistant')!;
  assert.equal(asstModel.state, 'waiting_human');
  assert.equal(formatPrimaryBucket(asstModel.state, asstModel.needsYouCount, false).label, '等你拍板');
  assert.equal(asstModel.needsYouCount, 1);

  const wbModel = liveModels.find(m => m.id === 'worker-b')!;
  assert.equal(wbModel.state, 'blocked');
  assert.equal(formatPrimaryBucket(wbModel.state, wbModel.needsYouCount, false).label, '等你拍板');

  const liveAttention = buildAttentionItems({
    roleModels: liveModels,
    view: liveDisplay,
    links,
    atIso: iso(10),
    inReplayGap: false,
    isReplay: false,
  });
  assert.equal(liveAttention.some(a => a.seatId === 'scout'), false, 'scout must have 0 attention items');
  assert.equal(liveAttention.some(a => a.seatId === 'assistant'), true, 'real needs_you must remain in attention');
  assert.equal(liveAttention.some(a => a.seatId === 'worker-b'), true, 'blocked seat must remain in attention');
  assert.equal(
    liveAttention.some(a => a.title.includes('LEAKED_ORPHAN_TITLE')),
    false,
    'leaked orphan title must not appear in attention items',
  );

  // Replay mode (isReplay = true): historical needs_you event on scout IS preserved
  const replayDisplay = buildDisplaySnapshot(liveProjected, liveSnap, iso(10), true);
  const replayModels = buildRoleCardModels({
    view: replayDisplay,
    links,
    telemetryMap: new Map(),
    atIso: iso(10),
    isReplay: true,
    inReplayGap: false,
  });
  const replayScout = replayModels.find(m => m.id === 'scout')!;
  assert.equal(replayScout.state, 'waiting_human');
  assert.equal(replayScout.needsYouCount, 1);
  const replayAttention = buildAttentionItems({
    roleModels: replayModels,
    view: replayDisplay,
    links,
    atIso: iso(10),
    inReplayGap: false,
    isReplay: true,
  });
  assert.equal(
    replayAttention.some(a => a.seatId === 'scout'),
    true,
    'isReplay=true must preserve historical needs_you event on scout',
  );

  // Pure idle orphan case (only scout has orphan needs_you, everyone else idle) -> 0 attention items total
  const orphanOnlySnap: Snapshot = {
    ...liveSnap,
    events: [events[0]],
    links: [links[0]],
    seats: liveSnap.seats.map(s =>
      s.id === 'assistant' || s.id === 'worker-b'
        ? { ...s, state: 'idle', needs_you: 0, project_name: null, task_title: null, summary: null }
        : s,
    ),
  };
  const orphanOnlyProjected = project([events[0]], [links[0]], [okSource('src-u', iso(10))], iso(10), 10);
  const orphanOnlyDisplay = buildDisplaySnapshot(orphanOnlyProjected, orphanOnlySnap, iso(10), false);
  const orphanOnlyModels = buildRoleCardModels({
    view: orphanOnlyDisplay,
    links: [links[0]],
    telemetryMap: new Map(),
    atIso: iso(10),
    isReplay: false,
    inReplayGap: false,
  });
  const orphanOnlyAttention = buildAttentionItems({
    roleModels: orphanOnlyModels,
    view: orphanOnlyDisplay,
    links: [links[0]],
    atIso: iso(10),
    inReplayGap: false,
    isReplay: false,
  });
  assert.equal(orphanOnlyAttention.length, 0);
});

test('5. cockpit-store replaces stale events on non-backfill refresh and retains backfill-loaded history', async () => {
  const savedWindow = (globalThis as { window?: unknown }).window;
  const savedLocation = (globalThis as { location?: unknown }).location;
  const bundleDir = tempDir('observer-store-bundle-');
  try {
    let nextSnapshot: Snapshot | null = null;
    const deferred: { resolve: ((s: Snapshot) => void) | null } = { resolve: null };
    let nextPage: EventsPageResponse | null = null;

    (globalThis as { location?: unknown }).location = { search: '' };
    (globalThis as { window?: unknown }).window = {
      orca: {
        plugin: {
          request: async (name: string) => {
            if (name === 'snapshot.get') {
              if (nextSnapshot) {
                const s = nextSnapshot;
                nextSnapshot = null;
                return s;
              }
              return await new Promise<Snapshot>(resolveFn => {
                deferred.resolve = resolveFn;
              });
            }
            if (name === 'events.page') {
              assert.ok(nextPage, 'unexpected events.page call');
              const p = nextPage;
              nextPage = null;
              return p;
            }
            return { ok: true };
          },
          on: () => ({ dispose: () => {} }),
        },
      },
    };

    const bundleOut = join(bundleDir, 'cockpit-store.mjs');
    await esbuild({
      entryPoints: [resolve('src/ui/store/cockpit-store.ts')],
      outfile: bundleOut,
      bundle: true,
      format: 'esm',
      platform: 'neutral',
      mainFields: ['module', 'main'],
      conditions: ['import', 'module', 'default'],
      define: {
        'import.meta.env': JSON.stringify({ VITE_BUILD_MOCK: '0' }),
        'process.env.NODE_ENV': JSON.stringify('production'),
      },
    });
    const { useCockpit } = (await import(pathToFileURL(bundleOut).href)) as typeof import('../../src/ui/store/cockpit-store');
    const t0 = Date.parse('2026-12-23T10:00:00.000Z');
    const iso = (m: number) => new Date(t0 + m * 60_000).toISOString();

    const makeSnap = (version: number, evs: EventRow[], hasMore = false, cursor: string | null = null): Snapshot => ({
      version,
      generated_at: iso(version),
      mode: 'live',
      seats: [
        { id: 'assistant', role: '主秘书', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
        { id: 'coordinator', role: '协调者', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
        { id: 'worker-a', role: 'Worker A', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
        { id: 'worker-b', role: 'Worker B', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
        { id: 'qa', role: '只读盲审 QA', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: true, usage_tokens: null, quota_fraction: null },
        { id: 'scout', role: '侦察与限额替补', state: 'idle', needs_you: 0, sessions: 0, qa_round: null, qa_applicable: false, usage_tokens: null, quota_fraction: null },
      ],
      nodes: [],
      edges: [],
      events: evs,
      sources: [okSource('src-store', iso(version))],
      links: [],
      unlinked: [],
      open_gaps: [],
      next_cursor: cursor,
      has_more: hasMore,
      reset_required: false,
    });

    const staleEvent = makeEvent({ event_id: 'ev-stale-orphan', seq: 10, observed_at: iso(1), type: 'needs_you', event_kind: 'decision' });
    const freshEvent = makeEvent({ event_id: 'ev-fresh-live', seq: 12, observed_at: iso(2), type: 'done', event_kind: 'completed' });
    const backfillEvent = makeEvent({ event_id: 'ev-backfill-hist', seq: 5, observed_at: iso(0), type: 'dispatch', event_kind: 'assignment' });
    const afterBackfillEvent = makeEvent({ event_id: 'ev-after-backfill', seq: 15, observed_at: iso(3), type: 'done', event_kind: 'completed' });

    // 5a. Initial refresh populates stale packed window
    nextSnapshot = makeSnap(1, [staleEvent], true, 'cur-1');
    await useCockpit.getState().refresh();
    assert.deepEqual(
      useCockpit.getState().snapshot?.events.map(e => e.event_id),
      ['ev-stale-orphan'],
    );
    assert.equal(useCockpit.getState().refreshing, false);
    assert.ok(useCockpit.getState().lastRefreshedAt);

    // 5b. Non-backfill refresh sets refreshing=true in flight, clears on finish, and replaces stale event
    const pendingResolvers: Array<(s: Snapshot) => void> = [];
    deferred.resolve = null;
    const refreshPromise = useCockpit.getState().refresh();
    if (deferred.resolve) pendingResolvers.push(deferred.resolve);
    assert.equal(useCockpit.getState().refreshing, true, 'refreshing must be true while snapshot.get is in flight');
    assert.equal(useCockpit.getState().busy, true);
    assert.equal(pendingResolvers.length, 1, 'snapshot.get promise should be pending');
    pendingResolvers[0](makeSnap(2, [freshEvent], true, 'cur-2'));
    await refreshPromise;

    assert.equal(useCockpit.getState().refreshing, false);
    assert.equal(useCockpit.getState().busy, false);
    assert.ok(useCockpit.getState().lastRefreshedAt);
    assert.deepEqual(
      useCockpit.getState().snapshot?.events.map(e => e.event_id),
      ['ev-fresh-live'],
      'non-backfill refresh must replace stale packed events cleanly',
    );

    // 5c. After loadMoreEvents loads extra history, subsequent refresh MUST retain it
    nextPage = {
      events: [backfillEvent],
      next_cursor: null,
      last_seq: 5,
      has_more: false,
      reset_required: false,
    };
    await useCockpit.getState().loadMoreEvents();
    assert.equal(useCockpit.getState().hasLoadedExtraPages, true);
    assert.deepEqual(
      useCockpit.getState().snapshot?.events.map(e => e.event_id),
      ['ev-backfill-hist', 'ev-fresh-live'],
    );

    nextSnapshot = makeSnap(3, [afterBackfillEvent], false, null);
    await useCockpit.getState().refresh();
    assert.deepEqual(
      useCockpit.getState().snapshot?.events.map(e => e.event_id),
      ['ev-backfill-hist', 'ev-fresh-live', 'ev-after-backfill'],
      'refresh after loading extra history pages must retain backfill-loaded history',
    );
  } finally {
    rmSync(bundleDir, { recursive: true, force: true });
    if (savedWindow === undefined) delete (globalThis as { window?: unknown }).window;
    else (globalThis as { window?: unknown }).window = savedWindow;
    if (savedLocation === undefined) delete (globalThis as { location?: unknown }).location;
    else (globalThis as { location?: unknown }).location = savedLocation;
  }
});
