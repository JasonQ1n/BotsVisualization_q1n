import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import {
  SNAPSHOT_LIMIT_BYTES,
  type CheckpointRow,
  type EventRow,
  type LinkRow,
  type SourceHealth,
} from '../../src/protocol';
import { openReadOnly, probe } from '../../src/worker/adapters/schema-probe';
import { scanBotItems } from '../../src/worker/adapters/bot-items-db';
import { scanSessionDomainOrcaV1 } from '../../src/worker/adapters/session-domain-db';
import { classifyEvent } from '../../src/worker/domain/display';
import { project } from '../../src/worker/domain/projection';
import { EventStore } from '../../src/worker/store/event-store';
import { buildSnapshot } from '../../src/worker/index';
import {
  buildRecentHandoffs,
  buildRoleCardModels,
  formatClockTime,
  formatClockTimeWithSeconds,
  formatLocalDateTime,
} from '../../src/ui/human-display';
import { synthesizeUnloadedSeqGapEvents } from '../../src/ui/editor/evidence-model';

const tempDir = (prefix = 'observer-live-reg-') => mkdtempSync(join(tmpdir(), prefix));

function assertStrictJsonValue(value: unknown, path = '$', seen = new Set<object>()): void {
  if (value === null) return;
  const t = typeof value;
  if (t === 'boolean' || t === 'string') return;
  if (t === 'number') {
    if (!Number.isFinite(value as number)) {
      throw new Error(`non-finite number at ${path}: ${String(value)}`);
    }
    if (Object.is(value, -0)) {
      throw new Error(`negative zero (-0) at ${path}`);
    }
    return;
  }
  if (t !== 'object') {
    throw new Error(`disallowed primitive type "${t}" at ${path}`);
  }
  const obj = value as object;
  if (seen.has(obj)) {
    throw new Error(`circular reference at ${path}`);
  }
  const enumSymbols = Object.getOwnPropertySymbols(obj).filter(sym =>
    Object.prototype.propertyIsEnumerable.call(obj, sym),
  );
  if (enumSymbols.length > 0) {
    throw new Error(`own enumerable symbol key at ${path}`);
  }
  seen.add(obj);
  try {
    if (Array.isArray(obj)) {
      assert.equal(Object.getPrototypeOf(obj), Array.prototype, `non-plain array at ${path}`);
      for (let i = 0; i < obj.length; i++) {
        assert.equal(Object.prototype.hasOwnProperty.call(obj, i), true, `sparse hole at ${path}[${i}]`);
        const desc = Object.getOwnPropertyDescriptor(obj, i);
        assert.ok(desc && 'value' in desc, `non-data descriptor at ${path}[${i}]`);
        assertStrictJsonValue(desc.value, `${path}[${i}]`, seen);
      }
      return;
    }
    assert.equal(Object.getPrototypeOf(obj), Object.prototype, `non-plain object at ${path}`);
    for (const key of Object.keys(obj)) {
      const desc = Object.getOwnPropertyDescriptor(obj, key);
      assert.ok(desc && 'value' in desc, `non-data descriptor at ${path}.${key}`);
      if (desc.value === undefined) {
        throw new Error(`own enumerable undefined property at ${path}.${key}`);
      }
      assertStrictJsonValue(desc.value, `${path}.${key}`, seen);
    }
  } finally {
    seen.delete(obj);
  }
}

const baseCp = (source_instance: string): CheckpointRow => ({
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

const seatLink = (
  link_id: string,
  from_type: LinkRow['from_type'],
  from_id: string,
  seat: LinkRow['to_id'],
  valid_from: string,
  evidence_ref: string | null = null,
): LinkRow => ({
  link_id,
  from_type,
  from_id,
  to_type: 'seat',
  to_id: seat,
  relation: 'binding',
  evidence_ref,
  confidence: 'exact',
  valid_from,
  valid_to: null,
});

function makeEvent(overrides: Partial<EventRow> & Pick<EventRow, 'event_id' | 'observed_at'>): EventRow {
  return {
    source: overrides.source ?? 'orchestration',
    source_instance: overrides.source_instance ?? 'src-reg',
    source_key: overrides.source_key ?? `sk-${overrides.event_id}`,
    type: overrides.type ?? 'state_observed',
    source_time: overrides.source_time === undefined ? overrides.observed_at : overrides.source_time,
    observed_at: overrides.observed_at,
    entity_json: overrides.entity_json ?? {},
    payload_redacted: overrides.payload_redacted ?? {},
    evidence_type: overrides.evidence_type ?? 'observed_snapshot',
    confidence: overrides.confidence ?? 'exact',
    source_version: overrides.source_version ?? 'v1',
    event_id: overrides.event_id,
    ...(overrides.seq !== undefined ? { seq: overrides.seq } : {}),
    ...(overrides.event_kind !== undefined ? { event_kind: overrides.event_kind } : {}),
    ...(overrides.event_label !== undefined ? { event_label: overrides.event_label } : {}),
    ...(overrides.task_title !== undefined ? { task_title: overrides.task_title } : {}),
    ...(overrides.summary !== undefined ? { summary: overrides.summary } : {}),
    ...(overrides.project_name !== undefined ? { project_name: overrides.project_name } : {}),
  };
}

function appendInBatches(store: EventStore, events: EventRow[], links: LinkRow[] = []): void {
  const cp = baseCp('src-reg');
  let batch: EventRow[] = [];
  let bytes = 2;
  let sentLinks = false;
  for (const ev of events) {
    const size = Buffer.byteLength(JSON.stringify(ev), 'utf8') + 1;
    if (batch.length > 0 && (batch.length >= 150 || bytes + size > 240 * 1024)) {
      const res = store.append(batch, cp, false, sentLinks ? [] : links);
      assert.equal(res.mode, 'normal');
      sentLinks = true;
      batch = [];
      bytes = 2;
    }
    batch.push(ev);
    bytes += size;
  }
  if (batch.length > 0) {
    const res = store.append(batch, cp, false, sentLinks ? [] : links);
    assert.equal(res.mode, 'normal');
  }
}

// ---------------------------------------------------------------------------
// 1. External waiting vs stale done & needs_you (PR #18)
// ---------------------------------------------------------------------------

test('external waiting item overrides stale done without inflating seat.needs_you and clears on wait_ended/working/done', () => {
  const t0 = Date.parse('2026-12-20T01:00:00.000Z');
  const iso = (m: number) => new Date(t0 + m * 60_000).toISOString();
  const links: LinkRow[] = [
    seatLink('l-bot-wa', 'bot', 'bot-wa', 'worker-a', iso(-60), 'ev-done-old'),
    seatLink('l-bot-asst', 'bot', 'bot-asst', 'assistant', iso(-60), 'ev-human-need'),
  ];
  const sources = [okSource('src-items', iso(20))];

  const doneOld = makeEvent({
    event_id: 'ev-done-old',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_event',
    observed_at: iso(1),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-old' },
    payload_redacted: { table: 'item_events', status: 'done', item_status: 'done', state: 'done' },
    task_title: '已完成的历史单据',
    summary: '任务已完成',
  });
  const extWait = makeEvent({
    event_id: 'ev-ext-wait',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_status',
    observed_at: iso(5),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-wait' },
    payload_redacted: { table: 'items', item_status: 'waiting', status: 'waiting', state: 'idle' },
    task_title: '等待外部接口回归结果',
    summary: '等待上游 CI 回调确认',
  });
  const oldItemClosesLater = makeEvent({
    event_id: 'ev-done-old-later',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_event',
    observed_at: iso(7),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-old' },
    payload_redacted: { table: 'item_events', status: 'done', item_status: 'done', state: 'done' },
    task_title: '已完成的历史单据',
    summary: '任务已完成',
  });
  const humanNeed = makeEvent({
    event_id: 'ev-human-need',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'needs_you',
    observed_at: iso(6),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-asst', item_id: 'item-ask' },
    payload_redacted: { table: 'items', status: 'needs_you', item_status: 'needs_you', state: 'waiting_human' },
    task_title: '确认发布范围',
    summary: '需要你拍板本次发布范围',
  });

  // classifyEvent recognizes bot_items item_status='waiting' as external wait decision
  const waitCls = classifyEvent(extWait);
  assert.equal(waitCls.event_kind, 'decision');
  assert.equal(waitCls.event_label, '等待外部条件');

  const projWaiting = project([doneOld, extWait, humanNeed, oldItemClosesLater], links, sources, iso(10), 1);
  assertStrictJsonValue(projWaiting);

  const waWaiting = projWaiting.seats.find(s => s.id === 'worker-a')!;
  const asstNeed = projWaiting.seats.find(s => s.id === 'assistant')!;
  assert.equal(waWaiting.state, 'idle', 'external waiting must override stale done to idle');
  assert.equal(waWaiting.needs_you, 0, 'external waiting must not inflate seat.needs_you');
  assert.equal(waWaiting.task_title, '等待外部接口回归结果');
  assert.match(waWaiting.summary ?? '', /等待中/);
  assert.match(waWaiting.summary ?? '', /等待外部接口回归结果/);
  assert.doesNotMatch(waWaiting.summary ?? '', /任务已完成/);
  assert.equal(asstNeed.state, 'waiting_human');
  assert.equal(asstNeed.needs_you, 1);

  // Verify UI role card model reflects 等待中 and never stale 任务已完成
  const roleModels = buildRoleCardModels({
    view: projWaiting,
    links,
    telemetryMap: new Map(),
    atIso: iso(10),
    isReplay: false,
    inReplayGap: false,
  });
  const waCard = roleModels.find(r => r.id === 'worker-a')!;
  assert.equal(waCard.state, 'waiting');
  assert.equal(waCard.statusLabel, '等待中');
  assert.doesNotMatch(waCard.summary ?? '', /任务已完成/);

  // Clear via wait_ended (emits to_status: 'working', item_status: 'working', state: 'working')
  const waitEnded = makeEvent({
    event_id: 'ev-wait-ended',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_event',
    observed_at: iso(11),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-wait' },
    payload_redacted: {
      table: 'item_events',
      item_event_kind: 'wait_ended',
      from_status: 'waiting',
      to_status: 'working',
      item_status: 'working',
      state: 'working',
    },
    task_title: '继续推进接口回归',
    summary: '外部条件已满足，恢复执行',
  });
  const projWaitEnded = project([doneOld, extWait, waitEnded], links, sources, iso(12), 2);
  assertStrictJsonValue(projWaitEnded);
  const waAfterWaitEnd = projWaitEnded.seats.find(s => s.id === 'worker-a')!;
  assert.equal(waAfterWaitEnd.state, 'working');
  assert.equal(waAfterWaitEnd.needs_you, 0);

  // Clear via direct item_status: 'working'
  const workingEv = makeEvent({
    event_id: 'ev-working',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_event',
    observed_at: iso(12),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-wait' },
    payload_redacted: { table: 'item_events', item_status: 'working', to_status: 'working', state: 'working' },
  });
  const projWorking = project([doneOld, extWait, workingEv], links, sources, iso(13), 3);
  assert.equal(projWorking.seats.find(s => s.id === 'worker-a')!.state, 'working');
  assert.equal(projWorking.seats.find(s => s.id === 'worker-a')!.needs_you, 0);

  // Clear via item_status: 'done'
  const doneNow = makeEvent({
    event_id: 'ev-done-now',
    source: 'bot_items',
    source_instance: 'src-items',
    type: 'item_event',
    observed_at: iso(14),
    entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa', item_id: 'item-wait' },
    payload_redacted: { table: 'item_events', item_status: 'done', to_status: 'done', state: 'done' },
  });
  const projDone = project([doneOld, extWait, doneNow], links, sources, iso(15), 4);
  assertStrictJsonValue(projDone);
  assert.equal(projDone.seats.find(s => s.id === 'worker-a')!.state, 'done');
  assert.equal(projDone.seats.find(s => s.id === 'worker-a')!.needs_you, 0);
});

test('scanBotItems emits item_status on status, wait_ended, and items snapshot rows', async () => {
  const dir = tempDir('observer-scan-wait-');
  const dbPath = join(dir, 'bot-items.sqlite');
  try {
    const db = new DatabaseSync(dbPath);
    db.exec(`
      CREATE TABLE items (
        uid TEXT PRIMARY KEY, number INTEGER, owner_bot_id TEXT NOT NULL, title TEXT NOT NULL,
        description TEXT, close_note TEXT, status TEXT NOT NULL, question_event INTEGER,
        wait_event INTEGER, version INTEGER, last_event_id INTEGER, created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL, last_activity_at INTEGER, closed_at INTEGER,
        snoozed_until INTEGER, assignee_kind TEXT
      );
      CREATE TABLE item_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, item_uid TEXT NOT NULL, kind TEXT NOT NULL,
        data TEXT, created_at INTEGER NOT NULL
      );
      CREATE TABLE item_links (
        item_uid TEXT NOT NULL, kind TEXT NOT NULL, ref TEXT NOT NULL, added_event INTEGER
      );
      CREATE TABLE item_waiting_asks (
        item_uid TEXT NOT NULL, ask TEXT NOT NULL, at INTEGER
      );
    `);
    const tBase = Date.parse('2026-12-20T01:00:00.000Z');
    db.prepare(
      `INSERT INTO items (uid, number, owner_bot_id, title, description, close_note, status, question_event, wait_event, version, last_event_id, created_at, updated_at, last_activity_at, closed_at, snoozed_until, assignee_kind)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run('item-ext', 11, 'bot-wa', '等待外部测试环境', null, null, 'waiting', null, 1, 2, 2, tBase, tBase + 10_000, tBase + 10_000, null, null, 'bot');
    db.prepare('INSERT INTO item_events (item_uid, kind, data, created_at) VALUES (?, ?, ?, ?)').run(
      'item-ext',
      'status',
      JSON.stringify({ from: 'working', to: 'waiting' }),
      tBase + 5_000,
    );
    db.prepare('INSERT INTO item_events (item_uid, kind, data, created_at) VALUES (?, ?, ?, ?)').run(
      'item-ext',
      'wait_ended',
      JSON.stringify({}),
      tBase + 10_000,
    );
    db.close();

    const ro = await openReadOnly(dbPath, [dir]);
    const schema = probe(ro);
    ro.close();
    const res = await scanBotItems(dbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: schema.fingerprint,
      botSeatMap: { 'bot-wa': 'worker-a' },
    });
    assertStrictJsonValue(res);

    const statusEv = res.events.find(e => e.payload_redacted.item_event_kind === 'status');
    const waitEndEv = res.events.find(e => e.payload_redacted.item_event_kind === 'wait_ended');
    const itemSnapEv = res.events.find(e => e.payload_redacted.table === 'items');
    assert.ok(statusEv && waitEndEv && itemSnapEv);
    assert.equal(statusEv.payload_redacted.item_status, 'waiting');
    assert.equal(waitEndEv.payload_redacted.item_status, 'working');
    assert.equal(itemSnapEv.payload_redacted.item_status, 'waiting');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// 2. Priority-aware packEvents('tail') + recentMilestones + contiguous 'head'
// ---------------------------------------------------------------------------

test('EventStore.recentMilestones preserves milestone types under heavy other-event flood and filters project_id', () => {
  const dir = tempDir('observer-milestones-');
  const store = new EventStore(join(dir, 'store.db'));
  try {
    const t0 = Date.parse('2026-12-20T00:00:00.000Z');
    const iso = (s: number) => new Date(t0 + s * 1000).toISOString();
    const events: EventRow[] = [
      makeEvent({ event_id: 'ms-handoff', type: 'handoff', observed_at: iso(1), entity_json: { project_id: 'proj-alpha' }, event_kind: 'handoff', task_title: '交接复核' }),
      makeEvent({ event_id: 'ms-decision', type: 'needs_you', observed_at: iso(2), entity_json: { project_id: 'proj-beta' }, event_kind: 'decision', task_title: '待决事项' }),
      makeEvent({ event_id: 'ms-blocked', type: 'state_observed', observed_at: iso(3), entity_json: { project_id: 'proj-alpha' }, payload_redacted: { state: 'blocked' }, event_kind: 'blocked', task_title: '阻塞记录' }),
      makeEvent({ event_id: 'ms-gap', type: 'gap', evidence_type: 'gap', confidence: 'unknown', source_time: null, observed_at: iso(4), entity_json: {}, payload_redacted: { from: iso(3), to: iso(4), reason: 'collector_unobserved' }, event_kind: 'gap' }),
    ];
    for (let i = 0; i < 400; i++) {
      const types: EventRow['type'][] = ['journal_event', 'usage', 'session_observed', 'agent_status'];
      events.push(
        makeEvent({
          event_id: `noise-${i}`,
          type: types[i % types.length],
          observed_at: iso(10 + i),
          entity_json: { project_id: i % 2 === 0 ? 'proj-alpha' : 'proj-beta' },
          payload_redacted: { state: 'working' },
          event_kind: 'other',
        }),
      );
    }
    appendInBatches(store, events);

    const allMs = store.recentMilestones(600);
    const ids = allMs.map(e => e.event_id);
    assert.deepEqual(ids, ['ms-handoff', 'ms-decision', 'ms-blocked', 'ms-gap']);

    const alphaMs = store.recentMilestones(600, 'proj-alpha');
    assert.deepEqual(
      alphaMs.map(e => e.event_id),
      ['ms-handoff', 'ms-blocked', 'ms-gap'],
      'project-scoped recentMilestones must retain project milestones plus global gap events',
    );

    assert.throws(() => store.recentMilestones(10, '../bad-id'), /无效项目筛选标识/);
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('priority-aware tail buildSnapshot retains milestones inside 524,288 B while head pagination stays contiguous', () => {
  const dir = tempDir('observer-pack-tail-');
  const store = new EventStore(join(dir, 'store.db'));
  try {
    const t0 = Date.parse('2026-12-20T00:00:00.000Z');
    const iso = (s: number) => new Date(t0 + s * 1000).toISOString();
    const links: LinkRow[] = [
      seatLink('l-wa', 'bot', 'bot-wa', 'worker-a', iso(-60), 'ev-ms-handoff'),
      seatLink('l-qa', 'bot', 'bot-qa', 'qa', iso(-60), 'ev-ms-qa'),
    ];
    const events: EventRow[] = [
      makeEvent({ event_id: 'ev-ms-handoff', type: 'handoff', observed_at: iso(1), entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa' }, payload_redacted: { state: 'done' }, event_kind: 'handoff', task_title: '关键交接' }),
      makeEvent({ event_id: 'ev-ms-qa', type: 'qa_reject', source: 'qa', observed_at: iso(2), entity_json: { project_id: 'proj-alpha', bot_id: 'bot-qa' }, payload_redacted: { round: 1, state: 'working' }, event_kind: 'qa_feedback', task_title: '首轮盲审反馈' }),
      makeEvent({ event_id: 'ev-ms-decision', type: 'needs_you', observed_at: iso(3), entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa' }, payload_redacted: { state: 'waiting_human' }, event_kind: 'decision', task_title: '待你决定' }),
      makeEvent({ event_id: 'ev-ms-blocked', type: 'state_observed', observed_at: iso(4), entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa' }, payload_redacted: { state: 'blocked' }, event_kind: 'blocked', task_title: '受阻任务' }),
      makeEvent({ event_id: 'ev-ms-gap', type: 'gap', evidence_type: 'gap', confidence: 'unknown', source_time: null, observed_at: iso(5), entity_json: {}, payload_redacted: { from: iso(4), to: iso(5), reason: 'collector_unobserved' }, event_kind: 'gap' }),
    ];

    // Flood with large high-volume 'journal_event' ('other') rows so total exceeds
    // SNAPSHOT_LIMIT_BYTES (524,288 B) AND recent(1500) cap, while recentMilestones(600)
    // retains the early milestone rows and packEvents('tail') prioritizes them inside budget.
    const pad = 'x'.repeat(700);
    const floodCount = 1600;
    for (let i = 0; i < floodCount; i++) {
      events.push(
        makeEvent({
          event_id: `ev-other-${String(i).padStart(4, '0')}`,
          type: 'journal_event',
          observed_at: iso(10 + i),
          entity_json: { project_id: 'proj-alpha', bot_id: 'bot-wa' },
          payload_redacted: { state: 'working', note: pad },
          event_kind: 'other',
        }),
      );
    }
    appendInBatches(store, events, links);

    const sources = [okSource('src-reg', iso(1700))];
    const tailSnap = buildSnapshot(store, sources, 1, iso(1700));
    const tailBytes = Buffer.byteLength(JSON.stringify(tailSnap), 'utf8');
    assert.ok(tailBytes <= SNAPSHOT_LIMIT_BYTES, `tail snapshot ${tailBytes} exceeds ${SNAPSHOT_LIMIT_BYTES}`);
    assert.equal(tailSnap.has_more, true);
    assertStrictJsonValue(tailSnap);

    const tailIds = new Set(tailSnap.events.map(e => e.event_id));
    for (const required of ['ev-ms-handoff', 'ev-ms-qa', 'ev-ms-decision', 'ev-ms-blocked', 'ev-ms-gap']) {
      assert.ok(tailIds.has(required), `tail snapshot dropped priority milestone ${required}`);
    }
    const lastId = `ev-other-${String(floodCount - 1).padStart(4, '0')}`;
    assert.ok(tailIds.has(lastId), 'tail snapshot must anchor the newest event');
    const tailSeqs = tailSnap.events.map(e => e.seq ?? 0);
    for (let i = 1; i < tailSeqs.length; i++) {
      assert.ok(tailSeqs[i] > tailSeqs[i - 1], 'tail snapshot events must stay strictly sorted by seq');
    }

    // Paginated 'head' mode must remain contiguous with zero skips/reordering.
    const page1 = buildSnapshot(store, sources, 1, iso(1700), { after_seq: 0, limit: 250 });
    const page1Bytes = Buffer.byteLength(JSON.stringify(page1), 'utf8');
    assert.ok(page1Bytes <= SNAPSHOT_LIMIT_BYTES);
    assertStrictJsonValue(page1);
    assert.ok(page1.events.length >= 2);
    assert.equal(page1.events[0].event_id, 'ev-ms-handoff');
    const p1Seqs = page1.events.map(e => e.seq ?? 0);
    for (let i = 1; i < p1Seqs.length; i++) {
      assert.equal(p1Seqs[i], p1Seqs[i - 1] + 1, `head pagination must be contiguous at index ${i}`);
    }
    assert.equal(page1.has_more, true);
    assert.ok(page1.next_cursor);

    const page2 = buildSnapshot(store, sources, 1, iso(1700), { cursor: page1.next_cursor!, limit: 250 });
    assert.ok(Buffer.byteLength(JSON.stringify(page2), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
    assertStrictJsonValue(page2);
    assert.equal(page2.events[0].seq, p1Seqs.at(-1)! + 1, 'second head page must resume immediately after page 1');
    const p2Seqs = page2.events.map(e => e.seq ?? 0);
    for (let i = 1; i < p2Seqs.length; i++) {
      assert.equal(p2Seqs[i], p2Seqs[i - 1] + 1, `head page 2 must be contiguous at index ${i}`);
    }
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// 3. unlinked deduplication, conflicts preserved, session->session fallback
// ---------------------------------------------------------------------------

test('unlinked deduplicates repeated noise/events, keeps conflicts, avoids false exact links, and resolves session->session message fallback', () => {
  const t0 = Date.parse('2026-12-20T02:00:00.000Z');
  const iso = (m: number) => new Date(t0 + m * 60_000).toISOString();
  const sources = [okSource('src-reg', iso(30))];

  const events: EventRow[] = [
    // Unlinked 'other' events should be dropped from unlinked list entirely.
    makeEvent({ event_id: 'ul-other-1', source_key: 'sk-o1', observed_at: iso(1), entity_json: { session_id: 's-orphan-1' }, event_kind: 'other' }),
    makeEvent({ event_id: 'ul-other-2', source_key: 'sk-o2', observed_at: iso(2), entity_json: { session_id: 's-orphan-2' }, event_kind: 'other' }),
    // Duplicate non-other unlinked events with same (source_instance, source_key, reason) collapse to 1.
    makeEvent({ event_id: 'ul-dup-1', source_key: 'sk-dup', type: 'handoff', observed_at: iso(3), entity_json: { session_id: 's-orphan-dup' }, event_kind: 'handoff' }),
    makeEvent({ event_id: 'ul-dup-2', source_key: 'sk-dup', type: 'handoff', observed_at: iso(4), entity_json: { session_id: 's-orphan-dup' }, event_kind: 'handoff' }),
    // Binding conflicts must always be kept per event_id even when sharing source_key.
    makeEvent({ event_id: 'ul-cf-1', source_key: 'sk-cf', type: 'dispatch', observed_at: iso(5), entity_json: { session_id: 's-conflict' }, event_kind: 'assignment' }),
    makeEvent({ event_id: 'ul-cf-2', source_key: 'sk-cf', type: 'dispatch', observed_at: iso(6), entity_json: { session_id: 's-conflict' }, event_kind: 'assignment' }),
    // Real anchored events for session->session fallback & ambiguity checks.
    makeEvent({ event_id: 'ev-wa', type: 'dispatch', observed_at: iso(7), entity_json: { project_id: 'proj-a', session_id: 's-wa', task_id: 't-shared' }, event_kind: 'assignment' }),
    makeEvent({ event_id: 'ev-wb', type: 'dispatch', observed_at: iso(8), entity_json: { project_id: 'proj-b', session_id: 's-wb', task_id: 't-shared' }, event_kind: 'assignment' }),
    makeEvent({ event_id: 'ev-unscoped', type: 'dispatch', observed_at: iso(9), entity_json: { session_id: 's-qa', task_id: 't-uniq' }, event_kind: 'assignment' }),
    makeEvent({ event_id: 'ev-scoped', type: 'dispatch', observed_at: iso(10), entity_json: { project_id: 'proj-a', session_id: 's-qa', task_id: 't-uniq' }, event_kind: 'assignment' }),
    // Exact message link between sessions bound to worker-a / qa with no item:* session nodes
    makeEvent({ event_id: 'ev-msg-s2s', type: 'handoff', observed_at: iso(11), entity_json: { project_id: 'proj-a', bot_id: 'bot-wa-msg' }, event_kind: 'handoff' }),
    makeEvent({ event_id: 'ev-msg-self', type: 'handoff', observed_at: iso(12), entity_json: { project_id: 'proj-a', bot_id: 'bot-wa-msg' }, event_kind: 'handoff' }),
  ];

  const links: LinkRow[] = [
    // Conflict binding on disjoint seats (worker-b / scout) so worker-a / qa stay clean
    seatLink('l-cf-a', 'session', 's-conflict', 'worker-b', iso(-60), 'ul-cf-1'),
    seatLink('l-cf-b', 'session', 's-conflict', 'scout', iso(-60), 'ul-cf-2'),
    // Valid distinct seats
    seatLink('l-s-wa', 'session', 's-wa', 'worker-a', iso(-60), 'ev-wa'),
    seatLink('l-s-wb', 'session', 's-wb', 'coordinator', iso(-60), 'ev-wb'),
    seatLink('l-s-qa', 'session', 's-qa', 'qa', iso(-60), 'ev-scoped'),
    seatLink('l-s-msg-from', 'session', 's-msg-from', 'worker-a', iso(-60), 'ev-msg-s2s'),
    seatLink('l-s-msg-to', 'session', 's-msg-to', 'qa', iso(-60), 'ev-msg-s2s'),
    seatLink('l-b-wa-msg', 'bot', 'bot-wa-msg', 'worker-a', iso(-60), 'ev-msg-s2s'),
    // Session -> session exact message link with no session item node -> resolves via seatResolver fallback
    {
      link_id: 'l-msg-s2s',
      from_type: 'session',
      from_id: 's-msg-from',
      to_type: 'session',
      to_id: 's-msg-to',
      relation: 'message',
      evidence_ref: 'ev-msg-s2s',
      confidence: 'exact',
      valid_from: iso(-60),
      valid_to: null,
    },
    // Self-loop message link -> must NOT emit seat:worker-a -> seat:worker-a
    {
      link_id: 'l-msg-self',
      from_type: 'session',
      from_id: 's-msg-from',
      to_type: 'session',
      to_id: 's-msg-from',
      relation: 'message',
      evidence_ref: 'ev-msg-self',
      confidence: 'exact',
      valid_from: iso(-60),
      valid_to: null,
    },
    // Ambiguous cross-project task endpoint -> must NOT emit false exact edge
    {
      link_id: 'l-ambig-task',
      from_type: 'seat',
      from_id: 'coordinator',
      to_type: 'task',
      to_id: 't-shared',
      relation: 'dependency',
      evidence_ref: 'ev-wa',
      confidence: 'exact',
      valid_from: iso(-60),
      valid_to: null,
    },
    // Duplicate missing-endpoint link referencing out-of-window event -> ignored in unlinked
    {
      link_id: 'l-missing-outside',
      from_type: 'session',
      from_id: 's-gone-1',
      to_type: 'session',
      to_id: 's-gone-2',
      relation: 'message',
      evidence_ref: 'ev-not-in-window',
      confidence: 'exact',
      valid_from: iso(-60),
      valid_to: null,
    },
    // Unscoped + single real project task -> resolves unambiguously
    {
      link_id: 'l-unscoped-ok',
      from_type: 'seat',
      from_id: 'worker-a',
      to_type: 'task',
      to_id: 't-uniq',
      relation: 'dependency',
      evidence_ref: 'ev-scoped',
      confidence: 'exact',
      valid_from: iso(-60),
      valid_to: null,
    },
  ];

  const projected = project(events, links, sources, iso(20), 1);
  assertStrictJsonValue(projected);

  const unlinked = projected.unlinked ?? [];
  const ulIds = unlinked.map(u => u.event_id);
  assert.ok(!ulIds.includes('ul-other-1') && !ulIds.includes('ul-other-2'), 'other unlinked events excluded');
  const dupCount = unlinked.filter(u => u.event_id === 'ul-dup-1' || u.event_id === 'ul-dup-2').length;
  assert.equal(dupCount, 1, 'duplicate non-other unlinked events must deduplicate');
  assert.ok(ulIds.includes('ul-cf-1') && ulIds.includes('ul-cf-2'), 'all binding conflicts must be preserved');
  assert.ok(!ulIds.includes('ev-not-in-window'), 'out-of-window link refs must not pollute unlinked');

  assert.ok(
    projected.edges.some(e => e.id === 'l-msg-s2s' && e.from === 'seat:worker-a' && e.to === 'seat:qa'),
    'exact session->session message link must resolve via seatResolver fallback',
  );
  assert.ok(
    !projected.edges.some(e => e.from === e.to),
    'self-edges must never be emitted',
  );
  assert.ok(
    !projected.edges.some(e => e.id === 'l-ambig-task'),
    'ambiguous cross-project task link must not emit a false exact edge',
  );
  assert.ok(
    projected.edges.some(e => e.id === 'l-unscoped-ok' && e.to === 'item:proj-a:task:t-uniq'),
    'unscoped + single real project task must resolve cleanly',
  );
});

// ---------------------------------------------------------------------------
// 4. Bot-home workspace filtering (botHomeProjectIds + ws-* exclusion)
// ---------------------------------------------------------------------------

test('botHomeProjectIds detects bot-home folders, invalidates cache on non-bot event, and filters ws-* bot-home from project_name and project:* nodes', () => {
  const dir = tempDir('observer-bothome-');
  const store = new EventStore(join(dir, 'store.db'));
  try {
    const t0 = Date.parse('2026-12-20T03:00:00.000Z');
    const iso = (m: number) => new Date(t0 + m * 60_000).toISOString();
    const links: LinkRow[] = [
      seatLink('l-bot-home', 'session', 's-bot-home', 'assistant', iso(-60), 'ev-j-bot'),
      seatLink('l-real', 'session', 's-real', 'worker-a', iso(-60), 'ev-j-real'),
    ];
    const events: EventRow[] = [
      // Bot-home agent session record (canonical)
      makeEvent({
        event_id: 'ev-rec-bot',
        source: 'session_domain',
        type: 'session_observed',
        observed_at: iso(1),
        entity_json: { session_id: 's-bot-home' },
        payload_redacted: { table: 'agent_session_records', launch_dir_kind: 'canonical', launch_dir_key: 'bot-alpha' },
      }),
      // Journal row tying bot-home session to ws-bothome-1 via folder:*
      makeEvent({
        event_id: 'ev-j-bot',
        source: 'session_domain',
        type: 'session_observed',
        observed_at: iso(2),
        entity_json: { session_id: 's-bot-home', project_id: 'ws-bothome-1' },
        payload_redacted: { table: 'journal_chat_state', workspace_id: 'folder:bot-alpha', state: 'working' },
        project_name: 'bot-alpha',
      }),
      // Explicit workspace_kind: 'bot_home'
      makeEvent({
        event_id: 'ev-j-bot-flag',
        source: 'session_domain',
        type: 'session_observed',
        observed_at: iso(3),
        entity_json: { session_id: 's-bot-home', project_id: 'ws-bothome-2' },
        payload_redacted: { table: 'journal_chat_state', workspace_id: 'folder:bot-beta', workspace_kind: 'bot_home', state: 'working' },
      }),
      // Real non-bot session and project
      makeEvent({
        event_id: 'ev-rec-real',
        source: 'session_domain',
        type: 'session_observed',
        observed_at: iso(4),
        entity_json: { session_id: 's-real' },
        payload_redacted: { table: 'agent_session_records', launch_dir_kind: 'unknown' },
      }),
      makeEvent({
        event_id: 'ev-j-real',
        source: 'session_domain',
        type: 'dispatch',
        observed_at: iso(5),
        entity_json: { session_id: 's-real', project_id: 'proj-real' },
        payload_redacted: { table: 'journal_chat_state', workspace_id: 'wt-real', state: 'working' },
        project_name: '真实业务项目',
      }),
    ];
    appendInBatches(store, events, links);

    assert.deepEqual(store.botHomeProjectIds(), ['ws-bothome-1', 'ws-bothome-2']);

    const snap = buildSnapshot(store, [okSource('src-reg', iso(10))], 1, iso(10), undefined, {
      metadata: {
        projectNamesById: { 'ws-bothome-1': 'bot-alpha', 'proj-real': '真实业务项目' },
        projectNamesByWorkspaceId: { 'folder:bot-alpha': 'bot-alpha', 'wt-real': '真实业务项目' },
      },
    });
    assertStrictJsonValue(snap);

    const nodeIds = snap.nodes.map(n => n.id);
    assert.ok(!nodeIds.includes('project:ws-bothome-1'), 'bot-home ws-* must not emit project:* node');
    assert.ok(!nodeIds.includes('project:ws-bothome-2'), 'flagged bot-home ws-* must not emit project:* node');
    assert.ok(nodeIds.includes('project:proj-real'), 'real project:* node must be preserved');

    const botHomeEv = snap.events.find(e => e.event_id === 'ev-j-bot')!;
    assert.equal(botHomeEv.entity_json.project_id, undefined, 'bot-home event project_id must be stripped');
    assert.equal(botHomeEv.project_name, undefined, 'bot-home event project_name must be excluded');
    const asstSeat = snap.seats.find(s => s.id === 'assistant')!;
    assert.equal(asstSeat.project_name, undefined, 'bot-home project name must not leak to seat.project_name');
    const waSeat = snap.seats.find(s => s.id === 'worker-a')!;
    assert.equal(waSeat.project_name, '真实业务项目');

    // Cache invalidation: appending a non-bot session row for ws-bothome-1 un-ignores it.
    appendInBatches(store, [
      makeEvent({
        event_id: 'ev-j-now-real',
        source: 'session_domain',
        type: 'session_observed',
        observed_at: iso(11),
        entity_json: { session_id: 's-real', project_id: 'ws-bothome-1' },
        payload_redacted: { table: 'journal_chat_state', workspace_id: 'wt-real-2', state: 'working' },
      }),
    ]);
    assert.deepEqual(store.botHomeProjectIds(), ['ws-bothome-2']);
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('scanSessionDomainOrcaV1 omits project_id and marks workspace_kind bot_home for folder:* bot-home sessions', async () => {
  const dir = tempDir('observer-sdom-bothome-');
  const dbPath = join(dir, 'sdom.sqlite');
  try {
    const db = new DatabaseSync(dbPath);
    db.exec(`
      CREATE TABLE agent_session_records (session_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);
      CREATE TABLE journal_chat_state (
        session_id TEXT PRIMARY KEY,
        workspace_id TEXT,
        epoch INTEGER,
        last_sequence INTEGER,
        last_activity_at INTEGER
      );
    `);
    const tBase = Date.parse('2026-12-20T04:00:00.000Z');
    db.prepare('INSERT INTO agent_session_records VALUES (?, ?)').run(
      's-bh',
      JSON.stringify({ sessionId: 's-bh', launchDirectory: '/fixture/.orca/bots/bot-alpha', provider: 'antigravity', createdAt: tBase }),
    );
    db.prepare('INSERT INTO journal_chat_state VALUES (?, ?, ?, ?, ?)').run('s-bh', 'folder:bot-alpha', 1, 1, tBase);
    db.close();

    const ro = await openReadOnly(dbPath, [dir]);
    const schema = probe(ro);
    ro.close();

    const res = await scanSessionDomainOrcaV1(dbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: schema.fingerprint,
      tables: ['agent_session_records', 'journal_chat_state'],
      workspaceProjectMap: { 'folder:bot-alpha': 'ws-folder-bot-alpha' },
    });
    assertStrictJsonValue(res);
    const jEv = res.events.find(e => e.payload_redacted.table === 'journal_chat_state');
    assert.ok(jEv);
    assert.equal(jEv.payload_redacted.workspace_kind, 'bot_home');
    assert.equal(jEv.entity_json.project_id, undefined);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------
// 5. Supporting UI helper checks: local timezone, handoffs, sparse seq jumps
// ---------------------------------------------------------------------------

test('human-display clock helpers match Intl.DateTimeFormat local time and suppress self-handoffs', () => {
  const sampleIso = '2026-12-20T18:07:09.000Z';
  const parts = Object.fromEntries(
    new Intl.DateTimeFormat('en-CA', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    })
      .formatToParts(new Date(sampleIso))
      .map(p => [p.type, p.value]),
  );
  const hh = parts.hour === '24' ? '00' : parts.hour;
  assert.equal(formatClockTime(sampleIso), `${hh}:${parts.minute}`);
  assert.equal(formatClockTimeWithSeconds(sampleIso), `${hh}:${parts.minute}:${parts.second}`);
  assert.equal(formatLocalDateTime(sampleIso), `${parts.year}-${parts.month}-${parts.day} ${hh}:${parts.minute}:${parts.second}`);

  const links: LinkRow[] = [
    seatLink('l-wa', 'session', 's-wa', 'worker-a', '2026-12-20T00:00:00.000Z', 'ho-cross'),
    seatLink('l-qa', 'session', 's-qa', 'qa', '2026-12-20T00:00:00.000Z', 'ho-cross'),
  ];
  const selfHandoff = makeEvent({
    event_id: 'ho-self',
    type: 'handoff',
    observed_at: '2026-12-20T05:00:00.000Z',
    entity_json: { session_id: 's-wa' },
    payload_redacted: { from_session_id: 's-wa', to_session_id: 's-wa', state: 'done' },
    event_kind: 'handoff',
    event_label: '交接已回复',
  });
  const crossHandoff = makeEvent({
    event_id: 'ho-cross',
    type: 'handoff',
    observed_at: '2026-12-20T05:05:00.000Z',
    entity_json: { session_id: 's-wa' },
    payload_redacted: { from_session_id: 's-wa', to_session_id: 's-qa', state: 'done' },
    event_kind: 'handoff',
    event_label: '提交复核',
  });
  const view = project([selfHandoff, crossHandoff], links, [okSource('src-reg', '2026-12-20T05:10:00.000Z')], '2026-12-20T05:10:00.000Z', 1);
  const handoffs = buildRecentHandoffs({
    view,
    links,
    connectors: [],
    atIso: '2026-12-20T05:10:00.000Z',
    inReplayGap: false,
  });
  const crossItem = handoffs.find(h => h.id === 'ho-cross')!;
  assert.equal(crossItem.fromSeat, 'worker-a');
  assert.equal(crossItem.toSeat, 'qa');
  const selfItem = handoffs.find(h => h.id === 'ho-self')!;
  assert.notEqual(selfItem.fromSeat, selfItem.toSeat, 'self-handoff X -> X must be normalized');
  assert.equal(selfItem.toSeat, null);
});

test('synthesizeUnloadedSeqGapEvents emits zero bogus pagination_unloaded bands for sparse pre-tail milestone seq jumps', () => {
  const sparse = [
    makeEvent({ seq: 5, event_id: 'sp-1', type: 'handoff', observed_at: '2026-12-20T01:00:00.000Z', event_kind: 'handoff' }),
    makeEvent({ seq: 420, event_id: 'sp-2', type: 'needs_you', observed_at: '2026-12-20T02:00:00.000Z', event_kind: 'decision' }),
    makeEvent({ seq: 900, event_id: 'sp-3', type: 'done', observed_at: '2026-12-20T03:00:00.000Z', event_kind: 'completed' }),
  ];
  assert.deepEqual(synthesizeUnloadedSeqGapEvents(sparse), []);
  // When pendingHole already contains a milestone seq inside [fromSeq, toSeq], suppress it too.
  assert.deepEqual(
    synthesizeUnloadedSeqGapEvents(sparse, {
      pendingHole: {
        fromSeq: 10,
        toSeq: 850,
        fromIso: '2026-12-20T01:05:00.000Z',
        toIso: '2026-12-20T02:55:00.000Z',
      },
    }),
    [],
  );
});
