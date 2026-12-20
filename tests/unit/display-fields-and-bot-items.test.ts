import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type { CheckpointRow, EventRow, LinkRow, SourceHealth } from '../../src/protocol';
import {
  applyEventDisplayFields,
  buildEventSummary,
  classifyEvent,
  finiteFraction,
  finiteNonNeg,
  isSafeModelName,
  medianFinite,
  normalizeFiniteNumber,
  sanitizeDisplayText,
  sanitizeProjectName,
} from '../../src/worker/domain/display';
import { scanBotItems } from '../../src/worker/adapters/bot-items-db';
import { scanOrchestrationOrcaV1 } from '../../src/worker/adapters/orchestration-db';
import { openReadOnly, probe } from '../../src/worker/adapters/schema-probe';
import { project } from '../../src/worker/domain/projection';
import { EventStore } from '../../src/worker/store/event-store';

const tempDir = (prefix: string) => mkdtempSync(join(tmpdir(), prefix));

/**
 * Recursively asserts strict browser-safe plain JsonValue:
 * rejects undefined (including own enumerable keys with undefined), symbol,
 * function, bigint, NaN/Infinity/-Infinity, -0, non-plain prototypes,
 * sparse arrays, accessor properties, enumerable symbol keys, and cycles.
 */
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

function createBotItemsDb(file: string): void {
  const db = new DatabaseSync(file);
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

    const tBase = Date.parse('2026-12-20T01:00:00.000Z');
    const insItem = db.prepare(
      `INSERT INTO items (uid, number, owner_bot_id, title, description, close_note, status, question_event, wait_event, version, last_event_id, created_at, updated_at, last_activity_at, closed_at, snoozed_until, assignee_kind)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    );
    insItem.run(
      'item-needs-1',
      101,
      'bot-coord',
      '审批发布方案',
      'CANARY_DESC_NEEDS_SECRET_9911',
      'CANARY_CLOSE_NEEDS_SECRET_9912',
      'needs-you',
      10,
      null,
      3,
      10,
      tBase,
      tBase + 10_000,
      tBase + 10_000,
      null,
      null,
      'owner',
    );
    insItem.run(
      'item-wait-1',
      102,
      'bot-worker-a',
      '等待外部 CI 完成',
      'CANARY_DESC_WAIT_SECRET_9921',
      'CANARY_CLOSE_WAIT_SECRET_9922',
      'waiting',
      null,
      20,
      2,
      20,
      tBase + 20_000,
      tBase + 30_000,
      tBase + 30_000,
      null,
      null,
      'bot',
    );
    insItem.run(
      'item-done-1',
      103,
      'bot-qa',
      '完成回归核验 [notes.md](file:///Users/alice/private/notes.md)',
      'CANARY_DESC_DONE_SECRET_9931',
      'CANARY_CLOSE_DONE_SECRET_9932',
      'completed',
      null,
      null,
      4,
      30,
      tBase + 40_000,
      tBase + 50_000,
      tBase + 50_000,
      tBase + 50_000,
      null,
      'bot',
    );

    const insEv = db.prepare(
      'INSERT INTO item_events (id, item_uid, kind, data, created_at) VALUES (?, ?, ?, ?, ?)',
    );
    insEv.run(1, 'item-needs-1', 'made', '{"note":"CANARY_MADE_DATA_8801"}', tBase);
    insEv.run(
      2,
      'item-needs-1',
      'status',
      '{"from":"working","to":"needs_you","note":"CANARY_STATUS_DATA_8802"}',
      tBase + 10_000,
    );
    insEv.run(
      3,
      'item-wait-1',
      'status',
      '{"from":"working","to":"waiting","note":"CANARY_STATUS_DATA_8803"}',
      tBase + 30_000,
    );
    insEv.run(
      4,
      'item-wait-1',
      'wait_ended',
      '{"note":"CANARY_WAIT_ENDED_DATA_8804"}',
      tBase + 35_000,
    );
    // Non-allowlisted event kind must be ignored.
    insEv.run(5, 'item-needs-1', 'comment', '{"body":"CANARY_COMMENT_DATA_8805"}', tBase + 36_000);

    const insLink = db.prepare(
      'INSERT INTO item_links (item_uid, kind, ref, added_event) VALUES (?, ?, ?, ?)',
    );
    insLink.run('item-needs-1', 'dispatch', 'disp-alpha-1', 1);
    insLink.run('item-needs-1', 'pr', 'https://example.invalid/CANARY_PR_URL_7701', 1);
    insLink.run('item-needs-1', 'url', 'https://example.invalid/CANARY_RAW_URL_7702', 2);
    insLink.run('item-wait-1', 'automation', 'auto-CANARY_AUTO_7703', 3);

    db.prepare('INSERT INTO item_waiting_asks (item_uid, ask, at) VALUES (?, ?, ?)').run(
      'item-needs-1',
      'CANARY_WAITING_ASK_TEXT_6601',
      tBase + 11_000,
    );
  } finally {
    db.close();
  }
}

function createOrchestrationDb(file: string): void {
  const db = new DatabaseSync(file);
  try {
    db.exec(`
      CREATE TABLE messages (
        id TEXT PRIMARY KEY,
        run_id TEXT,
        from_handle TEXT,
        to_handle TEXT,
        type TEXT,
        thread_id TEXT,
        read INTEGER,
        sequence INTEGER,
        created_at TEXT,
        delivered_at TEXT,
        reply_to TEXT,
        subject TEXT
      );
      CREATE TABLE bot_requests (
        message_id TEXT PRIMARY KEY,
        root_key TEXT,
        from_bot_id TEXT,
        to_bot_id TEXT,
        purpose TEXT,
        depth INTEGER,
        created_at TEXT,
        taken_by TEXT,
        awaiting INTEGER
      );
      CREATE TABLE open_bot_requests (
        message_id TEXT PRIMARY KEY
      );
      CREATE TABLE bot_request_outcomes (
        message_id TEXT PRIMARY KEY,
        outcome TEXT,
        recorded_at TEXT
      );
      CREATE TABLE dispatch_contexts (
        id TEXT PRIMARY KEY,
        run_id TEXT,
        task_id TEXT,
        status TEXT,
        failure_count INTEGER,
        depth INTEGER,
        dispatched_at TEXT,
        completed_at TEXT,
        created_at TEXT,
        last_heartbeat_at TEXT,
        retry_of_dispatch_id TEXT,
        creator_dispatch_id TEXT,
        assignee_orca_session_id TEXT,
        creator_orca_session_id TEXT,
        for_message_id TEXT,
        follow_up_of_dispatch_id TEXT
      );
      CREATE TABLE worker_dispatches (
        dispatch_id TEXT PRIMARY KEY,
        runtime_epoch INTEGER,
        state TEXT,
        stage TEXT,
        worktree_id TEXT,
        created_at TEXT,
        updated_at TEXT
      );
      CREATE TABLE worker_dock_facts (
        dispatch_id TEXT,
        source TEXT,
        home TEXT,
        state TEXT,
        changed_at INTEGER,
        report_id TEXT,
        model TEXT
      );
      CREATE TABLE tasks (
        id TEXT PRIMARY KEY,
        run_id TEXT,
        parent_id TEXT,
        status TEXT,
        deps TEXT,
        created_at TEXT,
        completed_at TEXT,
        task_title TEXT,
        display_name TEXT
      );
    `);

    const t0 = '2026-12-20T02:00:00.000Z';
    const t1 = '2026-12-20T02:05:00.000Z';
    const t2 = '2026-12-20T02:10:00.000Z';
    const t3 = '2026-12-20T02:15:00.000Z';

    const insMsg = db.prepare(
      'INSERT INTO messages (id, run_id, from_handle, to_handle, type, thread_id, read, sequence, created_at, delivered_at, reply_to, subject) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
    );
    // Handoff present in BOTH messages and bot_requests -> must deduplicate to bot_requests only.
    insMsg.run(
      'msg-handoff-open',
      'run-1',
      'orca_session_id:sess-coord',
      'orca_session_id:sess-wa',
      'handoff',
      'thr-1',
      0,
      1,
      t0,
      t0,
      null,
      'Re: 推进展示字段验收 acme/demo#42',
    );
    // Answered handoff also in both tables -> deduplicated, outcome=answered.
    insMsg.run(
      'msg-handoff-answered',
      'run-1',
      'orca_session_id:sess-wa',
      'orca_session_id:sess-qa',
      'handoff',
      'thr-2',
      1,
      2,
      t1,
      t1,
      'msg-handoff-open',
      'Fwd: 盲审复核 feat/display-fields',
    );
    // Unanswered closed handoff in bot_requests -> state=idle.
    insMsg.run(
      'msg-handoff-unanswered',
      'run-1',
      'orca_session_id:sess-coord',
      'orca_session_id:sess-scout',
      'handoff',
      'thr-3',
      1,
      3,
      t2,
      t2,
      null,
      '调研缓存方案',
    );
    // Non-bot_request handoff in messages only -> kept once.
    insMsg.run(
      'msg-handoff-msgonly',
      'run-1',
      'orca_session_id:sess-coord',
      'orca_session_id:sess-wb',
      'handoff',
      'thr-4',
      0,
      4,
      t3,
      t3,
      null,
      '补充边界回归检查',
    );

    const insBr = db.prepare(
      'INSERT INTO bot_requests (message_id, root_key, from_bot_id, to_bot_id, purpose, depth, created_at, taken_by, awaiting) VALUES (?,?,?,?,?,?,?,?,?)',
    );
    insBr.run('msg-handoff-open', 'rk-open', 'bot-coord', 'bot-wa', 'handoff', 1, t0, null, 0);
    insBr.run('msg-handoff-answered', 'rk-ans', 'bot-wa', 'bot-qa', 'handoff', 1, t1, 'bot-qa', 0);
    insBr.run('msg-handoff-unanswered', 'rk-unans', 'bot-coord', 'bot-scout', 'handoff', 1, t2, null, 1);

    db.prepare('INSERT INTO open_bot_requests (message_id) VALUES (?)').run('msg-handoff-open');
    const insOut = db.prepare(
      'INSERT INTO bot_request_outcomes (message_id, outcome, recorded_at) VALUES (?,?,?)',
    );
    insOut.run('msg-handoff-answered', 'answered', t2);
    insOut.run('msg-handoff-unanswered', 'unanswered', t3);

    db.prepare(
      'INSERT INTO tasks (id, run_id, parent_id, status, deps, created_at, completed_at, task_title, display_name) VALUES (?,?,?,?,?,?,?,?,?)',
    ).run('task-1', 'run-1', null, 'working', '[]', t0, null, '完成展示字段回归', null);
    db.prepare(
      'INSERT INTO worker_dispatches (dispatch_id, runtime_epoch, state, stage, worktree_id, created_at, updated_at) VALUES (?,?,?,?,?,?,?)',
    ).run('disp-1', 1, 'working', 'verify', 'repo-alpha::wt1', t0, t1);
    db.prepare(
      'INSERT INTO dispatch_contexts (id, run_id, task_id, status, failure_count, depth, dispatched_at, completed_at, created_at, last_heartbeat_at, retry_of_dispatch_id, creator_dispatch_id, assignee_orca_session_id, creator_orca_session_id, for_message_id, follow_up_of_dispatch_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
    ).run(
      'disp-1',
      'run-1',
      'task-1',
      'working',
      0,
      0,
      t0,
      null,
      t0,
      t1,
      null,
      null,
      'sess-wa',
      'sess-coord',
      'msg-handoff-open',
      null,
    );
    db.prepare(
      'INSERT INTO worker_dock_facts (dispatch_id, source, home, state, changed_at, report_id, model) VALUES (?,?,?,?,?,?,?)',
    ).run('disp-1', 'sess-wa', 'home', 'working', Date.parse(t1), 'rep-1', 'model-synth-v1');
  } finally {
    db.close();
  }
}

test('display.ts: sanitizeDisplayText strips local links/paths/UUIDs/handles while keeping https, repo#num, and branches', () => {
  const dirty =
    'Re: 查看 [report.md](file:///Users/alice/repo/report.md) 与 file://localhost/C:/work/a.txt ' +
    '以及 file:///tmp/debug.log 和 /Users/alice/secret/app.ts 和 C:\\Users\\alice\\x.ts ' +
    '和 ~/notes/todo.md id=123e4567-e89b-12d3-a456-426614174000 ' +
    'orca_session_id:abc-123 dispatch:disp-9 msg_deadbeef1234 ' +
    '参考 https://github.com/acme/demo/pull/42 acme/demo#42 分支 feat/ui-redesign';

  const clean = sanitizeDisplayText(dirty, { stripReplyPrefix: true, maxLen: 200 });
  assert.ok(clean);
  assert.ok(clean.includes('report.md'), 'markdown file link label should be preserved');
  assert.ok(!clean.includes('file://'), 'bare/localhost/Windows file:// URIs must be stripped');
  assert.ok(!clean.includes('/Users/alice'), 'POSIX path must be stripped');
  assert.ok(!clean.includes('C:\\Users'), 'Windows path must be stripped');
  assert.ok(!clean.includes('~/notes'), 'home path must be stripped');
  assert.ok(!clean.includes('123e4567-e89b-12d3-a456-426614174000'), 'UUID must be stripped');
  assert.ok(!clean.includes('orca_session_id:'), 'internal session handle must be stripped');
  assert.ok(!clean.includes('dispatch:disp-9'), 'dispatch handle must be stripped');
  assert.ok(!clean.includes('msg_deadbeef1234'), 'msg_ handle must be stripped');
  assert.ok(!/^Re:/i.test(clean), 'reply prefix should be stripped when requested');
  assert.ok(clean.includes('https://github.com/acme/demo/pull/42'), 'https URL must be preserved');
  assert.ok(clean.includes('acme/demo#42'), 'owner/repo#num must be preserved');
  assert.ok(clean.includes('feat/ui-redesign'), 'branch name must be preserved');

  // Redacts inline secrets
  const withSecret = sanitizeDisplayText('Bearer supersecret.tok api_key=abc123 ghp_1234567890abcdefghij');
  assert.ok(withSecret);
  assert.ok(!withSecret.includes('supersecret.tok'));
  assert.ok(!withSecret.includes('abc123'));
  assert.ok(!withSecret.includes('ghp_1234567890abcdefghij'));
  assert.ok(withSecret.includes('[已脱敏]'));

  // Only sensitive noise collapses to null
  assert.equal(sanitizeDisplayText('file:///Users/alice/only.md 123e4567-e89b-12d3-a456-426614174000'), null);
  assert.equal(sanitizeDisplayText('   \u0000\u0007  '), null);
  assert.equal(sanitizeDisplayText(123), null);

  // Truncation respects maxLen
  const capped = sanitizeDisplayText('协作面板展示标题'.repeat(20), { maxLen: 16 });
  assert.ok(capped);
  assert.equal(Array.from(capped).length, 16);
  assert.ok(capped.endsWith('…'));

  // Bare Windows drive file URI & POSIX multi-segment relative/custom path
  const winDrive = sanitizeDisplayText('打开 file://C:/Users/dev/out.json 和 /var/log/sys.log');
  assert.ok(winDrive);
  assert.ok(!winDrive.includes('file://'));
  assert.ok(!winDrive.includes('/var/log'));

  const multiSeg = sanitizeDisplayText('同步 /srv/internal/cache/index.json 到 test/ui-redesign-and-display-fields');
  assert.ok(multiSeg);
  assert.ok(!multiSeg.includes('/srv/internal'));
  assert.ok(multiSeg.includes('test/ui-redesign-and-display-fields'));
});

test('display.ts: sanitizeProjectName rejects paths/UUIDs/hashes/secrets and preserves human names', () => {
  assert.equal(sanitizeProjectName('/Users/alice/repo'), null);
  assert.equal(sanitizeProjectName('~/workspace/app'), null);
  assert.equal(sanitizeProjectName('C:\\work\\repo'), null);
  assert.equal(sanitizeProjectName('file:///Users/alice/repo'), null);
  assert.equal(sanitizeProjectName('123e4567-e89b-12d3-a456-426614174000'), null);
  assert.equal(sanitizeProjectName('0123456789abcdef0123456789abcdef'), null);
  assert.equal(sanitizeProjectName('Bearer synthetic-token-value'), null);
  assert.equal(sanitizeProjectName('access_token=secretvalue'), null);
  assert.equal(sanitizeProjectName('api_key=abc123'), null);
  assert.equal(sanitizeProjectName('ghp_1234567890abcdefghij'), null);
  assert.equal(sanitizeProjectName('   '), null);
  assert.equal(sanitizeProjectName(null), null);

  assert.equal(sanitizeProjectName('协作观察台'), '协作观察台');
  assert.equal(sanitizeProjectName('acme/demo'), 'acme/demo');
  assert.equal(sanitizeProjectName('feat/ui-redesign'), 'feat/ui-redesign');
  assert.equal(
    sanitizeProjectName('协作观察台 123e4567-e89b-12d3-a456-426614174000'),
    '协作观察台',
  );
});

test('display.ts: classifyEvent, event_label, summary, and numeric helpers are deterministic', () => {
  assert.deepEqual(
    classifyEvent({ source: 'observer', type: 'gap', payload_redacted: { reason: 'retention_trim' } }),
    { event_kind: 'gap', event_label: '采集覆盖缺口' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'bot_items', type: 'needs_you', payload_redacted: { status: 'needs_you', state: 'waiting_human' } }),
    { event_kind: 'decision', event_label: '等待你的决定' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orca_host', type: 'state_observed', payload_redacted: { state: 'waiting' } }),
    { event_kind: 'decision', event_label: '等待外部条件' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orchestration', type: 'state_observed', payload_redacted: { state: 'blocked' } }),
    { event_kind: 'blocked', event_label: '任务受阻' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orchestration', type: 'failure', payload_redacted: { state: 'failed' } }),
    { event_kind: 'blocked', event_label: '执行失败' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'qa', type: 'qa_reject', payload_redacted: { round: 2 } }),
    { event_kind: 'qa_feedback', event_label: 'QA 反馈 2/2' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orchestration', type: 'dispatch', payload_redacted: {} }),
    { event_kind: 'assignment', event_label: '分派任务' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'bot_items', type: 'item_status', payload_redacted: { item_event_kind: 'wait_ended' } }),
    { event_kind: 'assignment', event_label: '等待结束' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orchestration', type: 'handoff', payload_redacted: { outcome: 'answered' } }),
    { event_kind: 'handoff', event_label: '交接已回复' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'orchestration', type: 'handoff', payload_redacted: { open_request: true } }),
    { event_kind: 'handoff', event_label: '待处理交接' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'bot_items', type: 'done', payload_redacted: { status: 'done' } }),
    { event_kind: 'completed', event_label: '任务完成' },
  );
  assert.deepEqual(
    classifyEvent({ source: 'bot_items', type: 'item_status', payload_redacted: { status: 'cancelled' } }),
    { event_kind: 'completed', event_label: '单据已取消' },
  );

  // `other` omits event_label and summary
  const otherRaw: EventRow = {
    event_id: 'ev-other-1',
    source: 'agy',
    source_instance: 'agy-main',
    source_key: 'sk-1',
    type: 'usage',
    source_time: '2026-12-20T01:00:00.000Z',
    observed_at: '2026-12-20T01:00:00.000Z',
    entity_json: { agy_seat: 'worker-a' },
    payload_redacted: { input_tokens: 100 },
    evidence_type: 'observed_snapshot',
    confidence: 'exact',
    source_version: 'v1',
  };
  assert.deepEqual(classifyEvent(otherRaw), { event_kind: 'other', event_label: null });
  assert.equal(buildEventSummary(otherRaw, '不应出现', 'other'), null);
  const decorated = applyEventDisplayFields(otherRaw);
  assert.equal(decorated.event_kind, 'other');
  assert.equal(Object.prototype.hasOwnProperty.call(decorated, 'event_label'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(decorated, 'summary'), false);
  assertStrictJsonValue(decorated);

  // Numeric helpers normalize -0 to +0 and reject non-finite / out-of-range
  assert.equal(Object.is(normalizeFiniteNumber(-0), 0), true);
  assert.equal(normalizeFiniteNumber(Number.NaN), null);
  assert.equal(normalizeFiniteNumber(Number.POSITIVE_INFINITY), null);
  assert.equal(finiteNonNeg(-1), null);
  assert.equal(Object.is(finiteNonNeg(-0), 0), true);
  assert.equal(finiteFraction(1.2), null);
  assert.equal(finiteFraction(0.75), 0.75);
  assert.equal(isSafeModelName('claude-sonnet-4.5'), 'claude-sonnet-4.5');
  assert.equal(isSafeModelName('bad model with spaces!'), null);
  assert.equal(medianFinite([100, 300, 200]), 200);
  assert.equal(Object.is(medianFinite([-0, -0]), 0), true);
  assert.equal(medianFinite([]), null);
});

test('bot-items-db.ts: schema probe, needs_you vs external waiting, wait_ended, and zero canary leaks', async () => {
  const dir = tempDir('observer-bot-items-');
  const dbPath = join(dir, 'bot-items.sqlite');
  try {
    createBotItemsDb(dbPath);
    const db = await openReadOnly(dbPath, [dir]);
    const schema = probe(db);
    db.close();

    // Mismatched fingerprint & unapproved table must fail closed.
    await assert.rejects(
      () =>
        scanBotItems(dbPath, [dir], {
          mode: 'orca_v1',
          fingerprint: 'wrong-fingerprint',
        }),
      (err: unknown) => (err as { code?: string }).code === 'SCHEMA_MISMATCH',
    );
    await assert.rejects(
      () =>
        scanBotItems(dbPath, [dir], {
          mode: 'orca_v1',
          fingerprint: schema.fingerprint,
          tables: ['item_waiting_asks' as never],
        }),
      (err: unknown) => (err as { code?: string }).code === 'SCHEMA_MISMATCH',
    );

    const res = await scanBotItems(dbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: schema.fingerprint,
      botSeatMap: {
        'bot-coord': 'coordinator',
        'bot-worker-a': 'worker-a',
        'bot-qa': 'qa',
      },
      dispatchProjectMap: {
        'disp-alpha-1': 'proj-alpha',
      },
    });
    assert.equal(res.reason, 'ok');
    assert.equal(res.hasMore, false);
    assertStrictJsonValue(res);

    // Zero canary leaks across all emitted events & links.
    const serialized = JSON.stringify(res);
    assert.ok(!serialized.includes('CANARY_'), `canary leaked in bot-items scan: ${serialized}`);
    assert.ok(!serialized.includes('/Users/alice'), 'local file link path must be stripped from title');
    assert.ok(!serialized.includes('file://'), 'file:// URI must be stripped from title');

    // Verify item_events classifications
    const madeEv = res.events.find(
      e => e.payload_redacted.table === 'item_events' && e.payload_redacted.item_event_kind === 'made',
    );
    assert.ok(madeEv);
    assert.equal(madeEv.event_kind, 'assignment');
    assert.equal(madeEv.event_label, '新建单据');
    assert.equal(madeEv.entity_json.project_id, 'proj-alpha');
    assert.equal(madeEv.entity_json.agy_seat, 'coordinator');

    const needsEv = res.events.find(
      e => e.payload_redacted.table === 'items' && e.entity_json.item_id === 'item-needs-1',
    );
    assert.ok(needsEv);
    assert.equal(needsEv.type, 'needs_you');
    assert.equal(needsEv.payload_redacted.status, 'needs_you');
    assert.equal(needsEv.payload_redacted.state, 'waiting_human');
    assert.equal(needsEv.payload_redacted.waiting_ask_count, 1);
    assert.equal(needsEv.payload_redacted.pr_link_count, 1);
    assert.equal(needsEv.payload_redacted.url_link_count, 1);
    assert.equal(needsEv.event_kind, 'decision');
    assert.equal(needsEv.event_label, '等待你的决定');

    const waitEv = res.events.find(
      e => e.payload_redacted.table === 'items' && e.entity_json.item_id === 'item-wait-1',
    );
    assert.ok(waitEv);
    assert.equal(waitEv.payload_redacted.status, 'waiting');
    assert.equal(waitEv.payload_redacted.state, 'idle');
    assert.equal(waitEv.payload_redacted.automation_link_count, 1);
    assert.notEqual(waitEv.type, 'needs_you');

    const waitEndedEv = res.events.find(
      e => e.payload_redacted.table === 'item_events' && e.payload_redacted.item_event_kind === 'wait_ended',
    );
    assert.ok(waitEndedEv);
    assert.equal(waitEndedEv.payload_redacted.from_status, 'waiting');
    assert.equal(waitEndedEv.payload_redacted.to_status, 'working');
    assert.equal(waitEndedEv.payload_redacted.state, 'working');
    assert.equal(waitEndedEv.event_kind, 'assignment');
    assert.equal(waitEndedEv.event_label, '等待结束');

    // Non-allowlisted `comment` item_event was excluded.
    assert.equal(res.events.some(e => e.payload_redacted.item_event_kind === 'comment'), false);

    // Project bot-items events: coordinator MUST have needs_you=1/waiting_human; worker-a external waiting MUST NOT inflate needs_you!
    const sources: SourceHealth[] = [
      { id: 'bot_items', last_success_at: res.events[0].observed_at, poll_ms: 5000, state: 'ok', message: 'ok' },
    ];
    const projected = project(
      [needsEv, waitEv],
      res.links,
      sources,
      new Date(Date.now() + 1000).toISOString(),
      1,
    );
    assertStrictJsonValue(projected);
    const coordSeat = projected.seats.find(s => s.id === 'coordinator')!;
    const workerASeat = projected.seats.find(s => s.id === 'worker-a')!;
    assert.equal(coordSeat.state, 'waiting_human');
    assert.equal(coordSeat.needs_you, 1);
    assert.equal(workerASeat.state, 'idle');
    assert.equal(workerASeat.needs_you, 0);

    // Incremental re-scan with returned cursor yields 0 duplicate events.
    const res2 = await scanBotItems(
      dbPath,
      [dir],
      {
        mode: 'orca_v1',
        fingerprint: schema.fingerprint,
        botSeatMap: { 'bot-coord': 'coordinator', 'bot-worker-a': 'worker-a', 'bot-qa': 'qa' },
      },
      res.nextCursor,
    );
    assert.equal(res2.events.length, 0);
    assert.equal(res2.hasMore, false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('orchestration-db.ts: open_bot_requests, bot_request_outcomes, and handoff deduplication', async () => {
  const dir = tempDir('observer-orch-display-');
  const dbPath = join(dir, 'orchestration.sqlite');
  try {
    createOrchestrationDb(dbPath);
    const db = await openReadOnly(dbPath, [dir]);
    const schema = probe(db);
    db.close();

    const res = await scanOrchestrationOrcaV1(dbPath, [dir], {
      mode: 'orca_v1',
      fingerprint: schema.fingerprint,
      botSeatMap: {
        'bot-coord': 'coordinator',
        'bot-wa': 'worker-a',
        'bot-qa': 'qa',
        'bot-scout': 'scout',
      },
    });
    assert.equal(res.reason, 'ok');
    assertStrictJsonValue(res);

    const handoffs = res.events.filter(e => e.type === 'handoff');
    // 3 bot_requests + 1 messages-only handoff = 4 total (the 3 duplicated messages rows MUST be skipped).
    assert.equal(handoffs.length, 4);
    assert.equal(
      handoffs.filter(e => e.payload_redacted.table === 'bot_requests').length,
      3,
    );
    assert.equal(
      handoffs.filter(e => e.payload_redacted.table === 'messages').length,
      1,
    );

    const openEv = handoffs.find(
      e => e.payload_redacted.table === 'bot_requests' && e.entity_json.agy_seat === 'worker-a',
    );
    assert.ok(openEv);
    assert.equal(openEv.payload_redacted.open_request, true);
    assert.equal(openEv.payload_redacted.awaiting, true);
    assert.equal(openEv.event_kind, 'handoff');
    assert.equal(openEv.event_label, '待处理交接');
    assert.ok(openEv.task_title && !/^Re:/i.test(openEv.task_title));
    assert.ok(openEv.task_title?.includes('acme/demo#42'));

    const answeredEv = handoffs.find(
      e => e.payload_redacted.table === 'bot_requests' && e.entity_json.agy_seat === 'qa',
    );
    assert.ok(answeredEv);
    assert.equal(answeredEv.payload_redacted.open_request, false);
    assert.equal(answeredEv.payload_redacted.outcome, 'answered');
    assert.equal(answeredEv.payload_redacted.state, 'done');
    assert.equal(answeredEv.event_label, '交接已回复');
    assert.ok(answeredEv.task_title && !/^Fwd:/i.test(answeredEv.task_title));
    assert.ok(answeredEv.task_title?.includes('feat/display-fields'));

    const unansweredEv = handoffs.find(
      e => e.payload_redacted.table === 'bot_requests' && e.entity_json.agy_seat === 'scout',
    );
    assert.ok(unansweredEv);
    assert.equal(unansweredEv.payload_redacted.open_request, false);
    assert.equal(unansweredEv.payload_redacted.outcome, 'unanswered');
    assert.equal(unansweredEv.payload_redacted.state, 'idle');

    // projection.ts also deduplicates historical messages vs bot_requests handoffs sharing source_key.
    const dupKey = 'shared-handoff-source-key';
    const dupAt = '2026-12-20T03:00:00.000Z';
    const msgDup: EventRow = {
      seq: 1,
      event_id: 'orch:msg-dup',
      source: 'orchestration',
      source_instance: 'orchestration',
      source_key: dupKey,
      type: 'handoff',
      source_time: dupAt,
      observed_at: dupAt,
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: { table: 'messages', msg_type: 'handoff' },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    };
    const brDup: EventRow = {
      seq: 2,
      event_id: 'orch:br-dup',
      source: 'orchestration',
      source_instance: 'orchestration',
      source_key: dupKey,
      type: 'handoff',
      source_time: dupAt,
      observed_at: dupAt,
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: { table: 'bot_requests', purpose: 'handoff', outcome: 'answered', state: 'done' },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    };
    const dedupSnap = project([msgDup, brDup], [], [], dupAt, 1, { now: dupAt });
    assertStrictJsonValue(dedupSnap);
    assert.equal(dedupSnap.events.length, 1);
    assert.equal(dedupSnap.events[0].event_id, 'orch:br-dup');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('event-store.ts: usageEventsSince DESC ordering retains today newest rows beyond 5,000 rows', () => {
  const dir = tempDir('observer-usage-5k-');
  const store = new EventStore(join(dir, 'events.db'));
  try {
    const total = 5050;
    const baseMs = Date.parse('2026-12-20T00:00:00.000Z');
    const cp = baseCp('agy-usage-test');
    let batch: EventRow[] = [];
    for (let i = 0; i < total; i++) {
      const iso = new Date(baseMs + i * 1000).toISOString();
      batch.push({
        event_id: `usage-${String(i).padStart(5, '0')}`,
        source: 'agy',
        source_instance: 'agy-usage-test',
        source_key: `req-${i}`,
        type: 'usage',
        source_time: iso,
        observed_at: iso,
        entity_json: { agy_seat: 'worker-a' },
        payload_redacted: { input_tokens: 10, output_tokens: 5 },
        evidence_type: 'observed_snapshot',
        confidence: 'exact',
        source_version: 'v1',
      });
      if (batch.length === 400) {
        store.append(batch, cp);
        batch = [];
      }
    }
    if (batch.length > 0) store.append(batch, cp);

    const rows = store.usageEventsSince('2026-12-20T00:00:00.000Z');
    assert.equal(rows.length, 5000);
    // Must drop the oldest 50 (0..49) and retain newest 5000 (50..5049) returned in ASC seq order.
    assert.equal(rows[0].event_id, 'usage-00050');
    assert.equal(rows.at(-1)?.event_id, 'usage-05049');
    assertStrictJsonValue(rows);

    // upToObservedAtIso excludes later rows before applying DESC limit.
    const cutoffIso = new Date(baseMs + 5019 * 1000).toISOString();
    const bounded = store.usageEventsSince('2026-12-20T00:00:00.000Z', cutoffIso, 100);
    assert.equal(bounded.length, 100);
    assert.equal(bounded[0].event_id, 'usage-04920');
    assert.equal(bounded.at(-1)?.event_id, 'usage-05019');
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test('projection.ts: UsageToday finite/+0/quota null, active live-title advance, and replay suppression', () => {
  const nowIso = '2026-12-20T05:00:00.000Z';
  const events: EventRow[] = [
    // Previous day in UTC -> excluded from today's window_date
    {
      seq: 1,
      event_id: 'u-yesterday',
      source: 'agy',
      source_instance: 'agy-1',
      source_key: 'rk-old',
      type: 'usage',
      source_time: '2026-12-19T23:59:59.000Z',
      observed_at: '2026-12-19T23:59:59.000Z',
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: { model: 'old-model', input_tokens: 9999, output_tokens: 9999 },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    },
    // Duplicate source_key -> newer revision wins
    {
      seq: 2,
      event_id: 'u-today-1a',
      source: 'agy',
      source_instance: 'agy-1',
      source_key: 'rk-1',
      type: 'usage',
      source_time: '2026-12-20T01:00:00.000Z',
      observed_at: '2026-12-20T01:00:00.000Z',
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: { model: 'm-v1', input_tokens: 100, output_tokens: 20, cache_read_tokens: 100, ttft_ms: 400, speed_tps: 40 },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    },
    {
      seq: 3,
      event_id: 'u-today-1b',
      source: 'agy',
      source_instance: 'agy-1',
      source_key: 'rk-1',
      type: 'usage',
      source_time: '2026-12-20T01:05:00.000Z',
      observed_at: '2026-12-20T01:05:00.000Z',
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: { model: 'm-v2', input_tokens: 200, output_tokens: 50, cache_read_tokens: 600, ttft_ms: 200, speed_tps: 60 },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    },
    // Second request with -0 and invalid quota_fraction/NaN values to prove strict normalization
    {
      seq: 4,
      event_id: 'u-today-2',
      source: 'agy',
      source_instance: 'agy-1',
      source_key: 'rk-2',
      type: 'usage',
      source_time: '2026-12-20T02:00:00.000Z',
      observed_at: '2026-12-20T02:00:00.000Z',
      entity_json: { agy_seat: 'worker-a' },
      payload_redacted: {
        model: 'm-v3',
        input_tokens: -0,
        output_tokens: 50,
        cache_read_tokens: -0,
        ttft_ms: 400,
        speed_tps: 80,
        quota_fraction: 0.9,
      } as unknown as Record<string, never>,
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    },
    // Completed task followed by active working session -> live title advances & clears stale completed summary
    {
      seq: 5,
      event_id: 'ev-completed-old',
      source: 'orchestration',
      source_instance: 'orch',
      source_key: 'task-old',
      type: 'done',
      source_time: '2026-12-20T03:00:00.000Z',
      observed_at: '2026-12-20T03:00:00.000Z',
      entity_json: { agy_seat: 'worker-b', session_id: 'sess-wb', task_id: 'task-old' },
      payload_redacted: { state: 'done', task_title: '已完成旧任务' },
      evidence_type: 'observed_snapshot',
      confidence: 'exact',
      source_version: 'v1',
    },
    {
      seq: 6,
      event_id: 'ev-live-working',
      source: 'orca_host',
      source_instance: 'orca_host',
      source_key: 'sess-wb',
      type: 'session_observed',
      source_time: '2026-12-20T04:55:00.000Z',
      observed_at: '2026-12-20T04:55:00.000Z',
      entity_json: { agy_seat: 'worker-b', session_id: 'sess-wb' },
      payload_redacted: { state: 'working' },
      evidence_type: 'observed_event',
      confidence: 'exact',
      source_version: 'v1',
    },
  ];

  const links: LinkRow[] = [];
  const sources: SourceHealth[] = [
    { id: 'agy-1', last_success_at: nowIso, poll_ms: 5000, state: 'ok', message: 'ok' },
    { id: 'orch', last_success_at: nowIso, poll_ms: 5000, state: 'ok', message: 'ok' },
    { id: 'orca_host', last_success_at: nowIso, poll_ms: 5000, state: 'ok', message: 'ok' },
  ];
  const metadata = {
    capturedAt: nowIso,
    liveTaskTitlesBySessionId: { 'sess-wb': '正在实现新看板回归测试' },
  };

  // Live projection
  const liveSnap = project(events, links, sources, nowIso, 7, {
    metadata,
    timezone: 'UTC',
    now: nowIso,
    isReplay: false,
  });
  assertStrictJsonValue(liveSnap);

  const wa = liveSnap.seats.find(s => s.id === 'worker-a')!;
  assert.ok(wa.usage_today);
  assert.equal(wa.usage_today.window_date, '2026-12-20');
  assert.equal(wa.usage_today.timezone, 'UTC');
  assert.equal(wa.usage_today.requests, 2);
  assert.equal(wa.usage_today.model, 'm-v3');
  assert.equal(wa.usage_today.input_tokens, 200);
  assert.equal(wa.usage_today.output_tokens, 100);
  assert.equal(wa.usage_today.cache_read_tokens, 600);
  assert.equal(wa.usage_today.cache_hit_rate, 0.75); // 600 / (200 + 600)
  assert.equal(wa.usage_today.ttft_ms, 300); // median(200, 400)
  assert.equal(wa.usage_today.speed_tps, 70); // median(60, 80)
  assert.equal(wa.usage_today.quota_fraction, null);

  const wb = liveSnap.seats.find(s => s.id === 'worker-b')!;
  assert.equal(wb.state, 'working');
  assert.equal(wb.task_title, '正在实现新看板回归测试');
  assert.equal(Object.prototype.hasOwnProperty.call(wb, 'summary'), false, 'stale completed summary must be cleared');

  // Historical replay MUST suppress liveTaskTitlesBySessionId
  const replaySnap = project(events, links, sources, '2026-12-20T04:55:00.000Z', 7, {
    metadata,
    timezone: 'UTC',
    now: nowIso,
    isReplay: true,
  });
  assertStrictJsonValue(replaySnap);
  const wbReplay = replaySnap.seats.find(s => s.id === 'worker-b')!;
  assert.notEqual(wbReplay.task_title, '正在实现新看板回归测试');
  assert.equal(wbReplay.task_title, '已完成旧任务');
});
