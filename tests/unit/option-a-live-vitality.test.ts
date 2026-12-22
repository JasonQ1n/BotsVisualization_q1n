import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  SNAPSHOT_LIMIT_BYTES,
  type CheckpointRow,
  type EventRow,
  type LinkRow,
  type SeatId,
  type Snapshot,
  type SourceHealth,
} from '../../src/protocol';
import {
  extractLiveAgentFromHostEvent,
  HostActivityTracker,
  normalizeHostEvent,
} from '../../src/worker/adapters/host-events';
import {
  ACTIVITY_BUCKET_COUNT,
  ACTIVITY_BUCKET_MS,
  computeActivityBuckets,
  extractStructuredSessionIdFromPaneKey,
  normalizeActivityBuckets,
  project,
  type LiveAgentRecord,
} from '../../src/worker/domain/projection';
import { EventStore } from '../../src/worker/store/event-store';
import {
  buildDisplaySnapshot,
  buildRoleCardModels,
  formatPrimaryBucket,
} from '../../src/ui/human-display';

const tempDir = (prefix = 'observer-option-a-') => mkdtempSync(join(tmpdir(), prefix));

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

const baseCp = (source_instance = 'fixture-option-a'): CheckpointRow => ({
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

const makeEvent = (overrides: Partial<EventRow> & { event_id: string; observed_at: string }): EventRow => ({
  source: 'orchestration',
  source_instance: 'src-live',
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

const seatOf = (snap: Snapshot, id: SeatId) => {
  const s = snap.seats.find(x => x.id === id);
  assert.ok(s, `missing seat ${id}`);
  return s;
};

const waitFor = async (predicate: () => boolean, label: string, timeoutMs = 4000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 15));
  }
  assert.fail(`timed out waiting for: ${label}`);
};

let sharedIsolatedRoot: string | null = null;
let savedEnv: { HOME?: string; XDG_DATA_HOME?: string; XDG_CONFIG_HOME?: string } | null = null;
let sharedWorkerPromise: Promise<typeof import('../../src/worker/index')> | null = null;

function ensureIsolatedHome(): string {
  if (sharedIsolatedRoot) return sharedIsolatedRoot;
  sharedIsolatedRoot = tempDir('observer-option-a-home-');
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

test('1. live working overrides stale waiting, done, handoff, and suspected_stall (native agy_conversation & structured pane_key)', () => {
  const tBase = Date.parse('2026-12-22T04:00:00.000Z');
  const iso = (minOffset: number) => new Date(tBase + minOffset * 60_000).toISOString();
  const at = iso(20);
  const paneUuid = '123e4567-e89b-42d3-a456-426614174011';
  const nativeConvId = 'agy-conv-native-001';
  const directConvId = 'agy-conv-direct-002';

  // Helper edge cases for structured-agent-session-<uuid> pane_key extraction
  assert.equal(extractStructuredSessionIdFromPaneKey(`structured-agent-session-${paneUuid}`), paneUuid);
  assert.equal(extractStructuredSessionIdFromPaneKey(`structured-agent-session-${paneUuid}:pane-1`), paneUuid);
  assert.equal(extractStructuredSessionIdFromPaneKey(`plain-pane-${paneUuid}`), null);
  assert.equal(extractStructuredSessionIdFromPaneKey('structured-agent-session-not-a-uuid'), null);
  assert.equal(extractStructuredSessionIdFromPaneKey(null), null);

  const events: EventRow[] = [
    // coordinator: stale waiting_human / needs_you
    makeEvent({
      event_id: 'ev-coord-wait',
      seq: 1,
      observed_at: iso(1),
      type: 'needs_you',
      entity_json: { bot_id: 'bot-coord', session_id: 'sess-coord', item_id: 'item-coord-1', project_id: 'proj-opt' },
      payload_redacted: { state: 'waiting_human' },
      task_title: '旧的待确认问题',
      summary: '等待人工确认范围',
      project_name: '协作观察台',
    }),
    // worker-a: stale done + handoff
    makeEvent({
      event_id: 'ev-wa-done',
      seq: 2,
      observed_at: iso(2),
      type: 'done',
      entity_json: { bot_id: 'bot-wa', session_id: 'sess-wa', task_id: 'task-wa-old', project_id: 'proj-opt' },
      payload_redacted: { state: 'done' },
      task_title: '上一轮已完成任务',
      summary: '上一轮任务已完成',
    }),
    makeEvent({
      event_id: 'ev-wa-handoff',
      seq: 3,
      observed_at: iso(3),
      type: 'handoff',
      entity_json: { bot_id: 'bot-wa', session_id: 'sess-wa', task_id: 'task-wa-old', project_id: 'proj-opt' },
      payload_redacted: { state: 'done', outcome: 'answered' },
      task_title: '已回复的交接单',
      summary: '交接已完成等待归档',
    }),
    // worker-b: stale working > 5 min ago -> historical suspected_stall
    makeEvent({
      event_id: 'ev-wb-stall',
      seq: 4,
      observed_at: iso(4),
      type: 'dispatch',
      entity_json: { bot_id: 'bot-wb', session_id: paneUuid, task_id: 'task-wb-stall', project_id: 'proj-opt' },
      payload_redacted: { state: 'working' },
      task_title: '可能停滞的旧分派',
      summary: '历史任务超过 5 分钟无新事件',
    }),
    // qa: direct agy_conversation -> seat binding with stale done
    makeEvent({
      event_id: 'ev-qa-done',
      seq: 5,
      observed_at: iso(5),
      type: 'done',
      entity_json: { agy_seat: 'qa', session_id: directConvId, project_id: 'proj-opt' },
      payload_redacted: { state: 'done' },
      task_title: '上一轮 QA 已结束',
      summary: '旧验收通过',
    }),
  ];

  const links: LinkRow[] = [
    bindingLink('l-coord-bot', 'bot', 'bot-coord', 'seat', 'coordinator', iso(-10), 'ev-coord-wait'),
    bindingLink('l-coord-sess', 'session', 'sess-coord', 'seat', 'coordinator', iso(-10), 'ev-coord-wait'),
    bindingLink('l-wa-bot', 'bot', 'bot-wa', 'seat', 'worker-a', iso(-10), 'ev-wa-done'),
    bindingLink('l-wa-sess', 'session', 'sess-wa', 'seat', 'worker-a', iso(-10), 'ev-wa-done'),
    bindingLink('l-wa-conv', 'session', 'sess-wa', 'agy_conversation', nativeConvId, iso(-10), 'ev-wa-done'),
    bindingLink('l-wb-bot', 'bot', 'bot-wb', 'seat', 'worker-b', iso(-10), 'ev-wb-stall'),
    bindingLink('l-wb-sess', 'session', paneUuid, 'seat', 'worker-b', iso(-10), 'ev-wb-stall'),
    bindingLink('l-qa-conv', 'agy_conversation', directConvId, 'seat', 'qa', iso(-10), 'ev-qa-done'),
  ];

  const sources = [okSource('src-live', at)];

  // Confirm baseline without liveAgents exhibits stale waiting_human / done / suspected_stall.
  const baselineSnap = project(events, links, sources, at, 1, { isReplay: false, now: at });
  assert.equal(seatOf(baselineSnap, 'coordinator').state, 'waiting_human');
  assert.equal(seatOf(baselineSnap, 'worker-a').state, 'done');
  assert.equal(seatOf(baselineSnap, 'worker-b').state, 'suspected_stall');
  assert.equal(seatOf(baselineSnap, 'qa').state, 'done');
  assertStrictJsonValue(baselineSnap);

  const liveAgents: LiveAgentRecord[] = [
    {
      key: 'session:sess-coord',
      session_id: 'sess-coord',
      state: 'working',
      state_started_at: iso(17),
      observed_at: at,
      origin: 'live_agents',
      task_title: '实时协调拆分新任务',
    },
    {
      key: `session:${nativeConvId}`,
      session_id: nativeConvId,
      state: 'working',
      state_started_at: iso(18),
      observed_at: at,
      origin: 'live_agents',
      task_title: '实时实现高活力回归测试',
    },
    {
      key: `pane:structured-agent-session-${paneUuid}:pane-1`,
      pane_key: `structured-agent-session-${paneUuid}:pane-1`,
      state: 'working',
      state_started_at: iso(16),
      observed_at: at,
      origin: 'host_event',
      task_title: '实时恢复推进面板检查',
    },
    {
      key: `session:${directConvId}`,
      session_id: directConvId,
      state: 'working',
      state_started_at: iso(19),
      observed_at: at,
      origin: 'live_agents',
    },
  ];

  const liveSnap = project(events, links, sources, at, 2, {
    isReplay: false,
    now: at,
    metadata: {
      liveAgents,
      liveTruthAvailable: true,
      liveTruthSource: 'live_agents',
      liveTruthGlobalCoverage: true,
    },
  });

  const coord = seatOf(liveSnap, 'coordinator');
  assert.equal(coord.state, 'working');
  assert.equal(coord.live_active_sessions, 1);
  assert.equal(coord.live_status_source, 'live_agents');
  assert.equal(coord.state_started_at, iso(17));
  assert.equal(coord.task_title, '实时协调拆分新任务');
  assert.equal(Object.prototype.hasOwnProperty.call(coord, 'summary'), false, 'stale decision summary must be cleared');

  const wa = seatOf(liveSnap, 'worker-a');
  assert.equal(wa.state, 'working');
  assert.equal(wa.live_active_sessions, 1);
  assert.equal(wa.live_status_source, 'live_agents');
  assert.equal(wa.state_started_at, iso(18));
  assert.equal(wa.task_title, '实时实现高活力回归测试');
  assert.equal(Object.prototype.hasOwnProperty.call(wa, 'summary'), false, 'stale handoff/done summary must be cleared');

  const wb = seatOf(liveSnap, 'worker-b');
  assert.equal(wb.state, 'working');
  assert.equal(wb.live_active_sessions, 1);
  assert.equal(wb.live_status_source, 'host_event');
  assert.equal(wb.state_started_at, iso(16));
  assert.equal(wb.task_title, '实时恢复推进面板检查');

  const qa = seatOf(liveSnap, 'qa');
  assert.equal(qa.state, 'working');
  assert.equal(qa.live_active_sessions, 1);
  assert.equal(qa.live_status_source, 'live_agents');
  assert.equal(qa.state_started_at, iso(19));
  assert.equal(Object.prototype.hasOwnProperty.call(qa, 'summary'), false, 'stale completed summary must be cleared');

  assertStrictJsonValue(liveSnap);
});

test('2. multi-session aggregation counts active working sessions accurately', () => {
  const tBase = Date.parse('2026-12-22T05:00:00.000Z');
  const iso = (m: number) => new Date(tBase + m * 60_000).toISOString();
  const at = iso(30);

  const links: LinkRow[] = [
    bindingLink('ms-wa-1', 'session', 'wa-s1', 'seat', 'worker-a', iso(-10)),
    bindingLink('ms-wa-2', 'session', 'wa-s2', 'seat', 'worker-a', iso(-10)),
    bindingLink('ms-wb-1', 'session', 'wb-s1', 'seat', 'worker-b', iso(-10)),
    bindingLink('ms-wb-2', 'session', 'wb-s2', 'seat', 'worker-b', iso(-10)),
    bindingLink('ms-wb-3', 'session', 'wb-s3', 'seat', 'worker-b', iso(-10)),
    bindingLink('ms-qa-1', 'session', 'qa-s1', 'seat', 'qa', iso(-10)),
    bindingLink('ms-qa-2', 'session', 'qa-s2', 'seat', 'qa', iso(-10)),
    bindingLink('ms-qa-3', 'session', 'qa-s3', 'seat', 'qa', iso(-10)),
    bindingLink('ms-sc-1', 'session', 'sc-s1', 'seat', 'scout', iso(-10)),
    bindingLink('ms-sc-2', 'session', 'sc-s2', 'seat', 'scout', iso(-10)),
    bindingLink('ms-sc-3', 'session', 'sc-s3', 'seat', 'scout', iso(-10)),
  ];

  const liveAgents: LiveAgentRecord[] = [
    // worker-a: 1 working + 1 done -> working / live_active_sessions: 1
    { key: 'session:wa-s1', session_id: 'wa-s1', state: 'working', state_started_at: iso(25), observed_at: at, origin: 'live_agents' },
    { key: 'session:wa-s2', session_id: 'wa-s2', state: 'done', state_started_at: iso(20), observed_at: at, origin: 'live_agents' },
    // worker-b: 2 working + 1 done -> working / live_active_sessions: 2 (earliest working start wins)
    { key: 'session:wb-s1', session_id: 'wb-s1', state: 'working', state_started_at: iso(28), observed_at: at, origin: 'live_agents' },
    { key: 'session:wb-s2', session_id: 'wb-s2', state: 'working', state_started_at: iso(22), observed_at: at, origin: 'live_agents' },
    { key: 'session:wb-s3', session_id: 'wb-s3', state: 'done', state_started_at: iso(19), observed_at: at, origin: 'live_agents' },
    // qa: 0 working + 1 waiting + 1 blocked + 1 done -> waiting_human / live_active_sessions: 0 / needs_you: 1
    { key: 'session:qa-s1', session_id: 'qa-s1', state: 'waiting', state_started_at: iso(24), observed_at: at, origin: 'live_agents' },
    { key: 'session:qa-s2', session_id: 'qa-s2', state: 'blocked', state_started_at: iso(23), observed_at: at, origin: 'live_agents' },
    { key: 'session:qa-s3', session_id: 'qa-s3', state: 'done', state_started_at: iso(18), observed_at: at, origin: 'live_agents' },
    // scout: 1 working + 1 waiting + 1 done -> working / live_active_sessions: 1 / sessions: 2 / needs_you: 1
    { key: 'session:sc-s1', session_id: 'sc-s1', state: 'working', state_started_at: iso(26), observed_at: at, origin: 'live_agents' },
    { key: 'session:sc-s2', session_id: 'sc-s2', state: 'waiting', state_started_at: iso(27), observed_at: at, origin: 'live_agents' },
    { key: 'session:sc-s3', session_id: 'sc-s3', state: 'done', state_started_at: iso(15), observed_at: at, origin: 'live_agents' },
  ];

  const snap = project([], links, [okSource('src-live', at)], at, 3, {
    isReplay: false,
    now: at,
    metadata: {
      liveAgents,
      liveTruthAvailable: true,
      liveTruthSource: 'live_agents',
      liveTruthGlobalCoverage: true,
    },
  });

  const wa = seatOf(snap, 'worker-a');
  assert.equal(wa.state, 'working');
  assert.equal(wa.live_active_sessions, 1);
  assert.equal(wa.sessions, 1);
  assert.equal(wa.needs_you, 0);
  assert.equal(wa.state_started_at, iso(25));

  const wb = seatOf(snap, 'worker-b');
  assert.equal(wb.state, 'working');
  assert.equal(wb.live_active_sessions, 2);
  assert.equal(wb.sessions, 2);
  assert.equal(wb.needs_you, 0);
  assert.equal(wb.state_started_at, iso(22));

  const qa = seatOf(snap, 'qa');
  assert.equal(qa.state, 'waiting_human');
  assert.equal(qa.live_active_sessions, 0);
  assert.equal(qa.sessions, 2);
  assert.equal(qa.needs_you, 1);

  const scout = seatOf(snap, 'scout');
  assert.equal(scout.state, 'working');
  assert.equal(scout.live_active_sessions, 1);
  assert.equal(scout.sessions, 2);
  assert.equal(scout.needs_you, 1);

  // Verify UI vitality label formatting matches active session counts
  const models = buildRoleCardModels({
    view: snap,
    links,
    telemetryMap: new Map(),
    atIso: at,
    isReplay: false,
    inReplayGap: false,
    nowMs: Date.parse(at),
  });
  const waModel = models.find(m => m.id === 'worker-a')!;
  const wbModel = models.find(m => m.id === 'worker-b')!;
  assert.equal(waModel.vitalityLabel, '1 个活跃会话 · 实时 · 已运行 5m');
  assert.equal(wbModel.vitalityLabel, '2 个活跃会话 · 实时 · 已运行 8m');

  // Verify HostActivityTracker never drops active when one pane reports done
  const tracker = new HostActivityTracker();
  assert.equal(tracker.record('pane-1', 'working'), 'active');
  assert.equal(tracker.record('pane-2', 'working'), 'active');
  assert.equal(tracker.activeCount(), 2);
  assert.equal(tracker.record('pane-1', 'done'), 'active');
  assert.equal(tracker.activeCount(), 1);
  assert.equal(tracker.record('pane-2', 'done'), 'unknown');
  assert.equal(tracker.activeCount(), 0);

  assertStrictJsonValue(snap);
});

test('3. 3-bucket idle with external wait vs needs_you/blocked, and isReplay isolates live agents & strips live-only fields', () => {
  const tBase = Date.parse('2026-12-22T06:00:00.000Z');
  const iso = (m: number) => new Date(tBase + m * 60_000).toISOString();
  const at = iso(20);

  const events: EventRow[] = [
    // assistant: external waiting item only -> idle with 有外部等待项：
    makeEvent({
      event_id: 'ev-asst-ext',
      seq: 1,
      observed_at: iso(5),
      source: 'bot_items',
      type: 'item_event',
      entity_json: { bot_id: 'bot-asst', session_id: 's-asst', item_id: 'item-ext-1' },
      payload_redacted: { table: 'items', status: 'waiting', item_status: 'waiting' },
      task_title: '等待上游 CI 恢复',
      summary: '等待外部条件恢复后继续',
    }),
    // worker-a: bot_items needs_you -> waiting_human (attention)
    makeEvent({
      event_id: 'ev-wa-need',
      seq: 2,
      observed_at: iso(6),
      source: 'bot_items',
      type: 'needs_you',
      entity_json: { bot_id: 'bot-wa', session_id: 's-wa', item_id: 'item-need-1' },
      payload_redacted: { state: 'waiting_human', item_status: 'needs_you' },
      task_title: '确认变更范围',
      summary: '需要你拍板是否合入',
    }),
    // worker-b: bot_items blocked -> blocked (attention)
    makeEvent({
      event_id: 'ev-wb-block',
      seq: 3,
      observed_at: iso(7),
      source: 'bot_items',
      type: 'item_event',
      entity_json: { bot_id: 'bot-wb', session_id: 's-wb', item_id: 'item-block-1' },
      payload_redacted: { table: 'items', state: 'blocked', item_status: 'blocked' },
      task_title: '构建脚本失败受阻',
      summary: '依赖镜像拉取失败',
    }),
    // qa: completed item -> idle with 刚完成：
    makeEvent({
      event_id: 'ev-qa-comp',
      seq: 4,
      observed_at: iso(8),
      source: 'orchestration',
      type: 'done',
      entity_json: { bot_id: 'bot-qa', session_id: 's-qa', task_id: 'task-qa-comp' },
      payload_redacted: { state: 'done' },
      task_title: '完成 PR #25 盲审',
      summary: '已给出审查结论',
    }),
  ];

  const links: LinkRow[] = [
    bindingLink('b-asst', 'bot', 'bot-asst', 'seat', 'assistant', iso(-10), 'ev-asst-ext'),
    bindingLink('b-wa', 'bot', 'bot-wa', 'seat', 'worker-a', iso(-10), 'ev-wa-need'),
    bindingLink('b-wb', 'bot', 'bot-wb', 'seat', 'worker-b', iso(-10), 'ev-wb-block'),
    bindingLink('b-qa', 'bot', 'bot-qa', 'seat', 'qa', iso(-10), 'ev-qa-comp'),
    bindingLink('b-sc', 'session', 's-sc', 'seat', 'scout', iso(-10), 'ev-qa-comp'),
  ];

  const liveAgents: LiveAgentRecord[] = [
    { key: 'session:s-sc', session_id: 's-sc', state: 'working', state_started_at: iso(19), observed_at: at, origin: 'live_agents' },
  ];

  const liveSnap = project(events, links, [okSource('src-live', at)], at, 4, {
    isReplay: false,
    now: at,
    activityBuckets: [1, 2, 0, 3, 0, 1, 0, 0, 2, 1, 0, 4, 2, 1, 0, 5],
    metadata: {
      liveAgents,
      liveTruthAvailable: true,
      liveTruthSource: 'live_agents',
      liveTruthGlobalCoverage: true,
    },
  });

  const asst = seatOf(liveSnap, 'assistant');
  assert.equal(asst.state, 'idle');
  assert.equal(asst.needs_you, 0);
  assert.equal(asst.sessions, 0);
  assert.match(asst.summary ?? '', /^有外部等待项：等待上游 CI 恢复/);

  const wa = seatOf(liveSnap, 'worker-a');
  assert.equal(wa.state, 'waiting_human');
  assert.equal(wa.needs_you, 1);

  const wb = seatOf(liveSnap, 'worker-b');
  assert.equal(wb.state, 'blocked');
  assert.equal(wb.needs_you, 0);

  const qa = seatOf(liveSnap, 'qa');
  assert.equal(qa.state, 'idle');
  assert.match(qa.summary ?? '', /^刚完成：完成 PR #25 盲审/);

  const scout = seatOf(liveSnap, 'scout');
  assert.equal(scout.state, 'working');
  assert.equal(scout.live_active_sessions, 1);

  // Strict 3-bucket classification
  assert.deepEqual(formatPrimaryBucket('working', 0, false), { bucket: 'working', label: '工作中' });
  assert.deepEqual(formatPrimaryBucket('waiting_human', 1, false), { bucket: 'attention', label: '等你拍板' });
  assert.deepEqual(formatPrimaryBucket('blocked', 0, false), { bucket: 'attention', label: '等你拍板' });
  assert.deepEqual(formatPrimaryBucket('idle', 0, false), { bucket: 'idle', label: '空闲' });
  assert.deepEqual(formatPrimaryBucket('waiting', 0, false), { bucket: 'idle', label: '空闲' });
  assert.deepEqual(formatPrimaryBucket('done', 0, false), { bucket: 'idle', label: '空闲' });

  const liveModels = buildRoleCardModels({
    view: liveSnap,
    links,
    telemetryMap: new Map(),
    atIso: at,
    isReplay: false,
    inReplayGap: false,
    nowMs: Date.parse(at),
  });
  const byId = new Map(liveModels.map(m => [m.id, m]));
  assert.equal(byId.get('assistant')!.primaryBucket, 'idle');
  assert.equal(byId.get('assistant')!.primaryStatusLabel, '空闲');
  assert.match(byId.get('assistant')!.secondaryNote ?? '', /有外部等待项/);
  assert.equal(byId.get('worker-a')!.primaryBucket, 'attention');
  assert.equal(byId.get('worker-a')!.primaryStatusLabel, '等你拍板');
  assert.equal(byId.get('worker-b')!.primaryBucket, 'attention');
  assert.equal(byId.get('worker-b')!.primaryStatusLabel, '等你拍板');
  assert.equal(byId.get('scout')!.primaryBucket, 'working');
  assert.equal(byId.get('scout')!.primaryStatusLabel, '工作中');
  assert.ok(byId.get('scout')!.vitalityLabel);

  // Replay mode isolates liveAgents and suppresses live-only fields
  const replaySnap = project(events, links, [okSource('src-live', at)], at, 5, {
    isReplay: true,
    now: at,
    metadata: {
      liveAgents,
      liveTruthAvailable: true,
      liveTruthSource: 'live_agents',
      liveTruthGlobalCoverage: true,
    },
  });
  const replayScout = seatOf(replaySnap, 'scout');
  assert.equal(replayScout.state, 'unknown', 'isReplay must ignore liveAgents');
  assert.equal(replayScout.live_status_source, 'historical');
  assert.equal(Object.prototype.hasOwnProperty.call(replayScout, 'live_active_sessions'), false);

  const liveSnapWithGaps: Snapshot = { ...liveSnap, open_gaps: [] };
  const replayDisplay = buildDisplaySnapshot(replaySnap, liveSnapWithGaps, at, true);
  assert.equal(Object.prototype.hasOwnProperty.call(replayDisplay, 'activity_buckets'), false, 'replay must suppress activity_buckets');
  for (const s of replayDisplay.seats) {
    assert.equal(Object.prototype.hasOwnProperty.call(s, 'live_active_sessions'), false);
    assert.equal(Object.prototype.hasOwnProperty.call(s, 'state_started_at'), false);
    assert.equal(Object.prototype.hasOwnProperty.call(s, 'live_status_source'), false);
  }
  const replayModels = buildRoleCardModels({
    view: replayDisplay,
    links,
    telemetryMap: new Map(),
    atIso: at,
    isReplay: true,
    inReplayGap: false,
  });
  for (const m of replayModels) {
    assert.equal(m.vitalityLabel, null, 'replay must suppress vitalityLabel');
  }

  assertStrictJsonValue(liveSnap);
  assertStrictJsonValue(replaySnap);
  assertStrictJsonValue(replayDisplay);
});

test('4. deleted child worktree pruning and mid-poll "no workspace has this id" eviction vs timeout degradation', async () => {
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
        event_id: 'prune-seed-del',
        observed_at: nowIso,
        source_instance: 'fixture-prune',
        entity_json: { project_id: 'proj-p', session_id: 'sess-del', agy_seat: 'worker-a' },
        payload_redacted: { state: 'done' },
      }),
      makeEvent({
        event_id: 'prune-seed-kept',
        observed_at: nowIso,
        source_instance: 'fixture-prune',
        entity_json: { project_id: 'proj-p', session_id: 'sess-kept', agy_seat: 'worker-b' },
        payload_redacted: { state: 'done' },
      }),
      makeEvent({
        event_id: 'prune-seed-gone',
        observed_at: nowIso,
        source_instance: 'fixture-prune',
        entity_json: { project_id: 'proj-p', session_id: 'sess-gone', agy_seat: 'qa' },
        payload_redacted: { state: 'done' },
      }),
      makeEvent({
        event_id: 'prune-seed-timeout',
        observed_at: nowIso,
        source_instance: 'fixture-prune',
        entity_json: { project_id: 'proj-p', session_id: 'sess-timeout', agy_seat: 'scout' },
        payload_redacted: { state: 'done' },
      }),
    ],
    baseCp('fixture-prune'),
    false,
    [
      bindingLink('prune-l-del', 'session', 'sess-del', 'seat', 'worker-a', nowIso, 'prune-seed-del'),
      bindingLink('prune-l-kept', 'session', 'sess-kept', 'seat', 'worker-b', nowIso, 'prune-seed-kept'),
      bindingLink('prune-l-gone', 'session', 'sess-gone', 'seat', 'qa', nowIso, 'prune-seed-gone'),
      bindingLink('prune-l-timeout', 'session', 'sess-timeout', 'seat', 'scout', nowIso, 'prune-seed-timeout'),
    ],
  );
  seedStore.close();

  const panelHandlers = new Map<string, (input: unknown) => unknown>();
  const commandHandlers = new Map<string, () => unknown>();
  const eventHandlers = new Map<string, (event: Record<string, unknown>) => void>();

  let wsListResponse: { workspaces: Record<string, unknown>[]; truncated: boolean } = {
    workspaces: [
      { id: 'ws-del', name: 'child-del', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      { id: 'ws-kept', name: 'child-kept', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      { id: 'ws-gone', name: 'child-gone', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      { id: 'ws-timeout', name: 'child-timeout', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
    ],
    truncated: false,
  };
  let agentHandler: (wsId: string | null) => Promise<{ agents: Record<string, unknown>[] }> = async wsId => {
    const map: Record<string, string> = {
      'ws-del': 'sess-del',
      'ws-kept': 'sess-kept',
      'ws-gone': 'sess-gone',
      'ws-timeout': 'sess-timeout',
    };
    if (!wsId || !map[wsId]) return { agents: [] };
    return {
      agents: [{ sessionId: map[wsId], state: 'working', stateStartedAt: Date.now() - 30_000, title: `Task ${wsId}` }],
    };
  };

  let wsListCalls = 0;
  let inFlightCalls = 0;
  let wsAgentsCalls = 0;
  let activeWsBatch: string[] = [];

  const mockOrca = {
    api: { major: 1, minor: 10 },
    grantedCapabilities: [] as const,
    host: {
      has: (name: string) => name === 'workspace.list' || name === 'agents.list',
      call: async (name: string, payload: unknown) => {
        inFlightCalls += 1;
        try {
          if (name === 'workspace.list') {
            wsListCalls += 1;
            return wsListResponse;
          }
          if (name === 'agents.list') {
            const wsId =
              payload && typeof payload === 'object' && 'workspaceId' in payload && typeof (payload as any).workspaceId === 'string'
                ? ((payload as any).workspaceId as string)
                : null;
            if (wsId) {
              activeWsBatch.push(wsId);
              wsAgentsCalls += 1;
            }
            return await agentHandler(wsId);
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
      on: (name: string, handler: (event: Record<string, unknown>) => void) => {
        eventHandlers.set(name, handler);
      },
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
    assert.ok(existsSync(dbPath));

    const getSnap = () => {
      const s = panelHandlers.get('snapshot.get')!(undefined) as Snapshot;
      assertStrictJsonValue(s);
      return s;
    };
    const triggerRefreshAndWait = async (expectedWsCalls: number) => {
      const prevCalls = wsListCalls;
      const prevWsAgents = wsAgentsCalls;
      activeWsBatch = [];
      commandHandlers.get('refresh')!();
      await waitFor(
        () => wsListCalls > prevCalls && wsAgentsCalls - prevWsAgents >= expectedWsCalls && inFlightCalls === 0,
        `refresh poll round (expect >=${expectedWsCalls} workspace agents.list calls)`,
      );
      await new Promise(resolve => setTimeout(resolve, 30));
    };

    // Round 1: initial authoritative poll populates all 4 workspaces
    await waitFor(
      () => wsListCalls >= 1 && wsAgentsCalls >= 4 && inFlightCalls === 0,
      'initial poll round',
    );
    await new Promise(resolve => setTimeout(resolve, 30));
    const snap1 = getSnap();
    assert.equal(seatOf(snap1, 'worker-a').state, 'working');
    assert.equal(seatOf(snap1, 'worker-b').state, 'working');
    assert.equal(seatOf(snap1, 'qa').state, 'working');
    assert.equal(seatOf(snap1, 'scout').state, 'working');

    // Add a live host event overlay for ws-del so pruning must evict BOTH polled state and host overlay
    const prevOverlayWsCalls = wsListCalls;
    eventHandlers.get('agent.status.changed')!({
      state: 'working',
      sessionId: 'sess-del',
      workspaceId: 'ws-del',
      receivedAt: Date.now() - 1000,
    });
    await waitFor(
      () => wsListCalls > prevOverlayWsCalls && inFlightCalls === 0,
      'debounced refresh after host event overlay',
    );
    await new Promise(resolve => setTimeout(resolve, 30));

    // Round 2: authoritative workspace.list (truncated: false) omits ws-del -> prune ws-del + overlay
    wsListResponse = {
      workspaces: [
        { id: 'ws-kept', name: 'child-kept', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-gone', name: 'child-gone', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-timeout', name: 'child-timeout', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      ],
      truncated: false,
    };
    await triggerRefreshAndWait(3);
    assert.equal(activeWsBatch.includes('ws-del'), false, 'pruned ws-del must not be polled again');
    const snap2 = getSnap();
    assert.equal(seatOf(snap2, 'worker-a').state, 'idle', 'deleted child worktree must drop to idle');
    assert.equal(seatOf(snap2, 'worker-a').live_active_sessions, 0);
    assert.equal(seatOf(snap2, 'worker-b').state, 'working');
    assert.equal(seatOf(snap2, 'qa').state, 'working');
    assert.equal(seatOf(snap2, 'scout').state, 'working');

    // Round 3: truncated workspace.list omits ws-kept -> MUST NOT prune ws-kept
    wsListResponse = {
      workspaces: [
        { id: 'ws-gone', name: 'child-gone', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-timeout', name: 'child-timeout', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      ],
      truncated: true,
    };
    await triggerRefreshAndWait(2);
    const snap3 = getSnap();
    assert.equal(seatOf(snap3, 'worker-b').state, 'working', 'truncated workspace.list must never prune ws-kept');
    assert.equal(seatOf(snap3, 'worker-b').live_active_sessions, 1);

    // Round 4: mid-poll "no workspace has this id" evicts ws-gone; genuine timeout preserves ws-timeout
    wsListResponse = {
      workspaces: [
        { id: 'ws-kept', name: 'child-kept', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-gone', name: 'child-gone', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-timeout', name: 'child-timeout', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      ],
      truncated: false,
    };
    agentHandler = async wsId => {
      if (wsId === 'ws-gone') throw new Error('no workspace has this id');
      if (wsId === 'ws-timeout') throw new Error('ETIMEDOUT: request timed out');
      if (wsId === 'ws-kept') {
        return { agents: [{ sessionId: 'sess-kept', state: 'working', stateStartedAt: Date.now() - 20_000 }] };
      }
      return { agents: [] };
    };
    await triggerRefreshAndWait(3);
    const snap4 = getSnap();
    const qa4 = seatOf(snap4, 'qa');
    assert.equal(qa4.state, 'done', 'mid-poll "no workspace has this id" must evict ws-gone (falls back to historical done under partial poll)');
    assert.equal(qa4.live_status_source, 'historical');
    assert.equal(Object.prototype.hasOwnProperty.call(qa4, 'live_active_sessions'), false);
    assert.equal(seatOf(snap4, 'scout').state, 'working', 'genuine timeout must degrade gracefully without evicting ws-timeout');
    assert.equal(seatOf(snap4, 'scout').live_active_sessions, 1);
    assert.equal(seatOf(snap4, 'worker-b').state, 'working');

    // Round 5: once ws-timeout recovers and ws-gone is absent, full live coverage returns and qa becomes idle/0
    wsListResponse = {
      workspaces: [
        { id: 'ws-kept', name: 'child-kept', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
        { id: 'ws-timeout', name: 'child-timeout', projectId: 'proj-p', status: { state: 'working', terminalCount: 1 } },
      ],
      truncated: false,
    };
    agentHandler = async wsId => {
      if (wsId === 'ws-kept') {
        return { agents: [{ sessionId: 'sess-kept', state: 'working', stateStartedAt: Date.now() - 20_000 }] };
      }
      if (wsId === 'ws-timeout') {
        return { agents: [{ sessionId: 'sess-timeout', state: 'working', stateStartedAt: Date.now() - 20_000 }] };
      }
      return { agents: [] };
    };
    await triggerRefreshAndWait(2);
    const snap5 = getSnap();
    assert.equal(seatOf(snap5, 'qa').state, 'idle');
    assert.equal(seatOf(snap5, 'qa').live_active_sessions, 0);
    assert.equal(seatOf(snap5, 'scout').state, 'working');
    assert.equal(seatOf(snap5, 'worker-b').state, 'working');
  } finally {
    if (worker) await worker.deactivate();
  }
});

test('5. cross-ID session_id <-> agy_conversation dedup (workingThenDone, bothWorking, botItemNeeds+liveDone, botItemNeeds+liveWaiting)', () => {
  const tBase = Date.parse('2026-12-22T07:00:00.000Z');
  const iso = (m: number) => new Date(tBase + m * 60_000).toISOString();
  const at = iso(30);

  // Also sanity-check extractLiveAgentFromHostEvent with structured paneKey and non-safe workspace path
  const paneUuid = '987e6543-e21b-42d3-a456-426614174099';
  const extracted = extractLiveAgentFromHostEvent(
    {
      state: 'working',
      paneKey: `structured-agent-session-${paneUuid}:main`,
      workspaceId: '/private/tmp/redacted-ws-path',
      receivedAt: tBase + 10_000,
      title: '测试宿主事件提取',
    },
    { observedAt: iso(1) },
  );
  assert.ok(extracted);
  assert.equal(extracted.record.session_id, paneUuid);
  assert.equal(extracted.record.key, `session:${paneUuid}`);
  assert.equal(Object.prototype.hasOwnProperty.call(extracted.record, 'workspace_id'), false, 'unsafe path must be redacted');
  assert.deepEqual(extracted.rawWorkspaceIds, ['/private/tmp/redacted-ws-path']);

  const normalized = normalizeHostEvent(
    { state: 'done', sessionId: paneUuid, paneKey: `structured-agent-session-${paneUuid}:main`, receivedAt: tBase + 20_000 },
    { observedAt: iso(2) },
  );
  assert.ok(normalized);
  assert.equal(normalized.state, 'done');
  assert.equal(normalized.event.type, 'agent_status');

  // Shared cross-ID links across all 4 subcases (including reversed link direction for subcase D)
  const links: LinkRow[] = [
    // A: worker-a (workingThenDone)
    bindingLink('x-wa-seat', 'session', 'sid-a', 'seat', 'worker-a', iso(-10)),
    bindingLink('x-wa-conv', 'session', 'sid-a', 'agy_conversation', 'conv-a', iso(-10)),
    // B: worker-b (bothWorking)
    bindingLink('x-wb-seat', 'session', 'sid-b', 'seat', 'worker-b', iso(-10)),
    bindingLink('x-wb-conv', 'session', 'sid-b', 'agy_conversation', 'conv-b', iso(-10)),
    // C: qa (botItemNeeds+liveDone)
    bindingLink('x-qa-seat', 'session', 'sid-c', 'seat', 'qa', iso(-10)),
    bindingLink('x-qa-conv', 'session', 'sid-c', 'agy_conversation', 'conv-c', iso(-10)),
    // D: scout (botItemNeeds+liveWaiting) — reversed agy_conversation -> session direction
    bindingLink('x-sc-seat', 'session', 'sid-d', 'seat', 'scout', iso(-10)),
    bindingLink('x-sc-conv-rev', 'agy_conversation', 'conv-d', 'session', 'sid-d', iso(-10)),
  ];

  const events: EventRow[] = [
    makeEvent({
      event_id: 'ev-qa-item-need',
      seq: 1,
      observed_at: iso(10),
      source: 'bot_items',
      type: 'needs_you',
      entity_json: { session_id: 'sid-c', item_id: 'item-c-1' },
      payload_redacted: { state: 'waiting_human', item_status: 'needs_you' },
      task_title: 'QA 旧待办',
    }),
    makeEvent({
      event_id: 'ev-sc-item-need',
      seq: 2,
      observed_at: iso(11),
      source: 'bot_items',
      type: 'needs_you',
      entity_json: { session_id: 'sid-d', item_id: 'item-d-1' },
      payload_redacted: { state: 'waiting_human', item_status: 'needs_you' },
      task_title: 'Scout 等待决策',
    }),
  ];

  const liveAgents: LiveAgentRecord[] = [
    // A: workingThenDone (older live_agents working on sid-a, newer host_event done on conv-a)
    { key: 'session:sid-a', session_id: 'sid-a', state: 'working', state_started_at: iso(20), observed_at: iso(21), origin: 'live_agents' },
    { key: 'session:conv-a', session_id: 'conv-a', state: 'done', state_started_at: iso(25), observed_at: iso(26), origin: 'host_event' },
    // B: bothWorking (must deduplicate to 1 active session, NOT 2)
    { key: 'session:sid-b', session_id: 'sid-b', state: 'working', state_started_at: iso(20), observed_at: iso(25), origin: 'live_agents' },
    { key: 'session:conv-b', session_id: 'conv-b', state: 'working', state_started_at: iso(22), observed_at: iso(26), origin: 'host_event' },
    // C: botItemNeeds + liveDone on conv-c -> suppresses stale botItemNeeds
    { key: 'session:conv-c', session_id: 'conv-c', state: 'done', state_started_at: iso(24), observed_at: iso(27), origin: 'host_event' },
    // D: botItemNeeds + liveWaiting on conv-d -> deduplicates to needs_you: 1 (NOT 2)
    { key: 'session:conv-d', session_id: 'conv-d', state: 'waiting', state_started_at: iso(23), observed_at: iso(27), origin: 'live_agents' },
  ];

  const snap = project(events, links, [okSource('src-live', at)], at, 6, {
    isReplay: false,
    now: at,
    metadata: {
      liveAgents,
      liveTruthAvailable: true,
      liveTruthSource: 'live_agents',
      liveTruthGlobalCoverage: true,
    },
  });

  const wa = seatOf(snap, 'worker-a');
  assert.equal(wa.state, 'idle', 'workingThenDone must converge to idle');
  assert.equal(wa.live_active_sessions, 0);
  assert.equal(wa.sessions, 0);

  const wb = seatOf(snap, 'worker-b');
  assert.equal(wb.state, 'working', 'bothWorking must stay working');
  assert.equal(wb.live_active_sessions, 1, 'bothWorking must dedup to 1 live active session');
  assert.equal(wb.sessions, 1);

  const qa = seatOf(snap, 'qa');
  assert.equal(qa.state, 'idle', 'botItemNeeds+liveDone must clear stale needs_you');
  assert.equal(qa.needs_you, 0);
  assert.equal(qa.sessions, 0);

  const scout = seatOf(snap, 'scout');
  assert.equal(scout.state, 'waiting_human', 'botItemNeeds+liveWaiting must show waiting_human');
  assert.equal(scout.needs_you, 1, 'botItemNeeds+liveWaiting must dedup needs_you to 1');
  assert.equal(scout.sessions, 1);

  assertStrictJsonValue(snap);
});

test('6. EventStore.activityBuckets() vs computeActivityBuckets() parity (incl. future source_time) + strict JsonValue', async () => {
  const { buildSnapshot } = await loadIsolatedWorker();
  const dir = tempDir('observer-buckets-');
  const dbPath = join(dir, 'events.db');
  const store = new EventStore(dbPath);
  try {
    const atMs = Date.parse('2026-12-22T08:00:00.000Z');
    const atIso = new Date(atMs).toISOString();
    const step = ACTIVITY_BUCKET_MS;
    const windowStartMs = atMs - ACTIVITY_BUCKET_COUNT * step;
    const isoAt = (ms: number) => new Date(ms).toISOString();

    const syntheticEvents: EventRow[] = [
      // Before window start -> excluded
      makeEvent({
        event_id: 'b-before',
        source_time: isoAt(windowStartMs - 1000),
        observed_at: isoAt(windowStartMs - 1000),
        entity_json: { project_id: 'proj-alpha' },
      }),
      // Exact window start boundary -> bucket 0
      makeEvent({
        event_id: 'b-start',
        source_time: isoAt(windowStartMs),
        observed_at: isoAt(windowStartMs + 5000),
        entity_json: { project_id: 'proj-alpha' },
      }),
      // Mid window bucket 3
      makeEvent({
        event_id: 'b-mid-3',
        source_time: isoAt(windowStartMs + 3 * step + 15_000),
        observed_at: isoAt(windowStartMs + 3 * step + 20_000),
        entity_json: { project_id: 'proj-beta' },
      }),
      // null source_time -> falls back to observed_at (bucket 7)
      makeEvent({
        event_id: 'b-null-src',
        source_time: null,
        observed_at: isoAt(windowStartMs + 7 * step + 10_000),
        entity_json: { project_id: 'proj-alpha' },
      }),
      // FUTURE source_time (> atMs) with observed_at <= atMs -> falls back to observed_at (bucket 12)
      makeEvent({
        event_id: 'b-future-src',
        source_time: isoAt(atMs + 10 * 60_000),
        observed_at: isoAt(windowStartMs + 12 * step + 1000),
        entity_json: { project_id: 'proj-alpha' },
      }),
      // Exact atMs end boundary -> last bucket (15)
      makeEvent({
        event_id: 'b-end',
        source_time: isoAt(atMs),
        observed_at: isoAt(atMs),
        entity_json: { project_id: 'proj-beta' },
      }),
      // observed_at > atMs -> excluded
      makeEvent({
        event_id: 'b-future-obs',
        source_time: isoAt(windowStartMs + 10 * step),
        observed_at: isoAt(atMs + 1000),
        entity_json: { project_id: 'proj-alpha' },
      }),
      // gap & baseline -> excluded
      makeEvent({
        event_id: 'b-gap',
        type: 'gap',
        source_time: null,
        observed_at: isoAt(windowStartMs + 5 * step),
        evidence_type: 'gap',
        confidence: 'unknown',
        payload_redacted: { from: isoAt(windowStartMs + 4 * step), to: isoAt(windowStartMs + 5 * step), reason: 'synthetic' },
      }),
      makeEvent({
        event_id: 'b-baseline',
        type: 'baseline',
        source_time: isoAt(windowStartMs + 6 * step),
        observed_at: isoAt(windowStartMs + 6 * step),
      }),
    ];

    store.append(syntheticEvents, baseCp('fixture-buckets'));

    const fromStoreAll = store.activityBuckets(atIso, { bucketCount: ACTIVITY_BUCKET_COUNT, bucketMs: step });
    const fromPureAll = computeActivityBuckets(syntheticEvents, atMs, ACTIVITY_BUCKET_COUNT, step);
    assert.deepEqual(fromStoreAll, fromPureAll, 'global activityBuckets parity mismatch');
    assert.equal(fromStoreAll.length, ACTIVITY_BUCKET_COUNT);
    assert.equal(fromStoreAll[0], 1);
    assert.equal(fromStoreAll[3], 1);
    assert.equal(fromStoreAll[7], 1);
    assert.equal(fromStoreAll[12], 1, 'future source_time must fall back to observed_at in bucket 12');
    assert.equal(fromStoreAll[15], 1);
    assert.equal(fromStoreAll.reduce((a, b) => a + b, 0), 5);

    const fromStoreAlpha = store.activityBuckets(atIso, {
      bucketCount: ACTIVITY_BUCKET_COUNT,
      bucketMs: step,
      projectId: 'proj-alpha',
    });
    const fromPureAlpha = computeActivityBuckets(
      syntheticEvents.filter(e => e.entity_json.project_id === 'proj-alpha'),
      atMs,
      ACTIVITY_BUCKET_COUNT,
      step,
    );
    assert.deepEqual(fromStoreAlpha, fromPureAlpha, 'project-scoped activityBuckets parity mismatch');
    assert.equal(fromStoreAlpha.reduce((a, b) => a + b, 0), 3);

    // normalizeActivityBuckets sanitization
    assert.deepEqual(
      normalizeActivityBuckets([3.9, -2, Number.NaN, -0, Number.POSITIVE_INFINITY, 2], 6),
      [3, 0, 0, 0, 0, 2],
    );

    // Full buildSnapshot() integration carries parity buckets and passes recursive strict JsonValue
    const snap = buildSnapshot(store, [okSource('src-live', atIso)], 10, atIso, undefined, {
      metadata: {
        liveAgents: [],
        liveTruthAvailable: true,
        liveTruthSource: 'live_agents',
        liveTruthGlobalCoverage: true,
      },
    });
    assert.deepEqual(snap.activity_buckets, fromStoreAll);
    assert.ok(Buffer.byteLength(JSON.stringify(snap), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
    assertStrictJsonValue(snap);
  } finally {
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
