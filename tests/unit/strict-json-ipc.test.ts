import test, { after } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  SNAPSHOT_LIMIT_BYTES,
  type CheckpointRow,
  type EventRow,
  type EventsPageResponse,
  type GraphNode,
  type LinkRow,
  type Snapshot,
  type SourceHealth,
} from '../../src/protocol';
import { toStrictJsonValue } from '../../src/worker/domain/json-value';
import { layout, project } from '../../src/worker/domain/projection';
import { redact } from '../../src/worker/security/allowlist-and-redact';
import { EventStore } from '../../src/worker/store/event-store';
import { EventPaginationService, readIpcEventPage } from '../../src/worker/store/event-pagination';
import { syntheticSnapshot } from '../fixtures/synthetic';
import { phase1StressSnapshot } from '../fixtures/phase1-stress';

const temp = (prefix = 'observer-strict-json-') => mkdtempSync(join(tmpdir(), prefix));

const baseCp = (source_instance = 'fixture-strict-json'): CheckpointRow => ({
  source_instance,
  generation: 1,
  cursor_json: {},
  last_state_hash: null,
  last_success_at: null,
  last_error_code: null,
  open_gap_since: null,
  gap_reason: null,
});

function appendInBatches(store: EventStore, events: EventRow[], links: LinkRow[] = []): void {
  const cp = baseCp('fixture-stress');
  let batch: EventRow[] = [];
  let bytes = 2;
  let sentLinks = false;
  for (const event of events) {
    const size = Buffer.byteLength(JSON.stringify(event), 'utf8') + 1;
    if (batch.length > 0 && (batch.length >= 200 || bytes + size > 240 * 1024)) {
      const res = store.append(batch, cp, false, sentLinks ? [] : links);
      assert.equal(res.mode, 'normal');
      sentLinks = true;
      batch = [];
      bytes = 2;
    }
    batch.push(event);
    bytes += size;
  }
  if (batch.length > 0) {
    const res = store.append(batch, cp, false, sentLinks ? [] : links);
    assert.equal(res.mode, 'normal');
  } else if (!sentLinks && links.length > 0) {
    const res = store.append([], cp, false, links);
    assert.equal(res.mode, 'normal');
  }
}

/**
 * Recursively asserts that `value` is a strict, browser-safe plain JsonValue:
 * rejects undefined, symbol, function, bigint, NaN/Infinity/-Infinity, -0,
 * Date/Map/Set/Uint8Array/RegExp/class instances, sparse arrays, array subclasses,
 * non-plain prototypes, own enumerable symbol keys, accessor properties, and cycles.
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
      if (Object.getPrototypeOf(obj) !== Array.prototype) {
        throw new Error(`non-plain array prototype at ${path}`);
      }
      const keys = Object.keys(obj);
      for (const k of keys) {
        const idx = Number(k);
        if (!Number.isInteger(idx) || idx < 0 || idx >= obj.length || String(idx) !== k) {
          throw new Error(`extra enumerable array key "${k}" at ${path}`);
        }
      }
      for (let i = 0; i < obj.length; i++) {
        if (!Object.prototype.hasOwnProperty.call(obj, i)) {
          throw new Error(`sparse array hole at ${path}[${i}]`);
        }
        const desc = Object.getOwnPropertyDescriptor(obj, i);
        if (!desc || !('value' in desc)) {
          throw new Error(`non-data descriptor at ${path}[${i}]`);
        }
        assertStrictJsonValue(desc.value, `${path}[${i}]`, seen);
      }
      return;
    }

    const proto = Object.getPrototypeOf(obj);
    if (proto !== Object.prototype) {
      const ctor =
        proto === null ? 'null' : String((obj as { constructor?: { name?: string } }).constructor?.name ?? 'unknown');
      throw new Error(`non-plain object prototype (${ctor}) at ${path}`);
    }

    for (const key of Object.keys(obj)) {
      const desc = Object.getOwnPropertyDescriptor(obj, key);
      if (!desc || !('value' in desc)) {
        throw new Error(`non-data descriptor at ${path}.${key}`);
      }
      if (desc.value === undefined) {
        throw new Error(`own enumerable undefined property at ${path}.${key}`);
      }
      assertStrictJsonValue(desc.value, `${path}.${key}`, seen);
    }
  } finally {
    seen.delete(obj);
  }
}

function assertNoUndefinedProjectIdOnNodes(nodes: readonly GraphNode[]): void {
  for (const node of nodes) {
    if (Object.prototype.hasOwnProperty.call(node, 'project_id')) {
      assert.equal(typeof node.project_id, 'string', `node ${node.id} project_id must be a string when present`);
      assert.ok((node.project_id ?? '').length > 0, `node ${node.id} project_id must be non-empty when present`);
    }
  }
}

function makeNestedChain(depth: number, leaf: unknown): Record<string, unknown> {
  let cur: unknown = leaf;
  for (let i = 0; i < depth; i++) {
    cur = { next: cur };
  }
  return cur as Record<string, unknown>;
}

function readNestedLeaf(root: unknown, depth: number): unknown {
  let cur: unknown = root;
  for (let i = 0; i < depth; i++) {
    assert.ok(cur !== null && typeof cur === 'object' && !Array.isArray(cur));
    cur = (cur as Record<string, unknown>).next;
  }
  return cur;
}

test('assertStrictJsonValue accepts valid strict JSON and rejects every forbidden form', () => {
  // Valid strict JSON values (including shared non-circular DAG refs and own enumerable __proto__)
  const shared = { tag: 'shared', list: [1, 2, true, false, null, 'ok', 0] };
  const withOwnProto: Record<string, unknown> = { ok: true };
  Object.defineProperty(withOwnProto, '__proto__', {
    value: { nested: 42 },
    enumerable: true,
    writable: true,
    configurable: true,
  });
  assertStrictJsonValue(null);
  assertStrictJsonValue(true);
  assertStrictJsonValue(false);
  assertStrictJsonValue('hello');
  assertStrictJsonValue(0);
  assertStrictJsonValue(-123.45);
  assertStrictJsonValue({ a: shared, b: shared, protoHolder: withOwnProto });

  class CustomBox {
    x = 1;
  }
  class SubArray extends Array<number> {}

  const sparse = [] as unknown[];
  sparse[2] = 'filled';

  const arrayWithProp = [1, 2] as unknown[] & { extra?: string };
  arrayWithProp.extra = 'nope';

  const symKeyObj: Record<PropertyKey, unknown> = {};
  symKeyObj[Symbol('enumerable-key')] = 'value';

  const getterObj = {
    get value() {
      return 1;
    },
  };

  const cycObj: Record<string, unknown> = {};
  cycObj.self = cycObj;

  const cycArr: unknown[] = [];
  cycArr.push(cycArr);

  const nullProto = Object.create(null) as Record<string, unknown>;
  nullProto.ok = true;

  const inheritedProto = Object.create({ inherited: 1 }) as Record<string, unknown>;
  inheritedProto.ok = true;

  const rejectedCases: Array<[string, unknown]> = [
    ['top-level undefined', undefined],
    ['top-level symbol', Symbol('x')],
    ['top-level function', () => 1],
    ['top-level bigint', 1n],
    ['NaN', Number.NaN],
    ['Infinity', Number.POSITIVE_INFINITY],
    ['-Infinity', Number.NEGATIVE_INFINITY],
    ['-0', -0],
    ['own undefined property', { project_id: undefined }],
    ['nested symbol property', { a: Symbol('s') }],
    ['nested function property', { a: () => {} }],
    ['nested bigint property', { a: 99n }],
    ['nested NaN property', { a: Number.NaN }],
    ['nested -0 property', { a: -0 }],
    ['enumerable symbol key', symKeyObj],
    ['accessor getter property', getterObj],
    ['valid Date', new Date('2026-12-19T00:00:00.000Z')],
    ['invalid Date', new Date('invalid')],
    ['Map', new Map([['a', 1]])],
    ['Set', new Set([1, 2])],
    ['Uint8Array', new Uint8Array([1, 2, 3])],
    ['RegExp', /abc/g],
    ['class instance', new CustomBox()],
    ['sparse array', sparse],
    ['new Array(3)', new Array(3)],
    ['array subclass', new SubArray(1, 2)],
    ['array extra key', arrayWithProp],
    ['Object.create(null)', nullProto],
    ['non-plain prototype', inheritedProto],
    ['circular object', cycObj],
    ['circular array', cycArr],
  ];

  for (const [label, sample] of rejectedCases) {
    assert.throws(() => assertStrictJsonValue(sample), `expected rejection for ${label}`);
  }
});

test('toStrictJsonValue sanitizes full adversarial matrix, cycles, DAG refs, __proto__, and depth bounds', () => {
  class CustomClass {
    field = 'secret';
  }

  // Top-level primitives & special values
  for (const val of [
    undefined,
    Symbol('top'),
    () => 1,
    123n,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    new Date('invalid'),
    new Map([['k', 'v']]),
    new Set([1]),
    new Uint8Array([1, 2]),
    /test/i,
    new CustomClass(),
    Object.create({ inherited: true }),
  ]) {
    const out = toStrictJsonValue(val);
    assert.equal(out, null);
    assertStrictJsonValue(out);
  }

  const negZeroOut = toStrictJsonValue(-0);
  assert.equal(Object.is(negZeroOut, 0), true);
  assertStrictJsonValue(negZeroOut);

  const validDate = new Date('2026-12-19T07:00:00.000Z');
  assert.equal(toStrictJsonValue(validDate), '2026-12-19T07:00:00.000Z');

  // Adversarial object with Object.create(null) + own enumerable __proto__
  const nullProto = Object.create(null) as Record<string, unknown>;
  nullProto.keep = 'ok';
  nullProto.undef = undefined;
  nullProto.sym = Symbol('s');
  nullProto.fn = () => 'nope';
  nullProto.big = 42n;
  nullProto.nan = Number.NaN;
  nullProto.inf = Number.POSITIVE_INFINITY;
  nullProto.ninf = Number.NEGATIVE_INFINITY;
  nullProto.negZero = -0;
  nullProto.validDate = validDate;
  nullProto.badDate = new Date('not-a-date');
  nullProto.map = new Map([['a', 1]]);
  nullProto.set = new Set([1]);
  nullProto.bytes = new Uint8Array([9, 8]);
  nullProto.regex = /re/;
  nullProto.inst = new CustomClass();
  nullProto.inherited = Object.create({ protoProp: 1 });
  nullProto['__proto__'] = { inner: 'safe', drop: undefined, negZero: -0 };

  const cleanObj = toStrictJsonValue(nullProto) as Record<string, unknown>;
  assertStrictJsonValue(cleanObj);
  assert.equal(Object.getPrototypeOf(cleanObj), Object.prototype);
  assert.equal(cleanObj.keep, 'ok');
  assert.equal(Object.prototype.hasOwnProperty.call(cleanObj, 'undef'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(cleanObj, 'sym'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(cleanObj, 'fn'), false);
  assert.equal(cleanObj.big, null);
  assert.equal(cleanObj.nan, null);
  assert.equal(cleanObj.inf, null);
  assert.equal(cleanObj.ninf, null);
  assert.equal(Object.is(cleanObj.negZero, 0), true);
  assert.equal(cleanObj.validDate, '2026-12-19T07:00:00.000Z');
  assert.equal(cleanObj.badDate, null);
  assert.equal(cleanObj.map, null);
  assert.equal(cleanObj.set, null);
  assert.equal(cleanObj.bytes, null);
  assert.equal(cleanObj.regex, null);
  assert.equal(cleanObj.inst, null);
  assert.equal(cleanObj.inherited, null);
  const protoDesc = Object.getOwnPropertyDescriptor(cleanObj, '__proto__');
  assert.equal(protoDesc?.enumerable, true);
  assert.deepEqual(protoDesc?.value, { inner: 'safe', negZero: 0 });
  assert.equal(({} as Record<string, unknown>).inner, undefined, 'must not pollute Object.prototype');

  // Sparse array & extra property
  const sparse: unknown[] & { extra?: unknown } = [];
  sparse[1] = 'mid';
  sparse[3] = undefined;
  sparse[4] = Symbol('x');
  sparse[5] = () => {};
  sparse[6] = 7n;
  sparse[7] = Number.NaN;
  sparse[8] = -0;
  sparse.extra = undefined;
  const cleanArr = toStrictJsonValue(sparse) as unknown[];
  assertStrictJsonValue(cleanArr);
  assert.equal(cleanArr.length, 9);
  assert.equal(cleanArr[0], null);
  assert.equal(cleanArr[1], 'mid');
  assert.equal(cleanArr[2], null);
  assert.equal(cleanArr[3], null);
  assert.equal(cleanArr[4], null);
  assert.equal(cleanArr[5], null);
  assert.equal(cleanArr[6], null);
  assert.equal(cleanArr[7], null);
  assert.equal(Object.is(cleanArr[8], 0), true);

  // Circular references (self & mutual)
  const a: Record<string, unknown> = { name: 'a' };
  const b: Record<string, unknown> = { name: 'b', a };
  a.b = b;
  a.self = a;
  const cleanCycle = toStrictJsonValue(a) as Record<string, unknown>;
  assertStrictJsonValue(cleanCycle);
  assert.deepEqual(cleanCycle, { name: 'a', b: { name: 'b', a: null }, self: null });

  const cycArr: unknown[] = ['first'];
  cycArr.push(cycArr);
  const cleanCycArr = toStrictJsonValue(cycArr);
  assertStrictJsonValue(cleanCycArr);
  assert.deepEqual(cleanCycArr, ['first', null]);

  // Shared DAG references preserved at both paths
  const sharedChild = { value: 'dag', nums: [1, -0, Number.NaN] };
  const cleanDag = toStrictJsonValue({ left: sharedChild, right: sharedChild }) as Record<string, unknown>;
  assertStrictJsonValue(cleanDag);
  assert.deepEqual(cleanDag.left, { value: 'dag', nums: [1, 0, null] });
  assert.deepEqual(cleanDag.right, { value: 'dag', nums: [1, 0, null] });

  // Depth bounds (MAX_JSON_DEPTH = 64: leaf at depth 64 kept, depth 65 truncated to null)
  const atLimit = toStrictJsonValue(makeNestedChain(64, 'leaf'));
  assertStrictJsonValue(atLimit);
  assert.equal(readNestedLeaf(atLimit, 64), 'leaf');

  const overLimit = toStrictJsonValue(makeNestedChain(65, 'leaf'));
  assertStrictJsonValue(overLimit);
  assert.equal(readNestedLeaf(overLimit, 65), null);

  const deepChain = toStrictJsonValue(makeNestedChain(100, 'too-deep'));
  assertStrictJsonValue(deepChain);
});

test('redact sanitizes full adversarial matrix, secrets, cycles, DAG refs, __proto__, and depth bounds', () => {
  class Widget {
    kind = 'widget';
  }
  const validDate = new Date('2026-12-19T08:00:00.000Z');

  for (const val of [
    undefined,
    Symbol('r'),
    () => 'x',
    9n,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    new Date('invalid'),
    new Map([['a', 1]]),
    new Set(['x']),
    new Uint8Array([1]),
    /abc/,
    new Widget(),
    Object.create({ inherited: 1 }),
  ]) {
    const out = redact(val);
    assert.equal(out, null);
    assertStrictJsonValue(out);
  }
  assert.equal(Object.is(redact(-0), 0), true);
  assert.equal(redact(validDate), '2026-12-19T08:00:00.000Z');

  const nullProto = Object.create(null) as Record<string, unknown>;
  nullProto.keep = 'Bearer synthetic-secret-value';
  nullProto.password = 'super-secret';
  nullProto.api_key = undefined;
  nullProto.undef = undefined;
  nullProto.sym = Symbol('s');
  nullProto.fn = () => {};
  nullProto.big = 5n;
  nullProto.nan = Number.NaN;
  nullProto.inf = Number.POSITIVE_INFINITY;
  nullProto.ninf = Number.NEGATIVE_INFINITY;
  nullProto.negZero = -0;
  nullProto.validDate = validDate;
  nullProto.badDate = new Date('bad');
  nullProto.map = new Map();
  nullProto.set = new Set();
  nullProto.bytes = new Uint8Array([1, 2]);
  nullProto.regex = /z/;
  nullProto.inst = new Widget();
  nullProto.inherited = Object.create({ proto: true });
  nullProto['__proto__'] = { secret: 'hidden', ok: 1, drop: undefined };

  const out = redact(nullProto) as Record<string, unknown>;
  assertStrictJsonValue(out);
  assert.equal(Object.getPrototypeOf(out), Object.prototype);
  assert.equal(out.keep, 'Bearer [已脱敏]');
  assert.equal(out.password, '[已脱敏]');
  assert.equal(out.api_key, '[已脱敏]');
  assert.equal(Object.prototype.hasOwnProperty.call(out, 'undef'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(out, 'sym'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(out, 'fn'), false);
  assert.equal(out.big, null);
  assert.equal(out.nan, null);
  assert.equal(out.inf, null);
  assert.equal(out.ninf, null);
  assert.equal(Object.is(out.negZero, 0), true);
  assert.equal(out.validDate, '2026-12-19T08:00:00.000Z');
  assert.equal(out.badDate, null);
  assert.equal(out.map, null);
  assert.equal(out.set, null);
  assert.equal(out.bytes, null);
  assert.equal(out.regex, null);
  assert.equal(out.inst, null);
  assert.equal(out.inherited, null);
  const protoDesc = Object.getOwnPropertyDescriptor(out, '__proto__');
  assert.equal(protoDesc?.enumerable, true);
  assert.deepEqual(protoDesc?.value, { secret: '[已脱敏]', ok: 1 });

  // Sparse array + length cap (>100) + string cap (>4096) + object key cap (>100)
  const sparse = [] as unknown[];
  sparse[2] = 'ok';
  sparse[120] = 'trimmed';
  const cleanSparse = redact(sparse) as unknown[];
  assertStrictJsonValue(cleanSparse);
  assert.equal(cleanSparse.length, 100);
  assert.equal(cleanSparse[0], null);
  assert.equal(cleanSparse[1], null);
  assert.equal(cleanSparse[2], 'ok');

  const longStr = redact('a'.repeat(5000)) as string;
  assert.equal(longStr.length, 4096);
  assertStrictJsonValue(longStr);

  const manyKeys: Record<string, number> = {};
  for (let i = 0; i < 120; i++) manyKeys[`k${i}`] = i;
  const cleanManyKeys = redact(manyKeys) as Record<string, unknown>;
  assertStrictJsonValue(cleanManyKeys);
  assert.equal(Object.keys(cleanManyKeys).length, 100);

  // Shared DAG refs preserved
  const shared = { label: 'dag-ok', count: 1 };
  const cleanDag = redact({ a: shared, b: shared }) as Record<string, unknown>;
  assertStrictJsonValue(cleanDag);
  assert.deepEqual(cleanDag.a, shared);
  assert.deepEqual(cleanDag.b, shared);

  // Circular reference terminates via depth limit
  const cyc: Record<string, unknown> = { label: 'cycle' };
  cyc.self = cyc;
  const cleanCyc = redact(cyc);
  assertStrictJsonValue(cleanCyc);

  // Depth bounds (redact depth > 12 -> '[深度限制]': leaf at depth 12 kept, depth 13 truncated)
  const atLimit = redact(makeNestedChain(12, 'leaf'));
  assertStrictJsonValue(atLimit);
  assert.equal(readNestedLeaf(atLimit, 12), 'leaf');

  const overLimit = redact(makeNestedChain(13, 'leaf'));
  assertStrictJsonValue(overLimit);
  assert.equal(readNestedLeaf(overLimit, 13), '[深度限制]');
});

test('project and layout produce strict JsonValue with zero own project_id: undefined keys', () => {
  const synth = syntheticSnapshot();
  const synthProj = project(synth.events, synth.links ?? [], synth.sources, synth.generated_at, 1);
  assertStrictJsonValue(synthProj);
  assertNoUndefinedProjectIdOnNodes(synthProj.nodes);

  const stress = phase1StressSnapshot();
  const stressProj = project(stress.events, stress.links ?? [], stress.sources, stress.generated_at, 2);
  assertStrictJsonValue(stressProj);
  assertNoUndefinedProjectIdOnNodes(stressProj.nodes);

  // Events explicitly missing project_id (omitted, undefined, empty string)
  const at = '2026-12-19T10:00:05.000Z';
  const noProjectEvents: EventRow[] = [
    {
      seq: 1,
      event_id: 'no-proj-session',
      source: 'synthetic',
      source_instance: 'fixture',
      source_key: 'k1',
      type: 'state_observed',
      source_time: null,
      observed_at: '2026-12-19T10:00:01.000Z',
      entity_json: { session_id: 'sess-no-proj', agy_seat: 'worker-a' },
      payload_redacted: { state: 'working' },
      evidence_type: 'observed_event',
      confidence: 'exact',
      source_version: null,
    },
    {
      seq: 2,
      event_id: 'no-proj-task',
      source: 'synthetic',
      source_instance: 'fixture',
      source_key: 'k2',
      type: 'dispatch',
      source_time: null,
      observed_at: '2026-12-19T10:00:02.000Z',
      entity_json: { task_id: 'task-undef-proj', project_id: undefined },
      payload_redacted: {
        state: 'working',
        bad_nan: Number.NaN,
        neg_zero: -0,
        undef: undefined,
        ts: new Date('2026-12-19T10:00:02.000Z'),
        bag: new Map([['a', 1]]),
      } as unknown as Record<string, never>,
      evidence_type: 'observed_event',
      confidence: 'exact',
      source_version: undefined as unknown as null,
    },
    {
      seq: 3,
      event_id: 'no-proj-item-empty',
      source: 'synthetic',
      source_instance: 'fixture',
      source_key: 'k3',
      type: 'needs_you',
      source_time: undefined as unknown as null,
      observed_at: '2026-12-19T10:00:03.000Z',
      entity_json: { item_id: 'item-empty-proj', project_id: '' },
      payload_redacted: { state: 'waiting_human' },
      evidence_type: 'observed_event',
      confidence: 'exact',
      source_version: null,
    },
  ];
  const dirtyLinks: LinkRow[] = [
    {
      link_id: 'dirty-link',
      from_type: 'task',
      from_id: 'task-undef-proj',
      to_type: 'item',
      to_id: 'item-empty-proj',
      relation: 'dependency',
      evidence_ref: undefined as unknown as null,
      confidence: 'exact',
      valid_from: '2026-12-19T10:00:00.000Z',
      valid_to: undefined as unknown as null,
    },
  ];
  const dirtySources: SourceHealth[] = [
    {
      id: 'dirty-src',
      last_success_at: undefined as unknown as null,
      poll_ms: Number.NaN,
      state: 'unknown',
      message: 'synthetic',
    },
  ];

  const projected = project(noProjectEvents, dirtyLinks, dirtySources, at, Number.NaN);
  assertStrictJsonValue(projected);
  assert.equal(projected.version, 0);
  assert.ok(projected.nodes.length >= 3, 'expected seat/session/task/item nodes to be created');
  assertNoUndefinedProjectIdOnNodes(projected.nodes);
  for (const node of projected.nodes) {
    assert.equal(
      Object.prototype.hasOwnProperty.call(node, 'project_id'),
      false,
      `node ${node.id} must not have own project_id key`,
    );
  }

  // Direct layout() test omitting undefined optional properties
  const laidOut = layout(
    [
      {
        id: 'n1',
        label: 'node 1',
        kind: 'task',
        x: 0,
        y: 0,
        seat: undefined,
        status: undefined,
        event_id: undefined,
        project_id: undefined,
        project_ids: undefined,
      },
    ],
    [],
  );
  assertStrictJsonValue(laidOut);
  assertNoUndefinedProjectIdOnNodes(laidOut);
  for (const key of ['seat', 'status', 'event_id', 'project_id', 'project_ids']) {
    assert.equal(Object.prototype.hasOwnProperty.call(laidOut[0], key), false);
  }
});

let sharedWorkerPromise: Promise<typeof import('../../src/worker/index')> | null = null;
let sharedIsolatedRoot: string | null = null;
let savedEnv: { HOME?: string; XDG_DATA_HOME?: string; XDG_CONFIG_HOME?: string } | null = null;

function ensureIsolatedHome(): string {
  if (sharedIsolatedRoot) return sharedIsolatedRoot;
  sharedIsolatedRoot = temp('observer-strict-worker-home-');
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

test('buildSnapshot and readIpcEventPage pass assertStrictJsonValue across pagination, filtering, overflow, and reset', async () => {
  const dir = temp('observer-strict-store-');
  const overflowDir = temp('observer-strict-overflow-');
  const trimDir = temp('observer-strict-trim-');
  try {
    const worker = await loadIsolatedWorker();
    const stress = phase1StressSnapshot();
    const sources: SourceHealth[] = stress.sources;

    // 1. Null store snapshot and null EventPaginationService IPC page
    const emptySnap = worker.buildSnapshot(null, sources, 0, stress.generated_at);
    assertStrictJsonValue(emptySnap);
    assertNoUndefinedProjectIdOnNodes(emptySnap.nodes);

    const nullPagination = new EventPaginationService(() => null);
    assertStrictJsonValue(nullPagination.readIpcPage({ limit: 10 }));

    // 2. Main store: stress fixture + event without project_id
    const store = new EventStore(join(dir, 'events.db'));
    try {
      const noProjEvent: EventRow = {
        event_id: 'no-proj-live-1',
        source: 'synthetic',
        source_instance: 'fixture-stress',
        source_key: 'no-proj-live-1',
        type: 'state_observed',
        source_time: null,
        observed_at: stress.generated_at,
        entity_json: { session_id: 'sess-no-proj-live', agy_seat: 'scout' },
        payload_redacted: { state: 'idle' },
        evidence_type: 'observed_event',
        confidence: 'exact',
        source_version: 'v1',
      };
      appendInBatches(store, [...stress.events, noProjEvent], stress.links ?? []);

      const snapDefault = worker.buildSnapshot(store, sources, 1, stress.generated_at);
      assertStrictJsonValue(snapDefault);
      assertNoUndefinedProjectIdOnNodes(snapDefault.nodes);
      assert.ok(Buffer.byteLength(JSON.stringify(snapDefault), 'utf8') <= SNAPSHOT_LIMIT_BYTES);

      const snapAfterSeq = worker.buildSnapshot(store, sources, 2, stress.generated_at, {
        after_seq: 0,
        limit: 5,
      });
      assertStrictJsonValue(snapAfterSeq);
      assertNoUndefinedProjectIdOnNodes(snapAfterSeq.nodes);
      assert.ok(snapAfterSeq.next_cursor);

      const snapCursor = worker.buildSnapshot(store, sources, 3, stress.generated_at, {
        cursor: snapAfterSeq.next_cursor,
        limit: 5,
      });
      assertStrictJsonValue(snapCursor);
      assertNoUndefinedProjectIdOnNodes(snapCursor.nodes);

      const snapProject = worker.buildSnapshot(store, sources, 4, stress.generated_at, {
        project_id: 'proj-alpha',
      });
      assertStrictJsonValue(snapProject);
      assertNoUndefinedProjectIdOnNodes(snapProject.nodes);

      const snapProjectPaged = worker.buildSnapshot(store, sources, 5, stress.generated_at, {
        project_id: 'proj-alpha',
        after_seq: 0,
        limit: 5,
      });
      assertStrictJsonValue(snapProjectPaged);
      assertNoUndefinedProjectIdOnNodes(snapProjectPaged.nodes);

      // readIpcEventPage traversal (default, cursor, after_seq, project_id)
      const defaultPage = readIpcEventPage(store);
      assertStrictJsonValue(defaultPage);
      assert.ok(Buffer.byteLength(JSON.stringify(defaultPage), 'utf8') <= SNAPSHOT_LIMIT_BYTES);

      let cursor: string | null = null;
      let pages = 0;
      let totalRead = 0;
      do {
        const page: EventsPageResponse = readIpcEventPage(
          store,
          cursor ? { cursor, limit: 1000 } : { limit: 1000 },
        );
        pages++;
        assertStrictJsonValue(page);
        assert.ok(Buffer.byteLength(JSON.stringify(page), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
        totalRead += page.events.length;
        cursor = page.next_cursor;
        if (!page.has_more) break;
      } while (pages < 20);
      assert.ok(pages >= 2);
      assert.equal(totalRead, stress.events.length + 1);

      const alphaPage = readIpcEventPage(store, { project_id: 'proj-alpha', after_seq: 0, limit: 50 });
      assertStrictJsonValue(alphaPage);
      assert.ok(alphaPage.events.length > 0);
    } finally {
      store.close();
    }

    // 3. Link-budget overflow (Case B in fitSnapshotEvents)
    const overflowStore = new EventStore(join(overflowDir, 'events.db'));
    try {
      const at = '2026-12-19T12:00:00.000Z';
      const pad = 'L'.repeat(160);
      const overflowLinks: LinkRow[] = Array.from({ length: 1800 }, (_, i) => ({
        link_id: `overflow-link-${String(i).padStart(4, '0')}`,
        from_type: 'task',
        from_id: `t-${i}-${pad}`,
        to_type: 'item',
        to_id: `m-${i}-${pad}`,
        relation: 'dependency',
        evidence_ref: `ev-${i % 10}`,
        confidence: i % 2 === 0 ? 'exact' : 'inferred',
        valid_from: at,
        valid_to: null,
      }));
      const overflowEvents: EventRow[] = Array.from({ length: 10 }, (_, i) => ({
        event_id: `ev-${i}`,
        source: 'synthetic',
        source_instance: 'overflow',
        source_key: `ev-${i}`,
        type: 'dispatch',
        source_time: null,
        observed_at: at,
        entity_json: i < 5 ? { project_id: 'proj-overflow', task_id: `t-${i}` } : { session_id: `s-${i}` },
        payload_redacted: { state: 'working', pad: 'E'.repeat(100) },
        evidence_type: 'observed_event',
        confidence: 'exact',
        source_version: 'v1',
      }));
      overflowStore.append(overflowEvents, baseCp('overflow'), false, overflowLinks);

      const overflowSnap = worker.buildSnapshot(overflowStore, sources, 9, at);
      assertStrictJsonValue(overflowSnap);
      assertNoUndefinedProjectIdOnNodes(overflowSnap.nodes);
      assert.ok(Buffer.byteLength(JSON.stringify(overflowSnap), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
      assert.ok(
        (overflowSnap.links?.length ?? 0) < overflowLinks.length,
        `expected link budgeting to trim links (${overflowSnap.links?.length ?? 0} < ${overflowLinks.length})`,
      );
    } finally {
      overflowStore.close();
    }

    // 4. retention_trim reset_required page via readIpcEventPage
    const trimPath = join(trimDir, 'events.db');
    let trimStore = new EventStore(trimPath, { trim: 99_000_000, soft: 100_000_000, stop: 101_000_000, reserve: 0 });
    const fresh = new Date().toISOString();
    for (let b = 0; b < 8; b++) {
      const rows = Array.from({ length: 50 }, (_, i) => ({
        ...stress.events[0],
        event_id: `trim-ipc-${b * 50 + i}`,
        observed_at: fresh,
        payload_redacted: { pad: 'z'.repeat(2700) },
      }));
      trimStore.append(rows, baseCp('trim-ipc'));
    }
    trimStore.close();

    trimStore = new EventStore(trimPath, { trim: 600_000, soft: 800_000, stop: 1_000_000, reserve: 0 });
    try {
      let maint = trimStore.maintain();
      for (let i = 0; i < 8 && maint.mode !== 'normal'; i++) maint = trimStore.maintain();
      assert.ok(trimStore.seqBounds().prunedThroughSeq > 0);
      const resetPage = readIpcEventPage(trimStore, { after_seq: 1, limit: 50 });
      assert.equal(resetPage.reset_required, true);
      assertStrictJsonValue(resetPage);
    } finally {
      trimStore.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
    rmSync(overflowDir, { recursive: true, force: true });
    rmSync(trimDir, { recursive: true, force: true });
  }
});

test('activate(mockOrca) IPC handlers and snapshot.changed pushes emit strict JsonValue', async () => {
  const isolatedRoot = ensureIsolatedHome();

  const expectedPrivateDir =
    process.platform === 'darwin'
      ? join(isolatedRoot, 'Library', 'Application Support', 'seat-observer')
      : join(isolatedRoot, 'xdg-data', 'seat-observer');
  const seedDbPath = join(expectedPrivateDir, 'events.db');
  mkdirSync(dirname(seedDbPath), { recursive: true });

  // Pre-seed synthetic events (including one without project_id and one with project_id)
  const seedStore = new EventStore(seedDbPath);
  const nowIso = new Date().toISOString();
  seedStore.append(
    [
      {
        event_id: 'ipc-seed-1',
        source: 'synthetic',
        source_instance: 'fixture-ipc',
        source_key: 'ipc-seed-1',
        type: 'dispatch',
        source_time: nowIso,
        observed_at: nowIso,
        entity_json: { project_id: 'proj-alpha', task_id: 'task-1', session_id: 'sess-1', agy_seat: 'worker-a' },
        payload_redacted: { state: 'working' },
        evidence_type: 'observed_event',
        confidence: 'exact',
        source_version: 'v1',
      },
      {
        event_id: 'ipc-seed-2',
        source: 'synthetic',
        source_instance: 'fixture-ipc',
        source_key: 'ipc-seed-2',
        type: 'state_observed',
        source_time: null,
        observed_at: nowIso,
        entity_json: { session_id: 'sess-no-project', agy_seat: 'worker-b' },
        payload_redacted: { state: 'done' },
        evidence_type: 'observed_event',
        confidence: 'exact',
        source_version: 'v1',
      },
      {
        event_id: 'ipc-seed-gap',
        source: 'observer',
        source_instance: 'collector',
        source_key: 'collector',
        type: 'gap',
        source_time: null,
        observed_at: nowIso,
        entity_json: {},
        payload_redacted: { from: nowIso, to: nowIso, reason: 'synthetic_gap' },
        evidence_type: 'gap',
        confidence: 'unknown',
        source_version: null,
      },
    ],
    baseCp('fixture-ipc'),
  );
  seedStore.close();

  const panelHandlers = new Map<string, (input: unknown) => unknown>();
  const commandHandlers = new Map<string, () => unknown>();
  const eventHandlers = new Map<string, (event: Record<string, unknown>) => void>();
  const pushedEvents: Array<{ name: string; value: unknown }> = [];
  const hostCalls: Array<{ name: string; payload: unknown }> = [];

  const mockOrca = {
    api: { major: 1, minor: 0 },
    grantedCapabilities: [] as const,
    host: {
      has: (name: string) => name === 'statusBar.update',
      call: async (name: string, payload: unknown) => {
        hostCalls.push({ name, payload });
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
      post: (name: string, value: unknown) => {
        pushedEvents.push({ name, value });
      },
    },
    log: () => {},
  };

  let worker: typeof import('../../src/worker/index') | null = null;
  try {
    worker = await loadIsolatedWorker();
    await worker.default(mockOrca);
    assert.ok(existsSync(seedDbPath), 'activate must operate solely inside isolated temp HOME');

    // snapshot.get variants
    const snapshotGet = panelHandlers.get('snapshot.get');
    assert.ok(snapshotGet, 'snapshot.get handler must be registered');
    for (const req of [
      undefined,
      { project_id: 'proj-alpha' },
      { after_seq: 0, limit: 2 },
    ]) {
      const resp = snapshotGet(req) as Snapshot;
      assertStrictJsonValue(resp);
      assertNoUndefinedProjectIdOnNodes(resp.nodes);
      assert.ok(Buffer.byteLength(JSON.stringify(resp), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
      if (req === undefined) {
        const noProjNode = resp.nodes.find(n => n.id.includes('sess-no-project'));
        assert.ok(noProjNode, 'expected seeded session node without project_id');
        assert.equal(Object.prototype.hasOwnProperty.call(noProjNode, 'project_id'), false);
      }
    }

    // events.page variants
    const eventsPage = panelHandlers.get('events.page');
    assert.ok(eventsPage, 'events.page handler must be registered');
    for (const req of [
      undefined,
      { after_seq: 0, limit: 2 },
      { project_id: 'proj-alpha', limit: 2 },
    ]) {
      const resp = eventsPage(req) as EventsPageResponse;
      assertStrictJsonValue(resp);
      assert.ok(Buffer.byteLength(JSON.stringify(resp), 'utf8') <= SNAPSHOT_LIMIT_BYTES);
    }

    // ui.heartbeat
    const heartbeat = panelHandlers.get('ui.heartbeat');
    assert.ok(heartbeat, 'ui.heartbeat handler must be registered');
    const hbPanel = heartbeat({ view: 'panel', active_task: true });
    const hbEditor = heartbeat({ view: 'editor', active_task: false });
    assertStrictJsonValue(hbPanel);
    assertStrictJsonValue(hbEditor);
    assert.deepEqual(hbPanel, { ok: true });
    assert.deepEqual(hbEditor, { ok: true });

    // cockpit.open
    const cockpitOpen = panelHandlers.get('cockpit.open');
    assert.ok(cockpitOpen, 'cockpit.open handler must be registered');
    const openResp = cockpitOpen({});
    assertStrictJsonValue(openResp);

    // refresh command -> snapshot.changed push
    const refreshCmd = commandHandlers.get('refresh');
    assert.ok(refreshCmd, 'refresh command must be registered');
    const refreshResp = refreshCmd();
    assertStrictJsonValue(refreshResp);

    // agent.status.changed -> host event insert -> snapshot.changed push
    const statusChanged = eventHandlers.get('agent.status.changed');
    assert.ok(statusChanged, 'agent.status.changed listener must be registered');
    statusChanged({ state: 'working', paneKey: 'pane-strict-ipc', receivedAt: Date.now() });

    const snapshotChangedPushes = pushedEvents.filter(p => p.name === 'snapshot.changed');
    assert.ok(snapshotChangedPushes.length >= 2, 'expected snapshot.changed pushes from refresh and host event');
    for (const push of snapshotChangedPushes) {
      assertStrictJsonValue(push.value);
    }

    // Wait one microtask turn so tick's initial statusBar.update payload is captured if emitted
    await new Promise(resolve => setImmediate(resolve));
    for (const call of hostCalls) {
      assertStrictJsonValue(call.payload);
    }
  } finally {
    if (worker) await worker.deactivate();
  }
});
