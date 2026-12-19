import { createHash } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';
import { openReadOnly, probe } from './schema-probe';

export interface Cursor { revision: string | number; id: string | number; }
export interface BaseProfile { fingerprint: string; table: string; idColumn: string; revisionColumn: string; revisionType?: 'integer' | 'text'; }
export interface Page<T> { fingerprint: string; rows: T[]; nextCursor: Cursor | null; hasMore: boolean; }
const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const BLOCKED = /(?:^|_)(?:access_?token|refresh_?token|auth_?token|oauth|password|passwd|secret|credential|api_?key|transcript|body|authorization|cookie)(?:_|$)/i;
export function safeIdentifier(name: string): string {
  if (!IDENTIFIER.test(name) || BLOCKED.test(name)) throw new Error('映射字段不允许');
  return `"${name}"`;
}
export function profileSignature(profile: unknown): string { return createHash('sha256').update(JSON.stringify(profile)).digest('hex'); }
export async function withPage<T>(file: string, roots: string[], profile: BaseProfile, columns: string[], cursor: Cursor | null, map: (row: Record<string, unknown>) => T): Promise<Page<T>> {
  const db = await openReadOnly(file, roots);
  try {
    const schema = probe(db);
    if (schema.fingerprint !== profile.fingerprint) throw Object.assign(new Error('schema 指纹不匹配'), { code: 'SCHEMA_MISMATCH' });
    const names = schema.tables[profile.table]?.map(c => c.name) ?? [];
    const fields = [...new Set([profile.idColumn, profile.revisionColumn, ...columns])];
    if (!fields.every(n => names.includes(n))) throw Object.assign(new Error('映射字段缺失'), { code: 'SCHEMA_MISMATCH' });
    const table = safeIdentifier(profile.table); const id = safeIdentifier(profile.idColumn); const rev = safeIdentifier(profile.revisionColumn);
    const select = fields.map(safeIdentifier).join(', ');
    // Cursor type and monotonicity must be verified for each approved source. A composite
    // (revision,id) key does not detect updates with reused/decreasing revision values.
    const where = cursor ? `WHERE (${rev} > ? OR (${rev} = ? AND ${id} > ?))` : '';
    const statement = db.prepare(`SELECT ${select} FROM ${table} ${where} ORDER BY ${rev} ASC, ${id} ASC LIMIT 501`);
    const rows = (cursor ? statement.all(cursor.revision, cursor.revision, cursor.id) : statement.all()) as Record<string, unknown>[];
    const batch = rows.slice(0, 500);
    const checkValue = (value: unknown): value is string | number => typeof value === 'string' ? value.length > 0 && value.length <= 256 : typeof value === 'number' && Number.isSafeInteger(value);
    for (const row of batch) {
      if (!checkValue(row[profile.idColumn]) || !checkValue(row[profile.revisionColumn])) throw new Error('无效游标值；已停止且不推进游标');
      if (profile.revisionType === 'integer' && typeof row[profile.revisionColumn] !== 'number') throw new Error('revision 类型不匹配');
      if (profile.revisionType === 'text' && typeof row[profile.revisionColumn] !== 'string') throw new Error('revision 类型不匹配');
    }
    for (let i = 1; i < rows.length; i++) {
      if (rows[i][profile.revisionColumn] === rows[i-1][profile.revisionColumn] && rows[i][profile.idColumn] === rows[i-1][profile.idColumn]) {
        throw new Error('游标键不唯一；已停止且不推进游标');
      }
    }
    const result = batch.map(map);
    const last = batch.at(-1);
    return { fingerprint: schema.fingerprint, rows: result, nextCursor: last ? {revision: last[profile.revisionColumn] as string | number, id: last[profile.idColumn] as string | number} : cursor, hasMore: rows.length > 500 };
  } finally { db.close(); }
}
