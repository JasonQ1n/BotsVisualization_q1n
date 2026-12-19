import { createHash } from 'node:crypto';
import { SEATS, type EventRow, type Entities, type SeatId, type LinkRow } from '../../protocol';
import { withPage, type BaseProfile, type Cursor } from './paged-sqlite';

export interface ApprovedProfile extends BaseProfile { stateColumn: string; projectColumn?: string; botColumn?: string; sessionColumn?: string; itemColumn?: string; taskColumn?: string; dispatchColumn?: string; seatColumn?: string; dependencyFromTaskColumn?: string; dependencyToTaskColumn?: string; messageFromTaskColumn?: string; messageToTaskColumn?: string; }
export async function scanOrchestration(file: string, roots: string[], profile: ApprovedProfile | null, cursor: Cursor | null = null) {
  if (!profile) return { fingerprint: '', events: [] as EventRow[], reason: '未配置已批准的 schema 映射', links: [] as LinkRow[], nextCursor: cursor, hasMore: false };
  const at = new Date().toISOString();
  const allowed = new Set(['working', 'blocked', 'waiting', 'done', 'failed', 'idle']);
  const links:LinkRow[]=[];
  const page = await withPage(file, roots, profile, [profile.stateColumn, ...[profile.projectColumn,profile.botColumn,profile.sessionColumn,profile.itemColumn,profile.taskColumn,profile.dispatchColumn,profile.seatColumn,profile.dependencyFromTaskColumn,profile.dependencyToTaskColumn,profile.messageFromTaskColumn,profile.messageToTaskColumn].filter((v):v is string=>!!v)], cursor, row => {
    const id = String(row[profile.idColumn]); const revision = String(row[profile.revisionColumn]);
    const state = String(row[profile.stateColumn] ?? '').toLowerCase();
    if (!allowed.has(state)) throw new Error('未识别的状态；停止并保留游标');
    const key = createHash('sha256').update(JSON.stringify([profile.fingerprint, id, revision])).digest('hex');
    const entities:Entities={};
    const mappings: [keyof Entities, string|undefined][] = [['project_id',profile.projectColumn],['bot_id',profile.botColumn],['session_id',profile.sessionColumn],['item_id',profile.itemColumn],['task_id',profile.taskColumn],['dispatch_id',profile.dispatchColumn],['agy_seat',profile.seatColumn]];
    for (const [field,column] of mappings) {
      const value=column?row[column]:undefined;
      if(typeof value==='string' && /^[\w.:-]{1,160}$/.test(value)) {
        if(field==='agy_seat') { if((SEATS as readonly string[]).includes(value)) entities.agy_seat=value as SeatId; }
        else entities[field]=value;
      }
    }
    // A relation is emitted only for an explicitly approved pair of task-ID columns.
    for (const [relation,fromColumn,toColumn] of [
      ['dependency',profile.dependencyFromTaskColumn,profile.dependencyToTaskColumn],
      ['message',profile.messageFromTaskColumn,profile.messageToTaskColumn],
    ] as const) {
      const from=fromColumn?row[fromColumn]:undefined, to=toColumn?row[toColumn]:undefined;
      if(typeof from==='string' && typeof to==='string' && /^[\w.:-]{1,160}$/.test(from) && /^[\w.:-]{1,160}$/.test(to)) {
        links.push({link_id:`${relation}:${key}`,from_type:'task',from_id:from,to_type:'task',to_id:to,relation,evidence_ref:`orchestration:${key}`,confidence:'exact',valid_from:at,valid_to:null});
      }
    }
    return { event_id: `orchestration:${key}`, source: 'orchestration', source_instance: 'orchestration', source_key: createHash('sha256').update(id).digest('hex'), type: 'state_observed', source_time: null, observed_at: at, entity_json: entities, payload_redacted: {state}, evidence_type: 'observed_snapshot', confidence: 'exact', source_version: profile.fingerprint } satisfies EventRow;
  });
  return {fingerprint: page.fingerprint, events: page.rows, links, reason: 'ok', nextCursor: page.nextCursor, hasMore: page.hasMore};
}
