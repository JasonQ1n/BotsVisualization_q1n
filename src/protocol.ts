export const SEATS = ['assistant','coordinator','worker-a','worker-b','qa','scout'] as const;
export type SeatId = typeof SEATS[number];
export type Confidence = 'exact'|'inferred'|'unknown';
export type EvidenceType = 'observed_event'|'observed_snapshot'|'derived_delta'|'heuristic'|'gap';
export type SeatState = 'working'|'waiting_human'|'source_error'|'suspected_stall'|'blocked'|'done'|'idle'|'unknown';
export type JsonValue = null|boolean|number|string|JsonValue[]|{[key:string]:JsonValue};
export interface Entities { project_id?: string; bot_id?: string; session_id?: string; item_id?: string; task_id?: string; dispatch_id?: string; agy_seat?: SeatId; }
export interface EventRow { seq?: number; event_id:string; source:string; source_instance:string; source_key:string; type:string; source_time:string|null; observed_at:string; entity_json:Entities; payload_redacted:Record<string,JsonValue>; evidence_type:EvidenceType; confidence:Confidence; source_version:string|null; }
export interface LinkRow { link_id:string; from_type:string; from_id:string; to_type:string; to_id:string; relation:'dependency'|'message'|'binding'|'other'; evidence_ref:string|null; confidence:Confidence; valid_from:string; valid_to:string|null; }
export interface CheckpointRow { source_instance:string; generation:number; cursor_json:Record<string,JsonValue>; last_state_hash:string|null; last_success_at:string|null; last_error_code:string|null; open_gap_since:string|null; gap_reason:string|null; }
export interface SourceHealth { id:string; last_success_at:string|null; poll_ms:number; state:'ok'|'degraded'|'incompatible'|'disabled'|'unknown'; message:string; stale?:boolean; }
export interface SeatView { id:SeatId; role:string; state:SeatState; needs_you:number|null; sessions:number|null; qa_round:number|null; qa_applicable:boolean; usage_tokens:number|null; quota_fraction:number|null; }
export interface GraphNode { id:string; label:string; kind:'seat'|'project'|'task'|'session'; seat?:SeatId; status?:SeatState; event_id?:string; project_id?:string; project_ids?:string[]; x:number; y:number; }
export interface GraphEdge { id:string; from:string; to:string; kind:'dependency'|'message'|'inferred'; confidence:Confidence; evidence_ref:string|null; }
export interface Snapshot { version:number; generated_at:string; mode:'live'|'mock'; seats:SeatView[]; nodes:GraphNode[]; edges:GraphEdge[]; events:EventRow[]; sources:SourceHealth[]; links?:LinkRow[]; unlinked?:{event_id:string;reason:string}[]; }
export interface SnapshotRequest { project_id?:string; }
export interface HeartbeatRequest { view:'editor'|'panel'; active_task:boolean; }
export interface OpenResult { opened:boolean; reason:string; }
export interface IpcRequests { 'snapshot.get': {input:SnapshotRequest; output:Snapshot}; 'ui.heartbeat':{input:HeartbeatRequest; output:{ok:true}}; 'cockpit.open':{input:Record<string,never>;output:OpenResult}; }
export interface IpcPushes { 'snapshot.changed': {version:number}; }
export const SNAPSHOT_LIMIT_BYTES=512*1024;
export function stale(lastSuccess:string|null, pollMs:number, now=Date.now()):boolean { if(!lastSuccess || !Number.isFinite(Date.parse(lastSuccess))) return true; return now-Date.parse(lastSuccess)>Math.max(pollMs*3, 15_000); }
export function assertSnapshotSize(snapshot:Snapshot):Snapshot { const size=new TextEncoder().encode(JSON.stringify(snapshot)).byteLength; if(size>SNAPSHOT_LIMIT_BYTES) throw Object.assign(new Error('快照超过 512 KiB，请缩小项目范围'),{code:'snapshot_too_large',size}); return snapshot; }
