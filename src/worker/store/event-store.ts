import { DatabaseSync } from 'node:sqlite';
import { chmodSync, existsSync, mkdirSync, statSync, lstatSync, statfsSync, readFileSync, writeFileSync, renameSync, unlinkSync } from 'node:fs';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import type { CheckpointRow, EventRow, LinkRow } from '../../protocol';
import { bindingsForEvents } from '../domain/links';
import { redact } from '../security/allowlist-and-redact';
const MIB = 1024 * 1024;
export interface Quota { trim:number; soft:number; stop:number; reserve:number; days:number; }
const DEFAULT_QUOTA: Quota = {trim:48*MIB, soft:56*MIB, stop:64*MIB, reserve:512*1024, days:7};
export class EventStore {
  readonly db: DatabaseSync;
  private readonly quota: Quota;
  private pendingGap: string | null = null;
  private readonly gapFile: string;
  private markGap(): void {
    if (this.pendingGap) return;
    const started = new Date().toISOString();
    // Write a marker before acknowledging the pause; never overwrite a source checkpoint.
    const tmp = this.gapFile + '.tmp';
    writeFileSync(tmp, JSON.stringify({started}), {mode:0o600});
    renameSync(tmp, this.gapFile);
    this.pendingGap = started;
  }
  constructor(readonly file:string, quota:Partial<Quota> = {}) {
    this.quota = {...DEFAULT_QUOTA,...quota};
    this.gapFile = file + '.open-gap.json';
    mkdirSync(dirname(file),{recursive:true,mode:0o700});
    if (lstatSync(dirname(file)).isSymbolicLink() || (existsSync(file) && lstatSync(file).isSymbolicLink())) throw new Error('私有目录或数据库不能是符号链接');
    chmodSync(dirname(file),0o700);
    if (existsSync(this.gapFile)) {
      if (lstatSync(this.gapFile).isSymbolicLink()) throw new Error('缺口标记不能是符号链接');
      const marker = JSON.parse(readFileSync(this.gapFile, 'utf8')) as {started?:unknown};
      if (typeof marker.started !== 'string' || !Number.isFinite(Date.parse(marker.started))) throw new Error('缺口标记无效');
      this.pendingGap = marker.started;
    }
    this.db = new DatabaseSync(file); chmodSync(file,0o600);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=50; PRAGMA wal_autocheckpoint=100; PRAGMA journal_size_limit=1048576;
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT NOT NULL UNIQUE,source TEXT NOT NULL,source_instance TEXT NOT NULL,source_key TEXT NOT NULL,type TEXT NOT NULL,source_time TEXT,observed_at TEXT NOT NULL,entity_json TEXT NOT NULL,payload_redacted TEXT NOT NULL,evidence_type TEXT NOT NULL,confidence TEXT NOT NULL,source_version TEXT);
CREATE TABLE IF NOT EXISTS links_or_bindings(link_id TEXT PRIMARY KEY,from_type TEXT NOT NULL,from_id TEXT NOT NULL,to_type TEXT NOT NULL,to_id TEXT NOT NULL,relation TEXT NOT NULL,evidence_ref TEXT,confidence TEXT NOT NULL,valid_from TEXT NOT NULL,valid_to TEXT);
CREATE TABLE IF NOT EXISTS checkpoints_and_gaps(source_instance TEXT PRIMARY KEY,generation INTEGER NOT NULL,cursor_json TEXT NOT NULL,last_state_hash TEXT,last_success_at TEXT,last_error_code TEXT,open_gap_since TEXT,gap_reason TEXT);`);
  }
  bytes(): number { return [this.file,this.file+'-wal',this.file+'-shm'].reduce((sum,p)=>sum+(existsSync(p)?statSync(p).size:0),0); }
  private checkpointWal():void { try { this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)'); } catch {} }
  private prune(where:string, params:(string|number)[], now:string):number {
    const rows=this.db.prepare(`SELECT seq, observed_at FROM events e WHERE type NOT IN ('gap','baseline') AND ${where} ORDER BY seq LIMIT 250`).all(...params) as {seq:number;observed_at:string}[];
    if(!rows.length) return 0;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const del=this.db.prepare('DELETE FROM events WHERE seq=?'); for(const r of rows) del.run(r.seq);
      // Gap and deletion are one transaction: a crash cannot erase history without recording it.
      const payload=JSON.stringify({reason:'retention_trim',from:rows[0].observed_at,to:rows.at(-1)!.observed_at,first_seq:rows[0].seq,last_seq:rows.at(-1)!.seq});
      this.db.prepare(`INSERT INTO events(event_id,source,source_instance,source_key,type,source_time,observed_at,entity_json,payload_redacted,evidence_type,confidence,source_version) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`).run(`gap:retention:${randomUUID()}`,'observer','retention','retention','gap',null,now,'{}',payload,'gap','unknown',null);
      this.db.exec('COMMIT'); return rows.length;
    } catch(e) { this.db.exec('ROLLBACK'); throw e; }
  }
  maintain(now=Date.now()):{bytes:number;mode:'normal'|'limited'|'paused'} {
    let size=this.bytes();
    if(size>=this.quota.trim) {
      const at=new Date(now).toISOString(); const cutoff=new Date(now-this.quota.days*86400000).toISOString();
      let removed=0;
      // Bound work per pass. If more remains the next pass continues.
      removed+=this.prune('observed_at < ?', [cutoff], at);
      this.checkpointWal();
      if(this.bytes()>=this.quota.trim) removed+=this.prune('1=1', [], at);
      this.checkpointWal();
      if(removed) {
        // SQLite DELETE does not shrink the main file. Only compact our private DB,
        // and only with spare disk space. Otherwise stay in limited/paused mode.
        try {
          const fs=statfsSync(dirname(this.file)); const available=Number(fs.bavail)*Number(fs.bsize);
          if(available > this.bytes()*2 + 1024*1024) { this.db.exec('VACUUM'); this.checkpointWal(); }
        } catch { /* safe degradation: do not pretend capacity was recovered */ }
      }
      size=this.bytes();
    }
    return {bytes:size,mode:size+this.quota.reserve>=this.quota.stop?'paused':size>=this.quota.soft?'limited':'normal'};
  }
  append(events:EventRow[], checkpoint:CheckpointRow, essential=false, links:LinkRow[]=[]):{inserted:number;mode:string} {
    const status=this.maintain();
    if(status.mode==='paused'||(status.mode==='limited'&&!essential)){this.markGap();return {inserted:0,mode:status.mode};}
    if(events.length>500) throw new Error('事件批次超过 500');
    const input=events.map(e=>({...e,entity_json:redact(e.entity_json) as EventRow['entity_json'],payload_redacted:redact(e.payload_redacted) as EventRow['payload_redacted']}));
    if(Buffer.byteLength(JSON.stringify(input),'utf8')>256*1024) throw new Error('事件批次超过 256 KiB');
    let inserted=0; this.db.exec('BEGIN IMMEDIATE');
    try {
      const insert=this.db.prepare('INSERT INTO events(event_id,source,source_instance,source_key,type,source_time,observed_at,entity_json,payload_redacted,evidence_type,confidence,source_version) VALUES (?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING');
      for(const e of input) { const r=insert.run(e.event_id,e.source,e.source_instance,e.source_key,e.type,e.source_time,e.observed_at,JSON.stringify(e.entity_json),JSON.stringify(e.payload_redacted),e.evidence_type,e.confidence,e.source_version); inserted+=Number(r.changes); }
      if (this.pendingGap) {
        const start = this.pendingGap, end = new Date().toISOString();
        insert.run(`gap:capacity:${start}`,'observer','capacity','capacity','gap',null,end,'{}',JSON.stringify({from:start,to:end,reason:'capacity_pause'}),'gap','unknown',null);
      }
      const putLink=this.db.prepare('INSERT OR IGNORE INTO links_or_bindings(link_id,from_type,from_id,to_type,to_id,relation,evidence_ref,confidence,valid_from,valid_to) VALUES(?,?,?,?,?,?,?,?,?,?)');
      for(const l of [...bindingsForEvents(input),...links]) putLink.run(l.link_id,l.from_type,l.from_id,l.to_type,l.to_id,l.relation,l.evidence_ref,l.confidence,l.valid_from,l.valid_to);
      const cp=checkpoint;
      this.db.prepare(`INSERT INTO checkpoints_and_gaps(source_instance,generation,cursor_json,last_state_hash,last_success_at,last_error_code,open_gap_since,gap_reason) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(source_instance) DO UPDATE SET generation=excluded.generation,cursor_json=excluded.cursor_json,last_state_hash=excluded.last_state_hash,last_success_at=excluded.last_success_at,last_error_code=excluded.last_error_code,open_gap_since=excluded.open_gap_since,gap_reason=excluded.gap_reason`).run(cp.source_instance,cp.generation,JSON.stringify(cp.cursor_json),cp.last_state_hash,cp.last_success_at,cp.last_error_code,cp.open_gap_since,cp.gap_reason);
      this.db.exec('COMMIT'); if(this.pendingGap){try{unlinkSync(this.gapFile);}catch{ /* duplicate-safe marker will replay */ } this.pendingGap=null;} return {inserted,mode:status.mode};
    } catch(e) { this.db.exec('ROLLBACK'); throw e; }
  }
  addLink(link:LinkRow) { this.db.prepare('INSERT OR REPLACE INTO links_or_bindings(link_id,from_type,from_id,to_type,to_id,relation,evidence_ref,confidence,valid_from,valid_to) VALUES(?,?,?,?,?,?,?,?,?,?)').run(link.link_id,link.from_type,link.from_id,link.to_type,link.to_id,link.relation,link.evidence_ref,link.confidence,link.valid_from,link.valid_to); }
  links():LinkRow[] { return this.db.prepare('SELECT * FROM links_or_bindings ORDER BY valid_from,link_id').all() as unknown as LinkRow[]; }
  checkpoints():CheckpointRow[] { const rows=this.db.prepare('SELECT * FROM checkpoints_and_gaps').all() as Record<string,unknown>[];return rows.map(r=>({...r,cursor_json:JSON.parse(String(r.cursor_json))}) as unknown as CheckpointRow); }
  checkpoint(source:string):CheckpointRow|null {const r=this.db.prepare('SELECT * FROM checkpoints_and_gaps WHERE source_instance=?').get(source) as Record<string,unknown>|undefined;return r?{...r,cursor_json:JSON.parse(String(r.cursor_json))} as unknown as CheckpointRow:null;}
  recent(limit=100):EventRow[] {const rows=this.db.prepare('SELECT * FROM events ORDER BY seq DESC LIMIT ?').all(Math.min(20000,Math.max(1,limit))) as Record<string,unknown>[];return rows.reverse().map(r=>({...r,seq:Number(r.seq),entity_json:JSON.parse(String(r.entity_json)),payload_redacted:JSON.parse(String(r.payload_redacted))}) as unknown as EventRow);}
  close(){this.db.close();}
}
