import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {DatabaseSync} from 'node:sqlite';
import {EventStore} from '../../src/worker/store/event-store';
import {probe,openReadOnly} from '../../src/worker/adapters/schema-probe';
import {scanOrchestration} from '../../src/worker/adapters/orchestration-db';
import {scanSessionDomain} from '../../src/worker/adapters/session-domain-db';
import {scanAgy} from '../../src/worker/adapters/agy-sqlite';
import {safeIdentifier} from '../../src/worker/adapters/paged-sqlite';
import {RecoveryGate} from '../../src/worker/adapters/recovery-gate';
import {redact} from '../../src/worker/security/allowlist-and-redact';
import {project} from '../../src/worker/domain/projection';
import {resolveSeat} from '../../src/worker/domain/links';
import {syntheticSnapshot} from '../fixtures/synthetic';
import type {CheckpointRow, LinkRow} from '../../src/protocol';
const cp:CheckpointRow={source_instance:'fixture',generation:1,cursor_json:{},last_state_hash:null,last_success_at:null,last_error_code:null,open_gap_since:null,gap_reason:null};
const temp=()=>mkdtempSync(join(tmpdir(),'observer-v2-'));
test('1,201 rows stream in 500/500/201 batches without refusal and resume cursor',async()=>{
 const dir=temp(),file=join(dir,'source.db');const w=new DatabaseSync(file);
 try {
  w.exec('PRAGMA journal_mode=WAL; CREATE TABLE jobs(id INTEGER PRIMARY KEY, revision INTEGER NOT NULL, state TEXT, usage_tokens INTEGER)');
  const ins=w.prepare('INSERT INTO jobs VALUES(?,?,?,?)');w.exec('BEGIN');for(let i=1;i<=1201;i++)ins.run(i,i,'working',i);w.exec('COMMIT');
  const r=await openReadOnly(file,[dir]);const fp=probe(r).fingerprint;r.close();
  const profile={fingerprint:fp,table:'jobs',idColumn:'id',revisionColumn:'revision',stateColumn:'state',revisionType:'integer' as const};
  let cursor=null as null|{id:string|number;revision:string|number};const counts:number[]=[];const ids=new Set<string>();
  for(let i=0;i<4;i++){const page=await scanOrchestration(file,[dir],profile,cursor);counts.push(page.events.length);page.events.forEach(e=>ids.add(e.event_id));cursor=page.nextCursor;if(!page.hasMore)break;}
  assert.deepEqual(counts,[500,500,201]);assert.equal(ids.size,1201);
  assert.equal((await scanOrchestration(file,[dir],profile,cursor)).events.length,0);
 } finally {w.close();rmSync(dir,{recursive:true,force:true});}
});
test('same cursor pair cannot silently skip a duplicate at a batch boundary',async()=>{
 const dir=temp(),file=join(dir,'source.db');const w=new DatabaseSync(file);
 try {w.exec("CREATE TABLE jobs(id INTEGER,revision INTEGER,state TEXT); INSERT INTO jobs VALUES(1,1,'working'),(1,1,'done')");const r=await openReadOnly(file,[dir]);const fp=probe(r).fingerprint;r.close();await assert.rejects(scanOrchestration(file,[dir],{fingerprint:fp,table:'jobs',idColumn:'id',revisionColumn:'revision',stateColumn:'state'}),/不唯一/);}finally{w.close();rmSync(dir,{recursive:true,force:true});}
});
test('schema rejection recovers after profile fingerprint changes',async()=>{
 const dir=temp(),file=join(dir,'source.db');const w=new DatabaseSync(file);try{w.exec("CREATE TABLE jobs(id INTEGER,revision INTEGER,state TEXT);INSERT INTO jobs VALUES(1,1,'working')");const r=await openReadOnly(file,[dir]);const fingerprint=probe(r).fingerprint;r.close();const gate=new RecoveryGate();const bad='bad-profile:inode:size:mtime';gate.reject(bad);assert.equal(gate.allows(bad),false);assert.equal(gate.allows(fingerprint+':inode:size:mtime'),true);const result=await scanOrchestration(file,[dir],{fingerprint,table:'jobs',idColumn:'id',revisionColumn:'revision',stateColumn:'state'});assert.equal(result.events.length,1);gate.accept();assert.equal(gate.allows(bad),true);}finally{w.close();rmSync(dir,{recursive:true,force:true});}
});
test('usage columns accepted and authentication column refused, usage survives redaction',()=>{
 assert.equal(safeIdentifier('usage_tokens'),'"usage_tokens"');assert.equal(safeIdentifier('input_tokens'),'"input_tokens"');assert.throws(()=>safeIdentifier('access_token'));
 assert.deepEqual(redact({input_tokens:123,usage_tokens:456,access_token:'secret'}),{input_tokens:123,usage_tokens:456,access_token:'[已脱敏]'});
});
test('capacity pruning deletes recent oldest records and really recovers space',()=>{
 const dir=temp(),file=join(dir,'events.db');try{
  let db=new EventStore(file,{trim:99_000_000,soft:100_000_000,stop:101_000_000,reserve:0});
  const sample=syntheticSnapshot().events[0],fresh=new Date().toISOString();
  for(let batch=0;batch<8;batch++) {const rows=Array.from({length:50},(_,i)=>({...sample,event_id:`row-${batch*50+i}`,observed_at:fresh,payload_redacted:{message:`${batch}-${i}-`+'x'.repeat(2700)}}));db.append(rows,cp);}
  db.close();db=new EventStore(file,{trim:600_000,soft:800_000,stop:1_000_000,reserve:0});
  const before=db.bytes();let result=db.maintain();for(let i=0;i<8 && result.mode!=='normal';i++)result=db.maintain();
  assert.ok(db.bytes()<before,`${db.bytes()} should be below ${before}`);assert.equal(result.mode,'normal');
  assert.ok(db.recent(1000).some(e=>e.type==='gap'&&e.payload_redacted.reason==='retention_trim'));
  const output=db.append([{...sample,event_id:'after-prune',observed_at:fresh}],cp);assert.equal(output.inserted,1);db.close();
 }finally{rmSync(dir,{recursive:true,force:true});}
});
test('capacity pause marker survives restart without overwriting an actual source gap',()=>{
 const dir=temp(),file=join(dir,'events.db');try{let db=new EventStore(file,{trim:0,soft:0,stop:1,reserve:0});assert.equal(db.append([syntheticSnapshot().events[0]],cp).mode,'paused');db.close();db=new EventStore(file);const real={...cp,open_gap_since:'2020-01-01T00:00:00.000Z',gap_reason:'source_offline'};db.append([],real,true);assert.equal(db.checkpoint('fixture')?.gap_reason,'source_offline');assert.ok(db.recent().some(e=>e.type==='gap'&&e.payload_redacted.reason==='capacity_pause'));db.close();}finally{rmSync(dir,{recursive:true,force:true});}
});
test('replay uses the same projection and excludes future facts',()=>{
 const s=syntheticSnapshot();const a=project(s.events,s.links??[],s.sources,s.events[2].observed_at),b=project(s.events,s.links??[],s.sources,s.events[2].observed_at);assert.deepEqual(a,b);assert.equal(a.events.length,3);assert.equal(a.seats.find(x=>x.id==='assistant')?.needs_you,1);assert.equal(a.events.some(e=>e.type==='qa_reject'),false);
});
test('contradictory seat bindings remain unlinked; shared account is not an identity',()=>{
 const time='2026-01-01T00:00:00.000Z';const l=(id:string,to:string):LinkRow=>({link_id:id,from_type:'session',from_id:'s',to_type:'seat',to_id:to,relation:'binding',evidence_ref:id,confidence:'exact',valid_from:time,valid_to:null});
 const result=resolveSeat([{type:'session',id:'s'}],[l('a','worker-a'),l('b','worker-b')],time);assert.equal(result.seat,null);assert.equal(result.reason,'绑定冲突');
 const e={...syntheticSnapshot().events[0],entity_json:{session_id:'s'},observed_at:time};const p=project([e],[l('a','worker-a'),l('b','worker-b')],[],time);assert.equal(p.unlinked?.[0].reason,'绑定冲突');
 const account={...l('c','coordinator'),from_type:'account',from_id:'shared'};assert.equal(resolveSeat([{type:'account',id:'shared'}],[account],time).seat,null);
});
test('session and AGY adapters read approved synthetic schemas without guessing quota',async()=>{
 const dir=temp(),file=join(dir,'source.db'),w=new DatabaseSync(file);try{
 w.exec("CREATE TABLE sessions(id INTEGER,revision INTEGER,sid TEXT,bot TEXT);INSERT INTO sessions VALUES(1,1,'s1','bot1');CREATE TABLE usage(id INTEGER,revision INTEGER,sid TEXT,model TEXT,input_tokens INTEGER,output_tokens INTEGER,cache_read INTEGER,cache_write INTEGER,ttft INTEGER,duration INTEGER);INSERT INTO usage VALUES(1,1,'s1','m1',100,50,20,10,150,1000)");
 const r=await openReadOnly(file,[dir]);const fingerprint=probe(r).fingerprint;r.close();
 const sessions=await scanSessionDomain(file,[dir],{fingerprint,table:'sessions',idColumn:'id',revisionColumn:'revision',sessionColumn:'sid',botColumn:'bot'});assert.equal(sessions.events[0].entity_json.session_id,'s1');
 const usage=await scanAgy(file,[dir],{fingerprint,table:'usage',idColumn:'id',revisionColumn:'revision',sessionColumn:'sid',modelColumn:'model',inputColumn:'input_tokens',outputColumn:'output_tokens',cacheReadColumn:'cache_read',cacheWriteColumn:'cache_write',ttftColumn:'ttft',durationColumn:'duration',inputIsUncached:true});
 assert.equal(usage.events[0].payload_redacted.output_tokens,50);assert.equal(usage.events[0].payload_redacted.quota_fraction,null);assert.equal(usage.events[0].payload_redacted.cache_hit_rate,20/130);assert.equal(usage.events[0].payload_redacted.speed_tps,50);
 }finally{w.close();rmSync(dir,{recursive:true,force:true});}
});

test('six scenario live projection: branches, waiting, retry, completion, QA, gap',()=>{
 const s=syntheticSnapshot(),p=project(s.events,s.links??[],s.sources,s.generated_at);
 const deps=p.edges.filter(e=>e.kind==='dependency'&&e.from.includes(':task:A'));
 assert.equal(deps.length,2);assert.equal(p.seats.find(x=>x.id==='assistant')?.state,'waiting_human');
 assert.ok(p.events.some(e=>e.type==='failure'));assert.ok(p.events.some(e=>e.type==='retry'));assert.equal(p.seats.find(x=>x.id==='worker-b')?.state,'done');
 assert.equal(p.seats.find(x=>x.id==='qa')?.qa_round,1);assert.equal(p.events.find(e=>e.type==='gap')?.confidence,'unknown');
});
test('cross-project duplicate task IDs cannot fabricate dependency edges',()=>{
 const s=syntheticSnapshot();const duplicate={...s.events[0],event_id:'duplicate',entity_json:{...s.events[0].entity_json,project_id:'another'}};
 const p=project([...s.events,duplicate],s.links??[],s.sources,s.generated_at);
 assert.equal(p.edges.some(e=>e.id==='b'),false);assert.ok(p.unlinked?.some(x=>x.reason.includes('跨项目')));
});
test('routes.conf parser rejects credential material without exposing it',async()=>{
 const {writeFileSync}=await import('node:fs');const {readRouteHints}=await import('../../src/worker/adapters/routes-conf');
 const dir=temp(),file=join(dir,'routes.conf');try{writeFileSync(file,'worker-a.route=route_a\n');assert.deepEqual(await readRouteHints(file,[dir]),[{seat:'worker-a',value:'route_a'}]);writeFileSync(file,'access_token=do-not-output-this\n');await assert.rejects(readRouteHints(file,[dir]),e=>{assert.doesNotMatch(String(e),/do-not-output-this/);return true;});}finally{rmSync(dir,{recursive:true,force:true});}
});
