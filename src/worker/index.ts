import { homedir } from 'node:os';
import { join } from 'node:path';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { safeReadPath } from './security/allowlist-and-redact';
import { EventStore } from './store/event-store';
import { Scheduler, MemoryGuard, CpuGuard, busyRetry, type Activity } from './scheduler';
import { scanOrchestration, type ApprovedProfile } from './adapters/orchestration-db';
import { scanSessionDomain, type SessionProfile } from './adapters/session-domain-db';
import { scanAgy, type AgyProfile } from './adapters/agy-sqlite';
import { profileSignature, safeIdentifier, type Cursor } from './adapters/paged-sqlite';
import { RecoveryGate } from './adapters/recovery-gate';
import { project } from './domain/projection';
import { assertSnapshotSize, type CheckpointRow, type EventRow, type SourceHealth, type LinkRow } from '../protocol';
interface Host {
  api:{major:number;minor:number};grantedCapabilities:readonly string[];
  host:{has:(s:string)=>boolean;call:(name:string,payload:unknown)=>Promise<unknown>};
  commands:{register:(id:string,handler:()=>unknown)=>unknown};
  events:{on:(name:string,handler:(event:Record<string,unknown>)=>void)=>unknown};
  panels:{handle:(name:string,handler:(input:any)=>unknown)=>unknown;post:(name:string,value:unknown)=>unknown};
  log:(s:string)=>void;
}
let store:EventStore|null=null,timer:ReturnType<typeof setTimeout>|null=null,stopping=false,lastHeartbeat=0;
const scheduler=new Scheduler(),memory=new MemoryGuard(),cpu=new CpuGuard();
let version=0,activity:Activity='unknown';
const gates=new Map<string,RecoveryGate>();
const health=new Map<string,SourceHealth>();
const base=process.platform==='darwin'?join(homedir(),'Library','Application Support'):join(homedir(),'.local','share');
const privateDir=join(base,'seat-observer');
const orcaRoot=process.platform==='darwin'?join(homedir(),'Library','Application Support','orca'):join(homedir(),'.config','orca');
const now=()=>new Date().toISOString();
function cp(source:string):CheckpointRow {return store?.checkpoint(source)??{source_instance:source,generation:0,cursor_json:{},last_state_hash:null,last_success_at:null,last_error_code:null,open_gap_since:null,gap_reason:null};}
function safeText(x:unknown):string|null {return typeof x==='string'&&/^[\w.:-]{1,160}$/.test(x)?x:null;}
function publish(orca:Host){version++;try{void Promise.resolve(orca.panels.post('snapshot.changed',{version})).catch(()=>{});}catch{}}
function snapshot(){const events=store?.recent(1500)??[];const links=store?.links()??[];return assertSnapshotSize(project(events,links,[...health.values()],now(),version));}
function saveHeartbeat(force=false){if(!store||(!force&&Date.now()-lastHeartbeat<30_000))return;const t=now(),old=cp('collector');const result=store.append([],{...old,last_success_at:t},true);if(result.mode!=='paused')lastHeartbeat=Date.now();}
function recordHostEvent(orca:Host,p:Record<string,unknown>){
 if(!store)return;const state=typeof p.state==='string'?p.state:'';if(!['working','blocked','waiting','done'].includes(state))return;
 const time=typeof p.receivedAt==='number'&&Number.isFinite(p.receivedAt)?p.receivedAt:Date.now();const session=safeText(p.sessionId),workspace=safeText(p.workspaceId),terminal=safeText(p.terminalId);
 const id=createHash('sha256').update(JSON.stringify([workspace,session,terminal,state,time])).digest('hex');const at=now();
 const event:EventRow={event_id:`host:${id}`,source:'orca_host',source_instance:'orca_host',source_key:id,type:'agent_status',source_time:new Date(time).toISOString(),observed_at:at,entity_json:{...(session?{session_id:session}:{}),...(workspace?{project_id:workspace}:{})},payload_redacted:{state},evidence_type:'observed_event',confidence:'exact',source_version:null};
 const out=store.append([event],{...cp('orca_host'),last_success_at:at},true);if(out.inserted)publish(orca);activity=state==='working'?'active':'unknown';
}
type SourceName='orchestration'|'session_domain'|'agy-worker-a'|'agy-worker-b'|'agy-qa'|'agy-scout';
function readConfig(name:SourceName):Record<string,unknown>|null {
 const file=join(privateDir,`${name}-profile.json`);if(!existsSync(file))return null;
 const raw=readFileSync(file,'utf8');if(Buffer.byteLength(raw)>8192)throw new Error('映射配置过大');
 const value=JSON.parse(raw) as Record<string,unknown>;if(!value||typeof value!=='object'||Array.isArray(value))throw new Error('映射配置无效');
 if(typeof value.fingerprint!=='string'||!/^[a-f0-9]{64}$/.test(value.fingerprint))throw new Error('映射指纹无效');
 for(const [key,v] of Object.entries(value)){if(key.endsWith('Column')||key==='table'){if(typeof v!=='string')throw new Error('映射字段无效');safeIdentifier(v);}}
 return value;
}
async function scanOne(name:SourceName, delay:number, orca:Host){
 if(!store||!scheduler.canRun(name))return;const cfg=readConfig(name);
 if(!cfg){health.set(name,{id:name,last_success_at:null,poll_ms:delay,state:'disabled',message:'未配置经批准的 schema 映射'});return;}
 const file=name==='orchestration'?join(orcaRoot,'orchestration.db'):name==='session_domain'?join(orcaRoot,'agent-session-domain.db'):typeof cfg.file==='string'?cfg.file:'';
 const roots=name.startsWith('agy-')?[join(homedir(),'.agent-homes',name.slice(4))]:[orcaRoot];if(!file)throw new Error('AGY 文件未配置');
 const validatedFile=await safeReadPath(file,roots);const stat=statSync(validatedFile);const identity=`${stat.dev}:${stat.ino}`;const configHash=profileSignature(cfg);const signature=`${configHash}:${identity}:${stat.size}:${stat.mtimeMs}`;
 const gate=gates.get(name)??new RecoveryGate();gates.set(name,gate);if(!gate.allows(signature))return;
 const old=cp(name);const same=old.cursor_json.configHash===configHash&&old.cursor_json.identity===identity;
 const cursor=same?(old.cursor_json.cursor as unknown as Cursor|null)??null:null;
 try {
  const result=await busyRetry(async()=>name==='orchestration'?scanOrchestration(validatedFile,roots,cfg as unknown as ApprovedProfile,cursor):name==='session_domain'?scanSessionDomain(validatedFile,roots,cfg as unknown as SessionProfile,cursor):scanAgy(validatedFile,roots,cfg as unknown as AgyProfile,cursor));
  const generation=same?old.generation:old.generation+1;const events=result.events.map(e=>({...e,event_id:`g${generation}:${e.event_id}`,source_instance:name,...(name.startsWith('agy-')?{entity_json:{...e.entity_json,agy_seat:name.slice(4) as 'worker-a'|'worker-b'|'qa'|'scout'}}:{})}));
  const relations:LinkRow[]='links' in result ? result.links.map(l=>({...l,link_id:`g${generation}:${l.link_id}`,evidence_ref:l.evidence_ref?`g${generation}:${l.evidence_ref}`:null})) : [];
  const out=store.append(events,{...old,generation,cursor_json:{configHash,identity,cursor:result.nextCursor as any},last_success_at:now(),last_error_code:null},false,relations);
  health.set(name,{id:name,last_success_at:out.mode==='normal'?now():old.last_success_at,poll_ms:delay,state:out.mode==='normal'?'ok':'degraded',message:out.mode==='normal'?(result.hasMore?'增量追赶中':'只读采集正常'):'容量保护中'});
  if(out.mode==='normal'){gate.accept();scheduler.success(name);}if(out.inserted)publish(orca);
 }catch(e){if((e as {code?:string}).code==='SCHEMA_MISMATCH'){gate.reject(signature);health.set(name,{id:name,last_success_at:old.last_success_at,poll_ms:delay,state:'incompatible',message:'schema 指纹不匹配，等待配置或文件变化'});}else{health.set(name,{id:name,last_success_at:old.last_success_at,poll_ms:delay,state:'degraded',message:'采集失败；敏感详情已隐藏'});}scheduler.failure(name);}
}
async function tick(orca:Host){
 if(stopping||!store)return;let delay=scheduler.interval(activity);const m=memory.evaluate(process.memoryUsage().rss);const usage=process.cpuUsage();if(cpu.sample(usage.user+usage.system)||m!=='ok')delay=30_000;
 try{saveHeartbeat();if(m!=='pause')for(const name of ['orchestration','session_domain','agy-worker-a','agy-worker-b','agy-qa','agy-scout'] as const){try{await scanOne(name,delay,orca);}catch{scheduler.failure(name);health.set(name,{id:name,last_success_at:cp(name).last_success_at,poll_ms:delay,state:'degraded',message:'配置或来源不可用'});}}}
 catch{try{orca.log('seat-observer: collector error; details suppressed');}catch{}}
 const bad=[...health.values()].some(x=>x.state==='degraded'||x.state==='incompatible');
 try{if(orca.host.has('statusBar.update'))await orca.host.call('statusBar.update',{id:'collector',text:bad?'席位采集 · 异常':'席位采集',tone:bad?'warning':'neutral',tooltip:bad?'存在来源异常':'查看采集状态'});}catch{}
 if(!stopping)timer=setTimeout(()=>void tick(orca),delay);
}
export default async function activate(orca:Host){
 stopping=false;store=new EventStore(join(privateDir,'events.db'));const previous=cp('collector');
 if(previous.last_success_at&&Date.now()-Date.parse(previous.last_success_at)>45_000){const t=now();const event:EventRow={event_id:`gap:collector:${previous.last_success_at}`,source:'observer',source_instance:'collector',source_key:'collector',type:'gap',source_time:null,observed_at:t,entity_json:{},payload_redacted:{from:previous.last_success_at,to:t,reason:'collector_unobserved'},evidence_type:'gap',confidence:'unknown',source_version:null};store.append([event],{...previous,last_success_at:t},true);}
 orca.panels.handle('snapshot.get',()=>snapshot());
 orca.panels.handle('ui.heartbeat',(input:{view?:string})=>{if(input?.view==='editor'||input?.view==='panel')scheduler.heartbeat(input.view);return {ok:true};});
 orca.panels.handle('cockpit.open',()=>({opened:false,reason:'未申请 workspace:write。请在 Orca 中手动打开用户批准的 .seatview 锚点文件。'}));
 orca.commands.register('refresh',()=>{publish(orca);return {ok:true};});orca.events.on('agent.status.changed',p=>{try{recordHostEvent(orca,p);}catch{try{orca.log('seat-observer: host event was not stored');}catch{}}});void tick(orca);
}
export async function deactivate(){stopping=true;if(timer)clearTimeout(timer);if(store){try{saveHeartbeat(true);}finally{store.close();store=null;}}}
