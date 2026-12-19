import type { Snapshot,EventRow,SeatId,SeatView } from '../../src/protocol';
const now='2026-12-19T07:00:00.000Z';
function event(id:string,type:string,seat:SeatId|null,payload:Record<string,string>,index:number):EventRow{return {event_id:id,source:'synthetic',source_instance:'fixture',source_key:id,type,source_time:new Date(Date.parse(now)+index*1000).toISOString(),observed_at:new Date(Date.parse(now)+index*1000).toISOString(),entity_json:seat?{agy_seat:seat}:{},payload_redacted:payload,evidence_type:type==='gap'?'gap':'observed_event',confidence:type==='gap'?'unknown':'exact',source_version:'fixture-v1',seq:index};}
export function syntheticSnapshot():Snapshot {
 const seats:SeatView[]=[
 {id:'assistant',role:'主秘书',state:'waiting_human',needs_you:1,sessions:1,qa_round:null,qa_applicable:false,usage_tokens:null,quota_fraction:null},
 {id:'coordinator',role:'协调者',state:'working',needs_you:0,sessions:2,qa_round:null,qa_applicable:false,usage_tokens:null,quota_fraction:null},
 {id:'worker-a',role:'Worker A',state:'working',needs_you:0,sessions:2,qa_round:null,qa_applicable:false,usage_tokens:13020,quota_fraction:null},
 {id:'worker-b',role:'Worker B',state:'done',needs_you:0,sessions:1,qa_round:null,qa_applicable:false,usage_tokens:9350,quota_fraction:null},
 {id:'qa',role:'只读盲审 QA',state:'working',needs_you:0,sessions:1,qa_round:1,qa_applicable:true,usage_tokens:null,quota_fraction:null},
 {id:'scout',role:'侦察与限额替补',state:'unknown',needs_you:0,sessions:0,qa_round:null,qa_applicable:false,usage_tokens:null,quota_fraction:null}];
 const events=[event('e1','dispatch','worker-a',{state:'working'},1),event('e2','dispatch','worker-b',{state:'working'},2),event('e3','needs_you','assistant',{state:'waiting_human'},3),event('e4','failure','worker-a',{state:'failed'},4),event('e5','retry','worker-a',{state:'working'},5),event('e6','done','worker-b',{state:'done'},6),event('e7','qa_reject','qa',{round:'1'},7),event('e8','gap',null,{reason:'collector_stopped'},8)];

 events[0].entity_json={agy_seat:'worker-a',project_id:'A',task_id:'A',session_id:'s2'};
 events[1].entity_json={agy_seat:'worker-b',project_id:'A',task_id:'A',session_id:'s3'};
 events[2].entity_json={agy_seat:'assistant',project_id:'B',task_id:'B',session_id:'s-assistant'};
 events[3].entity_json={agy_seat:'worker-a',project_id:'A',task_id:'A',session_id:'s2'};
 events[4].entity_json={agy_seat:'worker-a',project_id:'A',task_id:'A',session_id:'s2'};
 events[5].entity_json={agy_seat:'worker-b',project_id:'A',task_id:'A',session_id:'s3'};
 events[6].entity_json={agy_seat:'qa',project_id:'A',task_id:'qa',session_id:'s4'};
 const link = (link_id:string,from_type:string,from_id:string,to_type:string,to_id:string,relation:'dependency'|'message',confidence:'exact'|'inferred',evidence_ref:string|null) => ({link_id,from_type,from_id,to_type,to_id,relation,confidence,evidence_ref,valid_from:now,valid_to:null});
 const links=[link('a','project','A','task','A','dependency','exact','e1'),link('b','task','A','seat','worker-a','dependency','exact','e1'),link('c','task','A','seat','worker-b','dependency','exact','e2'),link('d','seat','worker-a','seat','qa','message','exact','e7'),link('e','project','B','task','B','dependency','inferred',null)];
 return {version:1,generated_at:'2026-12-19T07:00:20.000Z',links,mode:'mock',seats,events,sources:[{id:'fixture',last_success_at:now,poll_ms:2000,state:'ok',message:'合成数据'}],nodes:[
 {id:'pA',label:'项目 A',kind:'project',x:40,y:40}, {id:'tA',label:'并发任务',kind:'task',x:260,y:40,event_id:'e1'}, {id:'s2',label:'worker-a · Worker A',kind:'seat',seat:'worker-a',x:490,y:0,event_id:'e5'}, {id:'s3',label:'worker-b · Worker B',kind:'seat',seat:'worker-b',x:490,y:110,event_id:'e6'}, {id:'qa',label:'qa · 盲审 QA',kind:'seat',seat:'qa',x:730,y:30,event_id:'e7'}, {id:'pB',label:'项目 B',kind:'project',x:40,y:250}, {id:'tB',label:'等待人工决策',kind:'task',x:300,y:250,event_id:'e3'}],edges:[
 {id:'a',from:'pA',to:'tA',kind:'dependency',confidence:'exact',evidence_ref:'e1'},{id:'b',from:'tA',to:'s2',kind:'dependency',confidence:'exact',evidence_ref:'e1'},{id:'c',from:'tA',to:'s3',kind:'dependency',confidence:'exact',evidence_ref:'e2'},{id:'d',from:'s2',to:'qa',kind:'message',confidence:'exact',evidence_ref:'e7'},{id:'e',from:'pB',to:'tB',kind:'inferred',confidence:'inferred',evidence_ref:null}]};
}
