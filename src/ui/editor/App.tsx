import React, {useEffect, useMemo, useState} from 'react';
import {ReactFlow, Background, Controls, MarkerType, type Node, type Edge} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import {project} from '../../worker/domain/projection';
import {useCockpit, connect} from '../store/cockpit-store';
import {zh} from '../locales/zh-CN';
const eventLabels:Record<string,string>={dispatch:'派发',needs_you:'需要你',failure:'失败',retry:'重试',done:'完成',qa_reject:'审核打回',gap:'采集缺口',agent_status:'Agent 状态',state_observed:'状态快照',usage:'用量'};
const labels:Record<string,string>={working:'执行中',waiting_human:'等待人',source_error:'来源异常',suspected_stall:'疑似停滞',blocked:'阻塞',done:'完成',idle:'空闲',unknown:'未知'};
function format(value:unknown) { return value === null || value === undefined ? '未知' : typeof value === 'object' ? JSON.stringify(value) : String(value); }
export function App() {
  const {snapshot,selected,setSelected,error,refresh}=useCockpit();
  const [query,setQuery]=useState('');
  const [projectId,setProjectId]=useState('');
  const [state,setState]=useState('');
  const [confidence,setConfidence]=useState('');
  const [showInferred,setShowInferred]=useState(true);
  const [collapsed,setCollapsed]=useState<string[]>([]);
  const [focusUnlinked,setFocusUnlinked]=useState(false);
  const [replayAt,setReplayAt]=useState<number|null>(null);
  const [playing,setPlaying]=useState(false);
  const [speed,setSpeed]=useState(1);
  useEffect(()=>connect('editor'),[]);
  const ordered=useMemo(()=>[...(snapshot?.events??[])].sort((a,b)=>a.observed_at.localeCompare(b.observed_at)),[snapshot]);
  const start=ordered.length ? Date.parse(ordered[0].observed_at) : Date.now();
  const end=ordered.length ? Date.parse(ordered[ordered.length-1].observed_at) : start;
  useEffect(()=>{
    if (!playing || replayAt===null) return;
    const timer=setInterval(()=>setReplayAt(t=>{
      if(t===null)return null;
      const next=Math.min(end,t+250*speed);
      if(next>=end)setPlaying(false);
      return next;
    }),250);
    return ()=>clearInterval(timer);
  },[playing,replayAt===null,speed,end]);
  const view=useMemo(()=>{
    if(!snapshot)return null;
    const at=replayAt===null?snapshot.generated_at:new Date(replayAt).toISOString();
    const sourceAt=replayAt===null?snapshot.sources:snapshot.sources.map(s=>({...s,state:'unknown' as const,last_success_at:null,message:'历史来源健康不可重建'}));
    const result=project(snapshot.events,snapshot.links??[],sourceAt,at,snapshot.version);
    return {...result,mode:snapshot.mode};
  },[snapshot,replayAt]);
  const projects=useMemo(()=>[...new Set((snapshot?.events??[]).map(e=>e.entity_json.project_id).filter((x):x is string=>!!x))].sort(),[snapshot]);
  const visible=useMemo(()=>{
    if(!view)return [];
    return view.nodes.filter(n=>{
      const e=view.events.find(x=>x.event_id===n.event_id);
      const seat=n.seat?view.seats.find(s=>s.id===n.seat):undefined;
      if(projectId && n.project_id!==projectId && !n.project_ids?.includes(projectId))return false;
      if(n.kind!=='project' && ((n.project_id && collapsed.includes(n.project_id)) || (n.project_ids?.length && n.project_ids.every(p=>collapsed.includes(p)))))return false;
      if(state && (seat?.state??e?.payload_redacted.state??'unknown')!==state)return false;
      if(confidence && (e?.confidence??'unknown')!==confidence)return false;
      if(query && !`${n.label} ${JSON.stringify(e?.entity_json??{})}`.toLowerCase().includes(query.toLowerCase()))return false;
      return true;
    });
  },[view,projectId,collapsed,state,confidence,query]);
  const nodes=useMemo<Node[]>(()=>visible.map(n=>({id:n.id,position:{x:n.x,y:n.y},data:{label:n.label},type:'default'})),[visible]);
  const edges=useMemo<Edge[]>(()=>{
    const ids=new Set(visible.map(n=>n.id));
    return (view?.edges??[]).filter(e=>ids.has(e.from)&&ids.has(e.to)&&(showInferred||e.kind!=='inferred')&&(!confidence||e.confidence===confidence)).map(e=>({id:e.id,source:e.from,target:e.to,animated:e.kind==='message',markerEnd:{type:MarkerType.ArrowClosed},style:{stroke:e.kind==='message'?'#45d6bf':e.kind==='inferred'?'#e5aa51':'#899bc1',strokeWidth:2,strokeDasharray:e.kind==='inferred'?'5 5':undefined}}));
  },[view,visible,showInferred,confidence]);
  const found=view?.events.find(e=>e.event_id===selected);
  const node=view?.nodes.find(n=>n.id===selected);
  const edge=view?.edges.find(e=>e.id===selected);
  const evidence=found??view?.events.find(e=>e.event_id===(node?.event_id??edge?.evidence_ref));
  const selectedSeat=node?.seat?view?.seats.find(s=>s.id===node.seat):undefined;
  const bindings=evidence?(view?.links??[]).filter(l=>l.evidence_ref===evidence.event_id):[];
  const step=(direction:number)=>{
    const current=replayAt??end;
    const times=ordered.map(e=>Date.parse(e.observed_at));
    const next=direction<0?[...times].reverse().find(t=>t<current):times.find(t=>t>current);
    setReplayAt(next??(direction<0?start:end));setPlaying(false);
  };
  const gaps=ordered.filter(e=>e.type==='gap');
  return <main className="app">
    <header><div><b>{zh.title}</b><span className="sub"> / 六席位态势</span></div><div>{snapshot?.mode==='mock'&&<span className="mock">{zh.mock}</span>} <button onClick={()=>void refresh()}>{zh.refresh}</button></div></header>
    {error&&<div role="alert" className="warning">{error}</div>}
    <div className="layout">
      <aside className="rail"><h2>团队席位</h2>{view?.seats.map(s=><button className="seat" key={s.id} onClick={()=>setSelected(view.nodes.find(n=>n.seat===s.id)?.id??null)}>
        <span className="seat-top"><strong>{s.id}</strong><small>{labels[s.state]}</small></span><span>{s.role} · {s.sessions??'未知'} 会话</span>
        <span>{s.needs_you!==null&&s.needs_you>0&&<em>需要你 {s.needs_you}</em>} {s.qa_applicable&&<i>QA {s.qa_round??'?'}/2</i>}</span>
        <span className="usage"><span className="ring"/> {s.usage_tokens===null?'用量未知':`${s.usage_tokens.toLocaleString()} tokens`} · 额度{s.quota_fraction===null?'未知':`${Math.round(s.quota_fraction*100)}%`}</span>
      </button>)}</aside>
      <section className="graph">
        <div className="section-head"><h2>{replayAt===null?'实时拓扑':'历史拓扑'}</h2><span>━ 依赖　<span className="mint">━ 消息</span>　<span className="gold">┄ 推断</span></span></div>
        <div className="filters">
          <input aria-label="搜索" placeholder="搜索节点或 ID" value={query} onChange={e=>setQuery(e.target.value)}/>
          <select aria-label="项目筛选" value={projectId} onChange={e=>setProjectId(e.target.value)}><option value="">全部项目</option>{projects.map(p=><option key={p}>{p}</option>)}</select>
          <select aria-label="状态筛选" value={state} onChange={e=>setState(e.target.value)}><option value="">全部状态</option>{Object.entries(labels).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select>
          <select aria-label="置信度筛选" value={confidence} onChange={e=>setConfidence(e.target.value)}><option value="">全部置信度</option><option value="exact">精确</option><option value="inferred">推断</option><option value="unknown">未知</option></select>
          <label><input type="checkbox" checked={showInferred} onChange={e=>setShowInferred(e.target.checked)}/>显示推断边</label>
          <button onClick={()=>setFocusUnlinked(!focusUnlinked)}>未关联 {view?.unlinked?.length??0}</button>
        </div>
        <div className="filters">{projects.map(p=><button key={p} onClick={()=>setCollapsed(v=>v.includes(p)?v.filter(x=>x!==p):[...v,p])}>{collapsed.includes(p)?'展开':'折叠'}项目 {p}</button>)}</div>
        {focusUnlinked&&<div className="unlinked"><b>未关联（不猜测席位）</b>{view?.unlinked?.length?view.unlinked.map(x=><button key={x.event_id} onClick={()=>setSelected(x.event_id)}>{x.event_id.slice(0,20)} · {x.reason}</button>):<span> 暂无</span>}</div>}
        <div className="flow"><ReactFlow nodes={nodes} edges={edges} fitView onNodeClick={(_,n)=>setSelected(n.id)} onEdgeClick={(_,e)=>setSelected(e.id)} nodesDraggable={false}><Background/><Controls/></ReactFlow></div>
      </section>
      <aside className="inspector"><h2>{zh.inspector}</h2>{!selected?<p>{zh.empty}</p>:<>
        <h3>{node?.label??(edge?({dependency:'任务依赖',message:'消息流',inferred:'推断关系'}[edge.kind]):undefined)??(found?(eventLabels[found.type]??'其他事件'):undefined)??selected}</h3>
        <dl><dt>状态</dt><dd>{selectedSeat?labels[selectedSeat.state]:format(evidence?.payload_redacted.state)}</dd><dt>置信度</dt><dd>{evidence?.confidence??edge?.confidence??'unknown'}</dd><dt>证据类型</dt><dd>{evidence?.evidence_type??'未知'}</dd><dt>来源</dt><dd>{evidence?.source??'未知'}</dd><dt>来源时间</dt><dd>{evidence?.source_time??'未知'}</dd><dt>观测时间</dt><dd>{evidence?.observed_at??'未知'}</dd><dt>来源键</dt><dd>{evidence?.source_key??'未知'}</dd><dt>新鲜度</dt><dd>{view?.sources.find(s=>s.id===evidence?.source_instance)?.stale?'已过期':'未确认/见来源健康'}</dd><dt>QA 轮次</dt><dd>{selectedSeat?.qa_applicable?`${selectedSeat.qa_round??'?'}/2`:'不适用/未知'}</dd><dt>用量</dt><dd>{selectedSeat?.usage_tokens??'未知'}</dd><dt>关联证据</dt><dd>{bindings.length?bindings.map(x=>`${x.from_type}:${x.from_id} → ${x.to_type}:${x.to_id}`).join('；'):'无已记录绑定'}</dd></dl>
        <h3>已验证 handoff 字段</h3><p>{evidence?format(evidence.payload_redacted):'未知'}</p>
        {edge?.kind==='inferred'&&<p className="warning">此关系为推断，并非确定因果。</p>}
      </>}
      <h3>来源健康（当前）</h3>{snapshot?.sources.map(s=><p key={s.id}>{s.id}：{s.message}{s.stale?' · 已过期':''}</p>)}
      </aside>
    </div>
    <section className="timeline"><div className="section-head"><h2>事件与覆盖</h2><span>按观测时间回放；截断窗口与缺口内不保证完整</span></div>
      <div className="replay-controls"><button onClick={()=>{setReplayAt(null);setPlaying(false);}}>LIVE</button><button onClick={()=>{if(replayAt===null)setReplayAt(start);setPlaying(v=>!v);}}>{playing?'暂停':'播放'}</button><button onClick={()=>step(-1)}>上一步</button><button onClick={()=>step(1)}>下一步</button><select aria-label="回放速度" value={speed} onChange={e=>setSpeed(Number(e.target.value))}><option value={1}>1×</option><option value={10}>10×</option><option value={100}>100×</option></select><input aria-label="回放时间" type="range" min={start} max={Math.max(end,start+1)} value={replayAt??end} onChange={e=>{setPlaying(false);setReplayAt(Number(e.target.value));}}/><span>{replayAt===null?'LIVE':new Date(replayAt).toISOString()}</span></div>
      <div className="gap-band" aria-label="采集缺口带">{gaps.length?gaps.map(e=><button key={e.event_id} className="gap" onClick={()=>{setReplayAt(Date.parse(e.observed_at));setSelected(e.event_id);}}>缺口 · {e.observed_at.slice(11,19)}</button>):'未记录缺口 ≠ 覆盖完整'}</div>
      <div className="event-list">{ordered.map(e=><button key={e.event_id} className={e.type==='gap'?'event gap':'event'} onClick={()=>{setReplayAt(Date.parse(e.observed_at));setSelected(e.event_id);}}><time>{e.source_time?.slice(11,19)??'时间未知'}</time><b>{eventLabels[e.type]??'其他事件'}</b><span>{e.entity_json.agy_seat??'未关联'}</span></button>)}</div>
    </section>
  </main>;
}
