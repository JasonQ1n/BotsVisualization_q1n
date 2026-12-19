import React, {useEffect, useState} from 'react';
import {useCockpit, connect} from '../store/cockpit-store';
import {zh} from '../locales/zh-CN';
const labels:Record<string,string>={working:'执行中',waiting_human:'等待人',source_error:'来源异常',suspected_stall:'疑似停滞',blocked:'阻塞',done:'完成',idle:'空闲',unknown:'未知'};
export function App() {
  const {snapshot,error,open,refresh}=useCockpit();
  const [notice,setNotice]=useState('');
  useEffect(()=>connect('panel'),[]);
  const known=snapshot?.seats.reduce((n,s)=>n+(s.needs_you??0),0)??0;
  const incomplete=snapshot?.seats.some(s=>s.needs_you===null)??true;
  const problems=snapshot?.sources.filter(s=>s.state==='degraded'||s.state==='incompatible').length??0;
  return <main className="panel">
    <div className="panel-head"><h1>席位态势</h1><button onClick={()=>void refresh()}>刷新</button></div>
    {snapshot?.mode==='mock'&&<p className="mock">{zh.mock}</p>}
    {error&&<p role="alert" className="warning">{error}</p>}
    {problems>0&&<p className="warning">来源异常 {problems}</p>}
    <div className="need-box"><span>需要你{incomplete?'（至少）':''}</span><strong>{incomplete&&known===0?'未知':`${incomplete?'≥':''}${known}`}</strong></div>
    <div className="capsules">{snapshot?.seats.map(s=><div className="capsule" key={s.id}><b>{s.id}</b><span>{labels[s.state]}</span>{s.needs_you!==null&&s.needs_you>0&&<em>{s.needs_you}</em>}</div>)}</div>
    <button className="primary" onClick={async()=>setNotice(await open())}>打开主区指挥台</button><p className="hint">{notice||zh.manual}</p>
  </main>;
}
