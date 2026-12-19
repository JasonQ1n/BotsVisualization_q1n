export type Activity='active'|'inactive'|'unknown';
export class Scheduler {
  private leases=new Map<string,number>(); private inactiveSince:number|null=null; private failures=new Map<string,{count:number,next:number,openUntil:number,successes:number}>();
  constructor(private random=()=>Math.random()) {}
  heartbeat(view:'editor'|'panel',now=Date.now()){this.leases.set(view,now);}
  interval(activity:Activity,now=Date.now()):number {
    if(activity==='inactive'){this.inactiveSince??=now;}else this.inactiveSince=null;
    if(activity==='inactive'&&this.inactiveSince!==null&&now-this.inactiveSince>=300_000)return 30_000;
    return now-(this.leases.get('editor')??-Infinity)<=15_000&&activity==='active'?2_000:10_000;
  }
  canRun(source:string,now=Date.now()):boolean { const f=this.failures.get(source);return !f||now>=f.next&&now>=f.openUntil; }
  failure(source:string,now=Date.now()):number {
    const f=this.failures.get(source)??{count:0,next:0,openUntil:0,successes:0}; f.count++;f.successes=0;
    if(f.count>=5){f.openUntil=now+300_000;f.next=f.openUntil;}
    else if(f.count>=3){const base=Math.min(300_000,5000*2**(f.count-3));f.next=now+Math.round(base*(0.9+this.random()*0.2));}
    else f.next=now+2000;
    this.failures.set(source,f);return f.next;
  }
  success(source:string){const f=this.failures.get(source);if(!f)return;f.successes++;if(f.successes>=2)this.failures.delete(source);else {f.next=0;f.openUntil=0;}}
  state(source:string){return this.failures.get(source)??null;}
}
export async function busyRetry<T>(fn:()=>T|Promise<T>,sleep=(ms:number)=>new Promise(r=>setTimeout(r,ms))):Promise<T> {
  for(let i=0;;i++){try{return await fn();}catch(e){const text=String(e);if(i>=2||!/SQLITE_BUSY|database is locked/i.test(text))throw e;await sleep(25*(i+1));}}
}
export class MemoryGuard {
  private highSince:number|null=null;
  evaluate(rssBytes:number,now=Date.now()):'ok'|'soft'|'pause' {const mib=rssBytes/1024/1024;if(mib>200){this.highSince??=now;if(now-this.highSince>=30_000)return 'pause';}else this.highSince=null;return mib>150?'soft':'ok';}
}
/** CPU percentage is relative to one logical core; sampled at intervals >= 60 seconds. */
export class CpuGuard {
  private last:{micros:number;at:number}|null=null;private high=0;private normal=0;private throttled=false;
  sample(micros:number,at=Date.now()):boolean {
    if(!this.last){this.last={micros,at};return this.throttled;}
    const elapsed=at-this.last.at;if(elapsed<60_000)return this.throttled;
    const percent=Math.max(0,micros-this.last.micros)/(elapsed*1000)*100;this.last={micros,at};
    if(percent>5){this.high++;this.normal=0;if(this.high>=3)this.throttled=true;}else{this.high=0;this.normal++;if(this.normal>=5)this.throttled=false;}
    return this.throttled;
  }
}
