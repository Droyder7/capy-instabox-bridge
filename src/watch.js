import {frames,safeId,safeCursor,HttpError} from './api.js';
import {setTimeout as sleep} from 'node:timers/promises';

// The first status on EVERY connection is a snapshot, not a fresh transition.
// Transcript replay and live frames share the same stream; use a connection-time
// boundary in addition to the persisted cursor. Conservative by design after gaps.
export function observer(id,store,lease,opened=Date.now(),now=Date.now){
  let status=null;
  return ({event,value:v,id:cursor})=>{
    if(event==='status'){
      if(!v||v.threadId!==id||!['working','waiting','idle','failed','archived'].includes(v.status))throw Error('invalid_status');
      if(status!==null && status!=='working'&&v.status==='working')lease.pulse(id);
      if(v.status==='working')lease.confirm?.(id);else lease.finish(id);
      status=v.status;
    } else if(event==='transcript'){
      if(!v||!safeCursor(cursor))return;
      const fresh=store.commit(id,cursor,v.source==='user'&&safeCursor(v.id)?v.id:null);
      const time=Date.parse(v.createdAt);
      if(status!==null&&fresh&&v.source==='user'&&safeCursor(v.id)&&time>=opened&&time<=now()+2000&&now()-time<=20000)
        lease.pulse(id,status==='working');
    } else if(event==='done'){lease.finish(id);return 'done'}
    else if(event==='error'){throw new HttpError(v?.code==='unauthorized'?401:v?.code==='forbidden'?403:503)}
  };
}

export class Watcher {
  constructor(api,store,lease,cfg,log) {
    Object.assign(this,{api,store,lease,cfg,log});this.listeners=new Map();this.root=new AbortController();this.selected=new Set();
  }
  async listen(id,slot){
    let failures=0;
    while(!slot.signal.aborted){
      const session=new AbortController();let watchdog;
      const beat=()=>{clearTimeout(watchdog);watchdog=setTimeout(()=>session.abort(),45000);};
      const signal=AbortSignal.any([slot.signal,session.signal]);let delay=2000;let started=Date.now();
      try{
        beat();const observation=observer(id,this.store,this.lease,started);
        const stream=await this.api.stream(id,this.store.get(id)?.cursor,signal);
        this.log('watching');
        for await(const frame of frames(stream,beat)){
          if(observation(frame)==='done')return;
        }
      }catch(e){
        if([401,403,404,400].includes(e.status)){this.log('stream_blocked',{status:e.status});return;}
        delay=Math.max(delay,e.retry||0);this.log('stream_retry',{status:e.status||0});
      }finally{
        clearTimeout(watchdog);session.abort();this.lease.finish(id,true);
      }
      if(Date.now()-started>45000)failures=0;
      delay=Math.max(delay,Math.min(60000,2000*(2**Math.min(5,failures++))))+Math.random()*400;
      try{await sleep(Math.min(delay,2147483647),null,{signal:slot.signal})}catch{return}
    }
  }
  async refresh(){
    // API pages ordered by activity. Bound discovery by stream slots + 20 pages.
    let cursor=null, scanned=0;const scanStart=Date.now(),ids=[],seen=new Set(), all=new Set();
    do{
      const page=await this.api.threads(cursor);
      for(const t of page.items){
        if(!safeId(t.id))continue;
        const work=this.lease.work.get(t.id);
        // Reconcile already-tracked work only. Discovery never wakes an idle machine.
        if(work?.confirmed && work.since<scanStart && (t.archived||['waiting','idle','failed','archived'].includes(t.status)))this.lease.finish(t.id);
        if(t.archived===true||t.status==='archived'||all.has(t.id))continue;
        if(this.cfg.ids.size&&!this.cfg.ids.has(t.id))continue;all.add(t.id);ids.push(t.id);
      }
      cursor=page.cursor;if(cursor&&seen.has(cursor))throw Error('repeated_page');seen.add(cursor);
    }while(cursor&&++scanned<20&&(!this.cfg.ids.size ? ids.length<this.cfg.max+1 : ids.length<this.cfg.ids.size));
    if(this.root.signal.aborted)return;
    // Keep active slots even if ordering changes, then take the most recent threads.
    const chosen=new Set([...new Set([...this.lease.work.keys(),...ids])].slice(0,this.cfg.max));
    this.selected=chosen;if(ids.length>this.cfg.max)this.log('stream_capacity',{watching:chosen.size});
    for(const [id,slot] of this.listeners)if(!chosen.has(id))slot.abort();
    for(const id of chosen){
      if(this.listeners.has(id))continue;
      const slot=new AbortController();this.listeners.set(id,slot);
      this.listen(id,slot).catch(()=>this.log('watch_ended')).finally(()=>{if(this.listeners.get(id)===slot)this.listeners.delete(id);});
    }
  }
  async run(){
    while(!this.root.signal.aborted){
      let delay=this.cfg.discovery;
      try{await this.refresh()}catch(e){delay=Math.max(delay,e.retry||0);this.log('discovery_error',{status:e.status||0})}
      try{await sleep(Math.min(delay,2147483647),null,{signal:this.root.signal})}catch{break}
    }
  }
  stop(){this.root.abort();for(const slot of this.listeners.values())slot.abort();}
}
