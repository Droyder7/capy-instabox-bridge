import { randomUUID } from 'node:crypto';
export const CAPY='https://api.capy.ai/api/v1', BOX='https://api.instabox.sh/v1';
export const safeId=s=>typeof s==='string' && /^[A-Za-z0-9_-]{1,191}$/.test(s);
export const safeCursor=s=>typeof s==='string' && /^[!-~]{1,512}$/.test(s);
export class HttpError extends Error {
  constructor(status,retry=0,code='') { super('HTTP '+status); Object.assign(this,{status,retry,code}); }
}
export function clients(cfg,fetcher=fetch) {
  const machine=BOX+'/machines/'+encodeURIComponent(cfg.machine), lease=machine+'/activity-leases/capy-bridge';
  const req=async(url, opts={}, stream=false)=>{
    const h=url.startsWith(CAPY+'/') ? {Authorization:'Bearer '+cfg.capy} : {'X-API-Key':cfg.box};
    const r=await fetcher(url,{...opts,redirect:'error',headers:{...h,...opts.headers},signal:opts.signal??AbortSignal.timeout(60000)});
    if(!r.ok) {
      const retryHeader=r.headers.get('retry-after'); let b={};
      try{b=await r.json()}catch{}
      const seconds=Number(retryHeader)||Number(b.retryAfterSeconds)||Number(b.error?.retryAfterSeconds)||0;
      const retry=seconds>0 ? seconds*1000 : Math.max(0,(Date.parse(retryHeader)||0)-Date.now());
      throw new HttpError(r.status,retry,b.error?.code||b.code||'');
    }
    if(stream){
      if(!(r.headers.get('content-type')||'').toLowerCase().startsWith('text/event-stream')||!r.body) throw Error('unexpected_stream');
      return r.body;
    }
    if(opts.method&&opts.method!=='GET'){await r.body?.cancel();return}
    return r.json();
  };
  return {
    async threads(cursor){
      const u=new URL(CAPY+'/threads');u.searchParams.set('limit','100');
      if(cfg.project)u.searchParams.set('projectId',cfg.project);if(cursor)u.searchParams.set('cursor',cursor);
      const p=await req(u.href);
      if(!Array.isArray(p.items)||!(p.cursor===null||typeof p.cursor==='string'))throw Error('invalid_page');
      return p;
    },
    stream(id,cursor,signal){
      if(!safeId(id))throw Error('invalid_thread');
      return req(CAPY+'/threads/'+id+'/stream',{signal,headers:{Accept:'text/event-stream',...(safeCursor(cursor)?{'Last-Event-ID':cursor}:{})}},true);
    },
    async machine(){const r=await req(machine);return r.machine??r},
    put:()=>req(lease,{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({ttlSeconds:300})}),
    drop:()=>req(lease,{method:'DELETE'}),
    resume:()=>req(machine+'/resume',{method:'POST',headers:{'Idempotency-Key':randomUUID()}})
  };
}

// Only dispatch complete frames. No transcript text is retained by the caller.
export async function* frames(body,onBytes=()=>{}){
  const dec=new TextDecoder();let buf='',event='',id='',data=[],size=0;
  for await(const chunk of body){
    onBytes();buf+=dec.decode(chunk,{stream:true});
    let pos;
    while((pos=buf.indexOf('\n'))>=0){
      const line=buf.slice(0,pos).replace(/\r$/,'');buf=buf.slice(pos+1);
      if(line===''){
        if(data.length && ['transcript','status','done','error'].includes(event)) {
          const value=JSON.parse(data.join('\n')); yield {event,id,value};
        }
        event='';id='';data=[];size=0;continue;
      }
      size+=line.length;if(size>4*1024*1024)throw Error('oversize_frame');
      const i=line.indexOf(':');if(i<=0)continue;const key=line.slice(0,i),val=line.slice(i+1).replace(/^ /,'');
      if(key==='event')event=val;if(key==='id'&&safeCursor(val))id=val;if(key==='data')data.push(val);
    }
    if(buf.length>4*1024*1024)throw Error('oversize_line');
  }
}
