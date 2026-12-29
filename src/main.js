import {pathToFileURL} from 'node:url';
import {state} from './state.js';
import {clients,safeId} from './api.js';
import {Lease} from './lease.js';
import {Watcher} from './watch.js';
export function config(e=process.env){
  const flag=(key)=>{const val=e[key]||'false';if(!['true','false'].includes(val))throw Error('invalid_flag_'+key);return val==='true'};
  const number=(v,defaultValue,min,max)=>{const n=Number(v||defaultValue);if(!Number.isSafeInteger(n)||n<min||n>max)throw Error('invalid_numeric_config');return n;};
  const dry=!flag('BRIDGE_LIVE'), ids=new Set((e.CAPY_THREAD_IDS||'').split(',').map(s=>s.trim()).filter(Boolean));
  const max=number(e.MAX_STREAMS,4,1,8);
  if(!e.CAPY_API_KEY||!/^m_[a-z2-7]{26}$/.test(e.INSTABOX_MACHINE_ID||''))throw Error('need_capy_key_and_exact_machine_id');
  if(!dry&&(!flag('ONLY_INSTABOX_CONFIRMED')||!e.INSTABOX_API_KEY))throw Error('live_needs_single_machine_confirmation_and_key');
  if(ids.size>max||[...ids].some(id=>!safeId(id))||(e.CAPY_PROJECT_ID&&!safeId(e.CAPY_PROJECT_ID)))throw Error('invalid_thread_scope');
  return {capy:e.CAPY_API_KEY,box:e.INSTABOX_API_KEY,machine:e.INSTABOX_MACHINE_ID,dry,manual:flag('RESUME_MANUAL_SUSPEND'),project:e.CAPY_PROJECT_ID,ids,max,discovery:1000*number(e.DISCOVERY_SECONDS,300,120,3600),dir:e.BRIDGE_STATE_DIR||'./state'};
}
export function app(cfg,fetcher=fetch,log=(event,fields={})=>console.log(JSON.stringify({at:new Date().toISOString(),event,...fields}))){
  const api=clients(cfg,fetcher),store=state(cfg.dir),lease=new Lease(api,cfg,log),watch=new Watcher(api,store,lease,cfg,log);
  return {async run(){log(cfg.dry?'dry_run_start':'live_start');await watch.run()},async stop(){watch.stop();await lease.stop()}};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  try{
    const service=app(config());
    for(const s of ['SIGINT','SIGTERM'])process.once(s,()=>service.stop().catch(()=>{process.exitCode=1}));
    await service.run();
  }catch{console.error('Bridge did not start. Check configuration and state-file permissions.');process.exitCode=1;}
}
