// Dedicated process entry point. Supervisors may import this module from a
// wrapper, and versioned release paths may contain symlinks. Do not gate
// startup on process.argv[1] or the canonical module URL.
import {app,config} from './bridge.js';

async function main(){
  try{
    const service=app(config());
    for(const s of ['SIGINT','SIGTERM'])process.once(s,()=>service.stop().catch(()=>{process.exitCode=1}));
    await service.run();
  }catch{console.error('Bridge did not start. Check configuration and state-file permissions.');process.exitCode=1;}
}
void main();
