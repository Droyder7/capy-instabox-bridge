// Serializes all writes to one idempotent, 5-minute lease across all threads.
export class Lease {
  constructor(api,cfg,log=()=>{},now=Date.now){
    Object.assign(this,{api,cfg,log,now});this.work=new Map();this.expiry=0;this.next=0;this.block=0;
    this.timer=null;this.running=null;this.again=false;this.stopped=false;this.uncertain=false;
  }
  pulse(id,confirmed=true){
    if(!this.work.has(id)){
      this.work.set(id,{since:this.now(),manualRequested:false,confirmed});
      this.log('work_detected',{workingThreads:this.work.size});
    }
    else if(confirmed)this.work.get(id).confirmed=true;
    this.kick();
  }
  confirm(id){if(this.work.has(id))this.work.get(id).confirmed=true;}
  finish(id,unknown=false){
    if(!this.work.delete(id))return;
    if(unknown&&this.work.size===0)this.uncertain=true;
    this.kick();
  }
  kick(){
    if(this.stopped)return;
    clearTimeout(this.timer);this.timer=null;
    if(this.running){this.again=true;return;}
    this.running=Promise.resolve().then(()=>this.sync()).catch(e=>{
      const quiet=Math.max(Number(e.retry)||0, (e.status===401||e.status===403)?300000:5000);
      this.block=this.now()+Math.max(quiet,2000);
      if(e.code==='machine_cooldown'||quiet>=60000)this.work.clear();
      this.log('api_error',{status:e.status||0,retrySeconds:Math.ceil(quiet/1000)});
    }).finally(()=>{
      this.running=null;if(this.again){this.again=false;this.kick();}else this.schedule();
    });
  }
  schedule(){
    if(this.stopped||!this.work.size)return;
    const n=this.now();
    const pending=[...this.work.values()].filter(w=>!w.confirmed).map(w=>w.since+60000);
    const at=Math.min(Math.max(this.block,this.expiry>n?this.next:0,n+200),...pending);
    this.timer=setTimeout(()=>this.kick(),Math.min(2147483647,Math.max(1,at-n)));
  }
  async sync(){
    const t=this.now();
    // A committed user message may arrive before 'working'. Without a confirming
    // status, release rather than renewing an uncorroborated task indefinitely.
    for(const [id,w] of this.work)if(!w.confirmed && t-w.since>=60000)this.work.delete(id);
    if(!this.work.size){
      if(this.expiry>t&&!this.uncertain&&!this.cfg.dry)await this.api.drop();
      if(this.expiry>t)this.log(this.uncertain?'letting_lease_expire':'lease_released');
      this.expiry=this.next=0;this.uncertain=false;return;
    }
    if(t<this.block||t<this.next)return;
    if(this.expiry<=t){
      // Never start a late wake for a prompt likely already timed out.
      for(const [id,w] of this.work)if(t-w.since>60000)this.work.delete(id);
      if(!this.work.size)return;
    }
    if(this.cfg.dry){this.log('dry_run_lease');this.expiry=t+300000;this.next=t+120000;return}
    const m=await this.api.machine();
    if(!this.work.size||this.stopped)return;
    if(this.expiry<=this.now() && [...this.work.values()].every(w=>this.now()-w.since>=60000)){this.work.clear();return;}
    const cooling=Date.parse(m.cooldownUntil);
    if(cooling>this.now()||m.maxRunMinutes===0){this.block=Math.max(cooling||0,t+1000);this.work.clear();this.log('runtime_blocked');return;}
    if(m.state==='starting'||m.state==='resuming'){this.block=t+2000;return}
    if(m.operationId||(m.desiredState&&m.desiredState!==m.state)){
      this.work.clear();this.log('machine_transition');return;
    }
    if(m.state==='suspended'&&!m.autoSuspendedAt){
      // Never implicitly resume a runtime/cooldown pause or revive an old run on renewal.
      if(!this.cfg.manual||m.cooldownUntil||m.cooldownReason||this.expiry>t){
        this.work.clear();this.log('manual_or_runtime_pause');return;
      }
      const requests=[...this.work.values()];if(!requests.some(w=>w.manualRequested)){
        requests.forEach(w=>w.manualRequested=true);await this.api.resume();this.log('explicit_resume_requested');
      }
      this.block=this.now()+2000;return;
    }
    if(m.state!=='running'&&!(m.state==='suspended'&&m.autoSuspendedAt&&this.expiry<=t)){
      this.work.clear();this.log('not_wakeable');return;
    }
    const requested=this.now();await this.api.put();this.expiry=this.now()+300000;this.next=this.now()+120000;this.uncertain=false;
    this.log('lease_active',{workingThreads:this.work.size,requestMs:this.now()-requested});
  }
  async stop(){
    this.stopped=true;clearTimeout(this.timer);await this.running;
    if(!this.cfg.dry && this.expiry>this.now())try{await this.api.drop()}catch{this.log('letting_lease_expire')}
    this.work.clear();
  }
}
