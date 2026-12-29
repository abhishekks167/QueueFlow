const {test}=require("node:test");
const assert=require("node:assert/strict");
const fs=require("node:fs");
const vm=require("node:vm");
const crypto=require("node:crypto");
function source(path){return fs.readFileSync(path,"utf8").split("<script>")[1].split("</script>")[0]}
function setup(clock={ms:0},store=new Map()){
  const code=source("vercel-demo/index.html").split("function toast")[0];
  const context=vm.createContext({crypto,URL,location:{href:"https://demo.invalid"},Date:class extends Date{static now(){return clock.ms}},localStorage:{getItem:k=>store.get(k),setItem:(k,v)=>store.set(k,v)}});
  vm.runInContext(code+"\nglobalThis.apiTest=api",context);
  return {api:context.apiTest,clock,store};
}
const spec={name:"Report",kind:"transform",payload:{values:[7,3,12]},priority:5,max_attempts:3,delay_seconds:0,idempotency_key:"same-key"};
const plain=x=>JSON.parse(JSON.stringify(x));
test("both dashboard scripts compile",()=>{for(const file of ["index.html","vercel-demo/index.html"])new vm.Script(source(file));assert.ok(true)});
test("scheduling, idempotency, transformation, local storage persistence",async()=>{
  const {api,clock,store}=setup();
  let a=await api("/api/jobs",{...spec,delay_seconds:3});assert.equal(a.created,true);
  const b=await api("/api/jobs",{...spec,delay_seconds:3});assert.equal(b.created,false);assert.equal(a.job.id,b.job.id);
  assert.equal((await api("/api/jobs/"+a.job.id)).job.status,"queued");
  clock.ms=3100;await api("/api/overview");
  clock.ms=4600;let d=await api("/api/jobs/"+a.job.id);assert.equal(d.job.status,"succeeded");assert.deepEqual(plain(d.job.result),{count:3,sum:22,sorted:[3,7,12]});
  const r=setup(clock,store);assert.equal((await r.api("/api/jobs/"+a.job.id)).job.status,"succeeded");
  await assert.rejects(api("/api/jobs",{...spec,delay_seconds:3,name:"different"}),/Key already used/);
});
test("retry metadata, permanent failure and redrive lineage",async()=>{
  const {api,clock}=setup();
  let a=await api("/api/jobs",{...spec,kind:"always_fail",max_attempts:2});
  await api("/api/overview");clock.ms=1500;
  let d=await api("/api/jobs/"+a.job.id);assert.equal(d.retry_decisions[0].metadata.decision,"retry");
  assert.equal(d.retry_decisions[0].metadata.attempts_remaining,1);
  clock.ms=3600;await api("/api/overview");clock.ms=5100;
  d=await api("/api/jobs/"+a.job.id);assert.equal(d.job.status,"dead");
  assert.equal(d.retry_decisions[1].metadata.decision,"dead_letter");
  await api("/api/jobs/"+a.job.id+"/redrive",{});
  d=await api("/api/jobs/"+a.job.id);assert.equal(d.redrive_count,1);
  assert.equal(d.retry_decisions[2].metadata.job_id,a.job.id);
});
test("reject invalid priority and cancel delayed job",async()=>{
  const {api}=setup();await assert.rejects(api("/api/jobs",{...spec,priority:100}),/Invalid/);
  const a=await api("/api/jobs",{...spec,delay_seconds:60});
  await api("/api/jobs/"+a.job.id+"/cancel",{});assert.equal((await api("/api/jobs/"+a.job.id)).job.status,"canceled");
});
