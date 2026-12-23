import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { definePlugin, type ChildTaskSpec } from "../src/sdk/index.js";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { createTempDbPath } from "./helpers.js";

const scope = {mode:"write_scoped",allowedResources:["doc:a","doc:b","doc:c"],allowedActions:["edit"],forbiddenActions:["publish"]};
const deadline = "2030-01-01T00:01:00.000Z";
const child = (key:string, resources:string[], dependsOn?:string[]):ChildTaskSpec => ({
  key,title:key,goal:key,phase:"edit",authScope:scope,deliverableSpec:{},
  exclusiveWriteResources:{resources,startBefore:deadline},dependsOn,
});
const capabilities = {runtime:"synthetic",resources:scope.allowedResources,supportsQuery:true,
  supportsChildWriteLeases:true,supportsAppendInput:false,supportsCancel:true,supportsResume:false,
  inputAckGranularity:"received",maxConcurrency:4};
const env = () => ({messageId:crypto.randomUUID(),timestamp:new Date().toISOString()});

async function start(db:string, plan:ChildTaskSpec[], now:()=>Date, maxStarts=4, startBefore?:string) {
  const store = new SqliteStore(db), plugins = new PluginRegistry();
  await plugins.use(definePlugin({name:"fixture",register(ctx){
    ctx.registerWorkPlugin({name:"fixture",matches:()=>true,deriveGroupKey:()=>undefined,
      createInitialPlan:()=>({title:"Parent",goal:"Parent",phase:"plan",authScope:scope,
        childPlanLimits:{maxStarts,maxConcurrent:4,...(startBefore?{startBefore}:{})},deliverableSpec:{},context:{},requiredResources:[]}),
      verifyResult:()=>({status:"verified",summary:"Verified",reasons:[]})});
    ctx.registerDecisionPolicy?.({name:"planner",decide(ctx){
      return {action:ctx.trigger.kind==="task_created" && ctx.allowedActions.includes("dispatch_children")?"dispatch_children":"noop",
        expectedInputVersion:ctx.task.inputVersion,reason:"test",children:plan, idempotencyKey:"plan"};
    }});
  }}));
  const router = new RouterService({store,plugins,allowedWorkers:["w"],now});
  const server = new HttpWsServer({router,host:"127.0.0.1",port:0,authToken:"test-token"});
  const addr=await server.start();
  const api=async(path:string,body?:object)=>{
    const response=await fetch(addr.url+"/api/v1/"+path,{headers:{authorization:"Bearer test-token","content-type":"application/json"},
      ...(body?{method:"POST",body:JSON.stringify(body)}:{})});
    return {status:response.status,body:await response.json()};
  };
  const sync=async(legacy=false)=>((await api("workers/w/sync",{capabilities:{...capabilities,
    ...(legacy?{supportsChildWriteLeases:undefined}:{})}})).body as WorkerSyncResponse).pendingMessages;
  const assignments=async(legacy=false)=>(await sync(legacy)).filter((msg):msg is AttemptAssignMessage=>msg.type==="attempt.assign");
  const inspect=async(id:string)=>(await api("tasks/"+id)).body;
  const admit=async(id:string)=>{const r=await api("events",{eventId:id,source:"fixture",kind:"goal"});if(!r.body.taskId)throw new Error(JSON.stringify(r));return r.body.taskId as string;};
  const accept=async(msg:AttemptAssignMessage,accepted=true)=>api("workers/w/messages",{...env(),type:"attempt.accept",
    taskId:msg.packet.taskId,attemptId:msg.packet.attemptId,inReplyTo:msg.messageId,accepted,
    ...(accepted?{executionHandle:"execution:"+msg.packet.attemptId}:{})});
  const complete=async(msg:AttemptAssignMessage)=>api("workers/w/messages",{...env(),type:"attempt.result",
    taskId:msg.packet.taskId,attemptId:msg.packet.attemptId,inputVersion:msg.packet.inputVersion,
    conclusion:"Done",artifacts:[],unresolved:[],evidence:[]});
  return {store,router,api,inspect,admit,sync,assignments,accept,complete,close:async()=>{await server.stop();store.close();}};
}

describe("durable child write-resource reservation and budget receipts",()=>{
  it("atomically excludes common resources, preserves unrelated parallelism and dependency ordering",async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const plan=[child("a",["doc:a","doc:b"]),child("b",["doc:b"]),child("c",["doc:c"]),child("d",["doc:a"],["a"])];
    const e=await start(tmp.dbPath,plan,now,3);
    try {
      const parent=await e.admit("one");
      await e.assignments(true);
      expect((await e.inspect(parent)).childPlans[0].startsUsed).toBe(0);
      let started=await e.assignments();if(started.length===0)started=await e.assignments();
      expect(started.map(x=>x.packet.goal).sort()).toEqual(["a","c"]);
      const [a,c]=[started.find(s=>s.packet.goal==="a")!,started.find(s=>s.packet.goal==="c")!];
      const inspected=(await e.inspect(parent)).childPlans[0];
      expect(inspected.startsUsed).toBe(2);
      expect(inspected.children.find((x:any)=>x.key==="b").blockers).toContain("write_resource_conflict:doc:b");
      const receiptPath="tasks/"+a.packet.taskId+"/child-starts/"+a.packet.attemptId+"?inputVersion=1";
      const receipt=(await e.api(receiptPath)).body.receipt;
      expect(receipt).toMatchObject({operationId:a.packet.attemptId,outcome:"reserved",inputVersion:1,
        budgets:[{parentTaskId:parent,startsUsed:1,startsRemaining:2}]});
      expect((await e.api(receiptPath.replace("=1","=2"))).status).toBe(409);
      expect((await e.api(receiptPath.replace(a.packet.attemptId,"unknown"))).status).toBe(404);
      expect((await e.api(receiptPath)).body.receipt).toEqual(receipt);
      expect((await e.accept(a)).body.stage).toBe("processed");
      expect((await e.accept(c)).body.stage).toBe("processed");
      expect((await e.complete(a)).body.stage).toBe("processed");
      const next=await e.assignments();
      expect(next).toHaveLength(1);
      expect(["b","d"]).toContain(next[0].packet.goal);
      expect((await e.inspect(parent)).childPlans[0].startsUsed).toBe(3);
      expect((await e.api(receiptPath)).body.receipt).toEqual(receipt);
      expect((await e.api(receiptPath)).body.state.status).toBe("COMPLETED");
      expect((await e.complete(a)).body.stage).not.toBe("processed");
    } finally {await e.close();tmp.cleanup();}
  });
  it("retains an exposed lease across deadline/restart and unknown outcome, without re-start",async()=>{
    const tmp=createTempDbPath();let clock=Date.parse("2030-01-01T00:00:00Z");
    const now=()=>new Date(clock);const plan=[child("a",["doc:a"]),{...child("b",["doc:a"]),exclusiveWriteResources:{resources:["doc:a"],startBefore:"2030-01-01T00:02:00Z"}},child("c",["doc:a"])];
    let e=await start(tmp.dbPath,plan,now);let closed=false;
    try {
      const parent=await e.admit("one");let started=await e.assignments();if(!started.length)started=await e.assignments();
      expect(started).toHaveLength(1);const a=started[0];
      const receiptPath="tasks/"+a.packet.taskId+"/child-starts/"+a.packet.attemptId+"?inputVersion=1";
      const original=(await e.api(receiptPath)).body.receipt;
      expect((await e.accept(a,false)).body.stage).toBe("processed");
      expect((await e.api(receiptPath)).body.state.status).toBe("UNKNOWN");
      clock=Date.parse("2030-01-01T00:01:01Z");await e.router.tickSupervisor();
      await e.close();closed=true;
      clock=Date.parse("2030-01-01T00:00:30Z");
      e=await start(tmp.dbPath,plan,now);closed=false;
      expect(await e.assignments()).toHaveLength(0);
      expect((await e.api(receiptPath)).body.receipt).toEqual(original);
      const p=(await e.inspect(parent)).childPlans[0];
      expect(p.startsUsed).toBe(1);
      expect(p.children.find((x:any)=>x.key==="b").blockers).toContain("write_resource_conflict:doc:a");
      expect(p.children.find((x:any)=>x.key==="c").blockers).toContain("write_resource_start_window_closed");
    } finally {if(!closed)await e.close();tmp.cleanup();}
  });

  it("counts nested starts against every ancestor, binds effective cutoff, and rejects repeat handoff on another Router",async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const plan:ChildTaskSpec[]=[
      {key:"g1",title:"G1",goal:"G1",phase:"plan",kind:"planning",authScope:scope,deliverableSpec:{},
        childPlanLimits:{maxStarts:1},children:[child("a",["doc:a"]),child("b",["doc:b"])]},
      {key:"g2",title:"G2",goal:"G2",phase:"plan",kind:"planning",authScope:scope,deliverableSpec:{},
        children:[child("c",["doc:c"])]},
    ];
    const cutoff="2030-01-01T00:00:40.000Z";
    const a=await start(tmp.dbPath,plan,now,2,cutoff);
    const b=await start(tmp.dbPath,plan,now,2,cutoff);
    try {
      const root=await a.admit("nested");
      const transfers=(await Promise.all([a.assignments(),b.assignments()])).flat();
      const more=transfers.length<2?(await Promise.all([a.assignments(),b.assignments()])).flat():[];
      const assignments=[...transfers,...more];
      expect(assignments).toHaveLength(2);
      expect(new Set(assignments.map(x=>x.packet.attemptId)).size).toBe(2);
      expect(assignments.some(x=>x.packet.goal==="c")).toBe(true);
      for (const msg of assignments) {
        expect(msg.packet.childWriteLease?.startBefore).toBe(cutoff);
        const r=(await b.api("tasks/"+msg.packet.taskId+"/child-starts/"+msg.packet.attemptId+"?inputVersion=1")).body.receipt;
        expect(r.budgets).toHaveLength(2);
        expect(r.budgets[1].parentTaskId).toBe(root);
        expect(r.budgets[1].startsUsed).toBeLessThanOrEqual(2);
        expect(r.budgets[0].startsUsed).toBe(1);
      }
      expect((await a.inspect(root)).childPlans[0].startsUsed).toBe(2);
      expect((await Promise.all([a.assignments(),b.assignments()])).flat()).toHaveLength(0);
    } finally {await b.close();await a.close();tmp.cleanup();}
  });

  it("keeps legacy unleased write-scoped work compatible but serializes it against an opted-in overlapping lease", async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const legacyScope={...scope,allowedResources:["doc:a"]};
    const legacy:ChildTaskSpec={key:"a",title:"a",goal:"a",phase:"edit",authScope:legacyScope,deliverableSpec:{}};
    const e=await start(tmp.dbPath,[legacy,child("b",["doc:a"]),child("c",["doc:b"])],now);
    try {
      const root=await e.admit("mixed");let started=await e.assignments();if(!started.length)started=await e.assignments();
      expect(started.map(x=>x.packet.goal).sort()).toEqual(["a","c"]);
      const a=started.find(x=>x.packet.goal==="a")!;
      expect(a.packet.childWriteLease).toBeUndefined();
      expect((await e.inspect(root)).childPlans[0].children.find((x:any)=>x.key==="b").blockers).toContain("write_resource_conflict:doc:a");
      await e.accept(a);
      await e.complete(a);
      const next=await e.assignments();
      expect(next.map(x=>x.packet.goal)).toEqual(["b"]);
    } finally {await e.close();tmp.cleanup();}
  });

  it("rejects an unauthorized resource declaration without partially admitting the child graph",async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const e=await start(tmp.dbPath,[child("a",["doc:a"]),child("bad",["doc:other"])],now);
    try {
      const root=await e.admit("invalid");
      expect((await e.inspect(root)).childPlans).toEqual([]);
      expect(e.store.listTasks()).toHaveLength(1);
    } finally {await e.close();tmp.cleanup();}
  });

  it.each(["running", "completed", "failed"] as const)("recovers an exposed attempt after lost acceptance from an exact %s query",async state=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const plan=[child("a",["doc:a"]),child("b",["doc:a"])];
    let e=await start(tmp.dbPath,plan,now);let closed=false;
    try {
      const root=await e.admit("lost-accept");
      let assignments=await e.assignments();if(!assignments.length)assignments=await e.assignments();
      const a=assignments[0];expect(a).toBeDefined();
      const {taskId,attemptId,inputVersion}=a.packet;
      expect(e.store.getAttempt(attemptId)?.executionHandle).toBeNull();
      await e.close();closed=true;
      e=await start(tmp.dbPath,plan,now);closed=false;
      const query=(await e.sync()).find(msg=>msg.type==="attempt.query" && msg.attemptId===attemptId);
      expect(query?.type).toBe("attempt.query");
      if(!query || query.type!=="attempt.query")throw new Error("missing original query");
      const handle="original:"+attemptId;
      const reply = {type:"attempt.query_response",inReplyTo:query.messageId,queryId:query.queryId,attemptId,
        found:true,querySupported:true,state,executionHandle:handle,inputVersion,
        ...(state==="completed"?{resultMessageId:crypto.randomUUID(),result:{inputVersion,conclusion:"Done",artifacts:[],evidence:[],unresolved:[]}}:{})};
      expect((await e.api("workers/w/messages",{...env(),...reply,inputVersion:2})).body.stage).toBe("rejected");
      expect((await e.api("workers/w/messages",{...env(),...reply})).body.stage).toBe("processed");
      expect(e.store.getAttempt(attemptId)?.executionHandle).toBe(handle);
      expect(e.store.getAttempt(attemptId)?.acceptedInputVersion).toBe(inputVersion);
      expect(e.store.getAttempt(attemptId)?.status).toBe(state.toUpperCase());
      if(state==="running") {
        expect((await e.inspect(root)).childPlans[0].startsUsed).toBe(1);
        expect((await e.assignments()).length).toBe(0);
        expect((await e.complete(a)).body.stage).toBe("processed");
      }
      expect(e.store.listAttemptsByTask(taskId)).toHaveLength(1);
    } finally {if(!closed)await e.close();tmp.cleanup();}
  });

  it("accepts delayed positive acknowledgement of the original unknown attempt, never a mismatched assignment", async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const e=await start(tmp.dbPath,[child("a",["doc:a"]),child("b",["doc:a"])],now);
    try {
      const root=await e.admit("late-accept");
      let assignments=await e.assignments();if(!assignments.length)assignments=await e.assignments();
      const a=assignments[0];expect((await e.accept(a,false)).body.stage).toBe("processed");
      expect(e.store.getAttempt(a.packet.attemptId)?.status).toBe("UNKNOWN");
      expect((await e.accept({...a,messageId:"different-assignment"})).body.stage).toBe("rejected");
      expect((await e.accept(a)).body.stage).toBe("processed");
      expect(e.store.getAttempt(a.packet.attemptId)?.status).toBe("RUNNING");
      expect((await e.inspect(root)).childPlans[0].startsUsed).toBe(1);
      expect((await e.complete(a)).body.stage).toBe("processed");
    } finally {await e.close();tmp.cleanup();}
  });

  it("requeries the original unknown after a not-found answer without creating any new start",async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const plan=[child("a",["doc:a"]),child("b",["doc:a"])];
    let e=await start(tmp.dbPath,plan,now);let closed=false;
    try {
      const root=await e.admit("unknown");
      let assignments=await e.assignments();if(!assignments.length)assignments=await e.assignments();
      const a=assignments[0];
      const first=(await e.sync()).find(msg=>msg.type==="attempt.query" && msg.attemptId===a.packet.attemptId);
      if(!first || first.type!=="attempt.query")throw new Error("missing original query");
      expect((await e.api("workers/w/messages",{...env(),type:"attempt.query_response",inReplyTo:first.messageId,
        queryId:first.queryId,attemptId:first.attemptId,found:false,querySupported:true})).body.stage).toBe("processed");
      expect(e.store.getAttempt(first.attemptId)?.status).toBe("UNKNOWN");
      await e.close();closed=true;
      e=await start(tmp.dbPath,plan,now);closed=false;
      const responses=await e.sync();
      expect(responses.filter(msg=>msg.type==="attempt.assign")).toHaveLength(0);
      const second=responses.find(msg=>msg.type==="attempt.query" && msg.attemptId===first.attemptId);
      if(!second || second.type!=="attempt.query")throw new Error("missing renewed exact query");
      expect(second.queryId).not.toBe(first.queryId);
      expect((await e.api("workers/w/messages",{...env(),type:"attempt.query_response",queryId:second.queryId,
        inReplyTo:second.messageId,attemptId:second.attemptId,found:true,querySupported:true,
        state:"running",executionHandle:"original:"+second.attemptId,inputVersion:a.packet.inputVersion})).body.stage).toBe("processed");
      expect(e.store.getAttempt(second.attemptId)?.status).toBe("RUNNING");
      expect((await e.inspect(root)).childPlans[0].startsUsed).toBe(1);
      expect((await e.complete(a)).body.stage).toBe("processed");
    } finally {if(!closed)await e.close();tmp.cleanup();}
  });

  it("requires exact version and settlement evidence for the authorized operator reconciliation path",async()=>{
    const tmp=createTempDbPath();const now=()=>new Date("2030-01-01T00:00:00Z");
    const e=await start(tmp.dbPath,[child("a",["doc:a"]),child("b",["doc:a"])],now);
    try {
      const root=await e.admit("operator");
      let assignments=await e.assignments();if(!assignments.length)assignments=await e.assignments();
      const a=assignments[0];await e.accept(a,false);
      const path="tasks/"+a.packet.taskId+"/reconcile";
      const req={attemptId:a.packet.attemptId,outcome:"cancelled"};
      expect((await e.api(path,req)).status).toBe(409);
      expect((await e.api(path,{...req,expectedInputVersion:2,detail:"Fixture external cancellation confirmed"})).status).toBe(409);
      expect(e.store.getAttempt(a.packet.attemptId)?.status).toBe("UNKNOWN");
      expect((await e.api(path,{...req,expectedInputVersion:1,detail:"Fixture external cancellation confirmed"})).status).toBe(200);
      expect(e.store.getAttempt(a.packet.attemptId)?.status).toBe("CANCELLED");
      expect((await e.assignments()).map(x=>x.packet.goal)).toEqual(["b"]);
      expect((await e.inspect(root)).childPlans[0].startsUsed).toBe(2);
    } finally {await e.close();tmp.cleanup();}
  });
});
