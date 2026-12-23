import {describe,it,expect} from "vitest";
import {HttpWsServer,PluginRegistry,RouterService,SqliteStore} from "../src/core/index.js";
import {definePlugin,type WorkPlugin} from "../src/sdk/index.js";
import {WorkerClient,type WorkerAdapter,type WorkerExecutionCallbacks} from "../src/worker-sdk/index.js";
import type {CapabilityGrantRequest,TaskPacket,AttemptResultPayload,CapabilityGrant,WorkerToRouterMessage} from "../src/protocol/index.js";
import {createTempDbPath,waitUntil} from "./helpers.js";

const shared="synthetic-worker-token";
const operator="synthetic-operator";
const secret="synthetic-operator-token-distinct-12345678";
const verifier={principalId:"trusted-reviewer",revision:"r1"};
const permission={action:"deploy",resource:"env:test"};
const scope={mode:"read_only",allowedResources:["repo:demo"],allowedActions:["read"],forbiddenActions:["production"]};
const evidence=(kind:string)=>({id:"proof-"+kind,kind,source:"mem:synthetic",excerpt:"synthetic proof"});
const result=(inputVersion:number,phase:string,grantId?:string,revision="sha-approved"):AttemptResultPayload=>({
  inputVersion,conclusion:phase,evidence:phase==="prepare"?[evidence("design")]:[evidence("design"),evidence("receipt")],
  artifacts:[],unresolved:[],...(grantId?{capabilityGrantUses:[{grantId,revision,evidenceIds:["proof-receipt"]}]}:{})
});

async function setup(dbPath:string, opts:{now:()=>Date;currentRevision:()=>string;verify?:(result:AttemptResultPayload)=>Promise<void>;trusted?:boolean;enabled?:boolean;forbid?:boolean;completionGate?:boolean;grouped?:boolean;onPolicy?:(g:CapabilityGrant)=>void}){
  const store=new SqliteStore(dbPath);
  const plugins=new PluginRegistry();
  const plugin:WorkPlugin={
    name:"grant-work",requiresVerification:true,
    matches:e=>e.kind==="grant-test",
    deriveGroupKey:()=>opts.grouped?"grant-group":undefined,
    onEvent:(_ctx,event)=>({action:event.payload.revise?"update_input":"attach_evidence",substantive:true,summary:"Synthetic event"}),
    createInitialPlan:()=>({title:"Prepare",goal:"Design",phase:"prepare",authScope:opts.forbid?{...scope,forbiddenActions:["deploy"]}:scope,
      requiredResources:["repo:demo"],deliverableSpec:{requiredEvidenceKinds:["design"]},context:{},
      approvalGate:opts.completionGate?{key:"completion-only",requiredForActions:["complete_task","reverify_result"],prompt:"Completion approval"}:{key:"phase-approved",requiredForActions:["dispatch_phase"],prompt:"Approve follow-up"}}),
    authorizeCapabilityGrant(ctx,g){
      opts.onPolicy?.(g);
      // This synthetic trusted host owns the decision and current immutable revision;
      // it never reads authority from executor result strings or metadata.
      return g.actorId===operator && g.request.phase==="execute" && g.request.decisionRef==="decision-approved" &&
        g.request.revision===opts.currentRevision() && g.request.permissions.length===1 &&
        g.request.permissions[0].action===permission.action && g.request.permissions[0].resource===permission.resource &&
        g.request.requiredEvidenceKinds.join()==="receipt" &&
        ctx.attempts.some(a=>a.attemptId===g.request.sourceAttemptId && a.status==="COMPLETED");
    },
    async verifyResult(ctx,payload){
      if (ctx.phase==="prepare")return {status:"needs_review",summary:"Preparation finished",reasons:[]};
      await opts.verify?.(payload);
      // Test fixture's trusted evidence store accepts only the known synthetic receipt.
      const valid=payload.evidence.some(e=>e.kind==="receipt" && e.id==="proof-receipt") &&
        payload.capabilityGrantUses?.[0].revision===opts.currentRevision();
      return {status:valid?"verified":"rejected",summary:"Independent receipt check",reasons:[]};
    }
  };
  await plugins.use(definePlugin({name:"grant-plugin",register(ctx){
    ctx.registerWorkPlugin(plugin);
    ctx.registerDecisionPolicy({name:"workflow",decide(ctx){
      if(ctx.trigger.kind==="user_directive" && ctx.trigger.payload?.approvalKey==="replace-gate")
        return {action:"wait_approval",expectedInputVersion:ctx.task.inputVersion,reason:"Replace gate",
          approvalPrompt:{approvalKey:"replacement-key",prompt:"Replacement",requiredForActions:["complete_task"]}};
      if(ctx.task.phase==="prepare" && ctx.trigger.kind==="user_directive" &&
          ctx.trigger.payload?.approvalKey==="phase-approved")
        return {action:"dispatch_phase",expectedInputVersion:ctx.task.inputVersion,reason:"Next phase",nextPhase:{phase:"execute",goal:"Execute approved revision"}};
      return {action:"noop",expectedInputVersion:ctx.task.inputVersion,reason:"Wait"};
    }});
  }}),opts.trusted===false?undefined:{goalPrincipal:verifier});
  const router=new RouterService({store,plugins,allowedWorkers:["worker"],now:opts.now});
  const server=new HttpWsServer({router,port:0,authToken:shared,...(opts.enabled===false?{}:{capabilityGrants:{operatorId:operator,authToken:secret}})});
  const addr=await server.start();
  const call=async(path:string,body?:unknown,token=secret)=>{
    const r=await fetch(addr.url+path,{method:body===undefined?"GET":"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},...(body===undefined?{}:{body:JSON.stringify(body)})});
    return {status:r.status,body:await r.json() as any};
  };
  return {store,router,server,addr,call,async close(){await server.stop();store.close();}};
}
function worker(env:Awaited<ReturnType<typeof setup>>,supports=true){
  const packets:TaskPacket[]=[];
  const callbacks:WorkerExecutionCallbacks[]=[];
  const adapter:WorkerAdapter={
    capabilities:{runtime:"synthetic",resources:["repo:demo"],supportsAppendInput:false,supportsQuery:true,
      supportsCancel:false,supportsResume:false,inputAckGranularity:"received",maxConcurrency:1,...(supports?{supportsCapabilityGrants:true as const}:{})},
    async startAttempt(packet,cb){packets.push(packet);callbacks.push(cb);return {accepted:true,executionHandle:"handle-"+packet.attemptId};},
  };
  return {packets,callbacks,client:new WorkerClient({workerId:"worker",routerUrl:env.addr.url,authToken:shared,adapter,autoReconnect:false})};
}

async function prepared(env:Awaited<ReturnType<typeof setup>>,w:ReturnType<typeof worker>){
  await w.client.connect();
  const {taskId}=await env.router.ingestEvent({source:"synthetic",kind:"grant-test",payload:{}});
  await waitUntil(()=>w.packets.length===1 && env.store.getTask(taskId!)?.status==="RUNNING");
  await w.callbacks[0].deliverResult(result(1,"prepare"));
  await waitUntil(()=>env.store.getTask(taskId!)?.status==="VERIFYING");
  const first=env.store.getAttempt(w.packets[0].attemptId)!;
  expect(first.status).toBe("COMPLETED");
  return {taskId:taskId!,first,req:{grantId:"grant-1",sourceAttemptId:first.attemptId,inputVersion:1,phase:"execute",
    permissions:[permission],revision:"sha-approved",expiresAt:new Date(Date.now()+60000).toISOString(),reason:"approved test deployment",
    decisionRef:"decision-approved",requiredEvidenceKinds:["receipt"]} satisfies CapabilityGrantRequest};
}
const root=(taskId:string)=>"/api/v1/capability-grants/tasks/"+taskId;
const fixed=()=>new Date();
const revision=()=>"sha-approved";
const approve=(env:Awaited<ReturnType<typeof setup>>,taskId:string)=>env.router.approveTask(taskId,{approvalKey:"phase-approved"});
const check=(p:TaskPacket)=>({attemptId:p.attemptId,workerId:"worker",inputVersion:p.inputVersion,
  executionHandle:"handle-"+p.attemptId,permission,revision:"sha-approved"});

describe("bounded capability grants",()=>{
  it("issues once on the existing task, maintains original gate/scope/history, exposes exact next attempt and verifies evidence",async()=>{
    const tmp=createTempDbPath();
    const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});
    const w=worker(env);
    try{
      const {taskId,first,req}=await prepared(env,w);
      const p=root(taskId);
      expect((await env.call(p,req,shared)).status).toBe(401);
      expect((await env.call(p,{...req,actorId:operator})).status).toBe(400);
      expect((await env.call(p,{...req,revision:"worker-asserted"})).status).toBe(409);
      expect((await env.call(p,{...req,permissions:[{action:"deploy",resource:"env:prod"}]})).status).toBe(409);
      const grant=await env.call(p,req);
      expect(grant.status).toBe(200);
      expect((await env.call(p,req)).body).toEqual(grant.body);
      expect((await env.call(p,{...req,reason:"changed"})).status).toBe(409);
      const before=await env.call("/api/v1/tasks/"+taskId,undefined,shared);
      expect(before.body.capabilityGrants[0].state).toBe("staged");
      expect(JSON.parse(before.body.task.authScopeJson)).toEqual(scope);
      expect(w.packets.length).toBe(1);
      expect(env.store.getTask(taskId)?.approvalGateJson).not.toBeNull();
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      const packet=w.packets[1];
      expect(packet.taskId).toBe(taskId);expect(packet.inputVersion).toBe(1);expect(packet.phase).toBe("execute");
      expect(packet.authScope).toEqual(scope);expect(packet.capabilityGrants).toEqual([grant.body]);
      expect(env.store.getAttempt(first.attemptId)).toEqual(first);
      const read=await env.call(p+"/grant-1");
      expect(read.body.binding.attemptId).toBe(packet.attemptId);
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(true);
      expect((await env.call(p+"/grant-1/check",{...check(packet),revision:"wrong"})).body.allowed).toBe(false);
      expect((await env.call(p+"/grant-1/check",{...check(packet),permission:{action:"deploy",resource:"env:prod"}})).body.allowed).toBe(false);
      await w.callbacks[1].deliverResult(result(1,"execute","grant-1"));
      await waitUntil(()=>env.store.getTask(taskId)?.status==="COMPLETED");
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(false);
      expect((await env.call(p,req)).body).toEqual(grant.body);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("revocation during asynchronous independent verification prevents acceptance, replay/restart preserves original receipt",async()=>{
    const tmp=createTempDbPath();
    let begin!:()=>void,done!:()=>void;
    const begun=new Promise<void>(r=>begin=r),blocked=new Promise<void>(r=>done=r);
    let env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision,verify:async()=>{begin();await blocked;}});
    let w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);
      const request={...req,attemptId:"att_explicit_grant"};
      const p=root(taskId),grant=await env.call(p,request);
      expect(grant.status).toBe(200);
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      const packet=w.packets[1];expect(packet.attemptId).toBe(request.attemptId);
      const deliver=w.callbacks[1].deliverResult(result(1,"execute","grant-1"));
      await begun;
      const revoke={reason:"operator revoked",decisionRef:"decision-revoked"};
      const rev=await env.call(p+"/grant-1/revoke",revoke);expect(rev.status).toBe(200);
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(false);
      done();await deliver;
      await waitUntil(()=>env.store.getTask(taskId)?.status==="VERIFYING" && env.store.getAttempt(packet.attemptId)?.resultJson!==null);
      expect(JSON.parse(env.store.getAttempt(packet.attemptId)!.verificationJson!).status).toBe("needs_review");
      expect(()=>env.router.retryTask(taskId,{reason:"unsafe retry"})).toThrow();
      await expect(env.router.reverifyAttempt(taskId,{attemptId:packet.attemptId,expectedInputVersion:1})).rejects.toThrow();
      await w.client.stop();await env.close();
      env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});w=worker(env);
      expect((await env.call(p+"/grant-1")).body.revocation).toEqual(rev.body);
      expect((await env.call(p+"/grant-1/revoke",revoke)).body).toEqual(rev.body);
      expect((await env.call(p+"/grant-1/revoke",{...revoke,reason:"changed"})).status).toBe(409);
      expect((await env.call(p,request)).body).toEqual(grant.body);
      await w.client.connect();env.router.schedulePendingTasks();await env.router.tickSupervisor();
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
      expect(w.packets).toHaveLength(0);
    }finally{done();await w.client.stop();await env.close();tmp.cleanup();}
  });

  for(const failure of ["expired","revision_changed","missing_evidence","wrong_revision"] as const){
    it("rejects "+failure+" before granted acceptance",async()=>{
      const tmp=createTempDbPath();
      let time=Date.now(),current="sha-approved";
      const env=await setup(tmp.dbPath,{now:()=>new Date(time),currentRevision:()=>current});
      const w=worker(env);
      try{
        const {taskId,req}=await prepared(env,w);
        const p=root(taskId);
        expect((await env.call(p,{...req,expiresAt:new Date(time+120000).toISOString()})).status).toBe(200);
        await approve(env,taskId);
        await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
        if(failure==="expired")time+=130000;
        if(failure==="revision_changed")current="sha-changed";
        const output=result(1,"execute","grant-1",failure==="wrong_revision"?"sha-other":"sha-approved");
        if(failure==="missing_evidence")output.evidence=output.evidence.filter(e=>e.kind!=="receipt");
        await w.callbacks[1].deliverResult(output);
        await waitUntil(()=>env.store.getTask(taskId)?.status==="VERIFYING" && env.store.listAttemptsByTask(taskId)[1]?.resultJson!==null);
        expect(JSON.parse(env.store.listAttemptsByTask(taskId)[1].verificationJson!).status).toBe("needs_review");
        expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(false);
        expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
      }finally{await w.client.stop();await env.close();tmp.cleanup();}
    });
  }

  for(const scenario of ["no_policy","explicit_forbidden","disabled"] as const){
    it("rejects issuance when "+scenario,async()=>{
      const tmp=createTempDbPath();
      const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision,trusted:scenario!=="no_policy",enabled:scenario!=="disabled",forbid:scenario==="explicit_forbidden"});
      const w=worker(env);
      try{
        const {taskId,req}=await prepared(env,w);
        expect((await env.call(root(taskId),req)).status).toBe(scenario==="disabled"?404:409);
        expect(env.store.capabilityGrants!.list(taskId)).toHaveLength(0);
      }finally{await w.client.stop();await env.close();tmp.cleanup();}
    });
  }
  it("fails closed on revoked queued reservation before actual WS egress; never starts an ungranted replacement",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      expect((await env.call(p,req)).status).toBe(200);
      env.router.setTransport(null); // reserve but do not expose assignment
      await approve(env,taskId);
      const att=env.store.listAttemptsByTask(taskId)[1];
      expect(att.status).toBe("DISPATCHING");expect(env.store.getChildDispatchExposure(att.attemptId)).toBe(false);
      const assign=JSON.parse(env.store.listPendingOutboundMessages("worker").find(m=>m.attemptId===att.attemptId && m.msgType==="attempt.assign")!.payloadJson);
      expect((await env.call(p+"/grant-1/revoke",{reason:"withdraw",decisionRef:"withdraw"})).status).toBe(200);
      expect(env.server.sendToWorker("worker",assign)).toBe(false);
      env.router.schedulePendingTasks();
      expect(env.store.getAttempt(att.attemptId)?.status).toBe("CANCELLED");
      expect(env.store.getChildDispatchExposure(att.attemptId)).toBe(false);
      expect(w.packets).toHaveLength(1);expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("never repeats a possibly exposed grant assignment, even if delivery was uncertain",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      expect((await env.call(p,req)).status).toBe(200);
      let sent:any;
      env.router.setTransport({send(_worker,msg){if(msg.type==="attempt.assign")sent=msg;return false;}});
      await approve(env,taskId);
      const att=env.store.listAttemptsByTask(taskId)[1];
      expect(sent?.packet.attemptId).toBe(att.attemptId);
      expect(env.store.getChildDispatchExposure(att.attemptId)).toBe(true);
      expect(env.server.sendToWorker("worker",sent)).toBe(false);
      expect(w.packets).toHaveLength(1);
      env.router.schedulePendingTasks();expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("requires explicit Worker opt-in and never silently strips a grant",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});const w=worker(env,false);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      expect((await env.call(p,req)).status).toBe(200);
      await approve(env,taskId);
      expect(env.store.getTask(taskId)?.status).toBe("OPEN");env.router.schedulePendingTasks();
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);expect(w.packets).toHaveLength(1);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("cannot erase an unapproved completion/reverify gate by dispatching a grant-bearing phase",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision,completionGate:true});const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      expect((await env.call(p,req)).status).toBe(200);
      await approve(env,taskId);env.router.schedulePendingTasks();
      expect(env.store.getTask(taskId)?.phase).toBe("prepare");
      expect(JSON.parse(env.store.getTask(taskId)!.approvalGateJson!).key).toBe("completion-only");
      expect(w.packets).toHaveLength(1);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("pins a cleared approval key, permanently fences key-only revoke even after reapproval, and denies result",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      const grant=await env.call(p,req);expect(grant.body.approvalKeys).toEqual(["phase-approved"]);
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      expect(env.store.getTask(taskId)?.approvalGateJson).toBeNull();
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(true);
      env.router.revokePermission(taskId,{approvalKeys:["phase-approved"],reason:"withdraw"});
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(false);
      await approve(env,taskId);
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(false);
      expect((await env.call(p+"/grant-1")).body.invalidation.kind).toBe("task_permission_revoked");
      expect((await env.call(p,req)).body).toEqual(grant.body);
      await w.callbacks[1].deliverResult(result(1,"execute","grant-1"));
      await waitUntil(()=>env.store.getTask(taskId)?.status==="VERIFYING" && env.store.getAttempt(w.packets[1].attemptId)?.resultJson!==null);
      expect(JSON.parse(env.store.getAttempt(w.packets[1].attemptId)!.verificationJson!).status).toBe("needs_review");
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("checks expiry again after each trusted callback and all grants at the final broker boundary",async()=>{
    const tmp=createTempDbPath();let time=Date.now(),jump=false;
    const env=await setup(tmp.dbPath,{now:()=>new Date(time),currentRevision:revision,onPolicy:g=>{if(jump && g.request.grantId==="grant-2")time+=130000;}});
    const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      const before=await env.call(p,{...req,expiresAt:new Date(time+120000).toISOString()});expect(before.status).toBe(200);
      const second={...req,grantId:"grant-2",expiresAt:new Date(time+600000).toISOString()};
      expect((await env.call(p,second)).status).toBe(200);
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      expect(w.packets[1].capabilityGrants).toHaveLength(2);
      jump=true;
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(false);
      jump=false;
      time-=130000; // wall rollback does not revive an observed expiry
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(false);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("rejects issuance if synchronous trusted policy runs past expiry",async()=>{
    const tmp=createTempDbPath();let time=Date.now(),jump=false;
    const env=await setup(tmp.dbPath,{now:()=>new Date(time),currentRevision:revision,onPolicy:()=>{if(jump)time+=130000;}});
    const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);jump=true;
      expect((await env.call(root(taskId),{...req,expiresAt:new Date(time+120000).toISOString()})).status).toBe(409);
      expect(env.store.capabilityGrants!.list(taskId)).toHaveLength(0);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("pins the original nonempty accepted handle, rejects wrong accept/heartbeat/query, and reconciles only exact execution",async()=>{
    const tmp=createTempDbPath();const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision});const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);expect((await env.call(p,req)).status).toBe(200);
      let sent:any;env.router.setTransport({send(_worker,msg){if(msg.type==="attempt.assign")sent=msg;return false;}});
      await approve(env,taskId);
      const att=env.store.listAttemptsByTask(taskId)[1];const packet=sent.packet as TaskPacket;
      expect(env.store.getChildDispatchExposure(att.attemptId)).toBe(true);
      const caps={runtime:"synthetic",resources:["repo:demo"],supportsAppendInput:false,supportsQuery:true,supportsCancel:false,supportsResume:false,inputAckGranularity:"received" as const,maxConcurrency:1,supportsCapabilityGrants:true as const};
      let token={};env.router.attachConnection("worker",token);
      env.router.markConnectionRegistered("worker",token,caps);
      let n=0;const send=async(msg:any)=>env.router.handleWorkerMessage("worker",{messageId:"adv-"+(++n),timestamp:new Date().toISOString(),...msg} as WorkerToRouterMessage,token) as Promise<any>;
      const accept={type:"attempt.accept",taskId,attemptId:att.attemptId,inReplyTo:sent.messageId,accepted:true,executionHandle:"handle-"+att.attemptId};
      expect((await send({...accept,inReplyTo:"wrong"})).stage).toBe("rejected");
      expect((await send({...accept,taskId:"other"})).stage).toBe("rejected");
      expect((await send({...accept,executionHandle:""})).stage).toBe("rejected");
      expect(env.store.getAttempt(att.attemptId)?.executionHandle).toBeNull();
      expect((await send(accept)).stage).toBe("processed");
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(true);
      expect((await send({type:"attempt.status",kind:"heartbeat",taskId,attemptId:att.attemptId,executionHandle:"forged"})).stage).toBe("rejected");
      expect(env.store.getAttempt(att.attemptId)?.executionHandle).toBe(accept.executionHandle);
      token={};env.router.attachConnection("worker",token);
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(false);
      const registered=await env.router.registerWorker({type:"worker.register",workerId:"worker",messageId:"reg-new",timestamp:new Date().toISOString(),
        capabilities:caps,activeExecutions:[{attemptId:att.attemptId,executionHandle:"forged",state:"running",inputVersion:1}]});
      env.router.markConnectionRegistered("worker",token,caps);
      expect(env.store.getAttempt(att.attemptId)?.executionHandle).toBe(accept.executionHandle);
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(false);
      const query=registered.outboundToPush.find(m=>m.type==="attempt.query")! as any;
      expect(query.executionHandle).toBe(accept.executionHandle);
      const queryResponse={type:"attempt.query_response",attemptId:att.attemptId,inReplyTo:query.messageId,queryId:query.queryId,found:true,querySupported:true,state:"running",inputVersion:1};
      expect((await send({...queryResponse,executionHandle:"forged"})).stage).toBe("rejected");
      expect((await send({...queryResponse,executionHandle:accept.executionHandle})).stage).toBe("processed");
      expect((await env.call(p+"/grant-1/check",check(packet))).body.allowed).toBe(true);
      expect(env.store.getAttempt(att.attemptId)?.executionHandle).toBe(accept.executionHandle);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("rejects replacing a staged gate and untrusted grouped event input mutation before and after handoff",async()=>{
    const tmp=createTempDbPath();
    const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision,grouped:true});
    const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);const p=root(taskId);
      expect((await env.call(p,req)).status).toBe(200);
      await env.router.approveTask(taskId,{approvalKey:"replace-gate"});
      expect(JSON.parse(env.store.getTask(taskId)!.approvalGateJson!).key).toBe("phase-approved");
      expect(env.store.listDecisionsByTask(taskId).some(d=>d.proposedAction==="wait_approval" && d.status==="rejected")).toBe(true);
      await env.router.ingestEvent({source:"synthetic",kind:"grant-test",payload:{revise:true}});
      expect(env.store.getTask(taskId)?.inputVersion).toBe(1);
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      await env.router.ingestEvent({source:"synthetic",kind:"grant-test",payload:{revise:true}});
      expect(env.store.getTask(taskId)?.inputVersion).toBe(1);
      expect(env.store.getAttempt(w.packets[1].attemptId)?.dispatchedInputVersion).toBe(1);
      expect((await env.call(p+"/grant-1/check",check(w.packets[1]))).body.allowed).toBe(true);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
    }finally{await w.client.stop();await env.close();tmp.cleanup();}
  });

  it("does not commit a verifier decision over stale aggregate progress/evidence and checkpoint snapshot",async()=>{
    const tmp=createTempDbPath();
    let begin!:()=>void,done!:()=>void;
    const begun=new Promise<void>(r=>begin=r),blocked=new Promise<void>(r=>done=r);
    const env=await setup(tmp.dbPath,{now:fixed,currentRevision:revision,verify:async()=>{begin();await blocked;}});
    const w=worker(env);
    try{
      const {taskId,req}=await prepared(env,w);expect((await env.call(root(taskId),req)).status).toBe(200);
      await approve(env,taskId);
      await waitUntil(()=>w.packets.length===2 && env.store.getTask(taskId)?.status==="RUNNING");
      const att=w.packets[1].attemptId;
      const deliver=w.callbacks[1].deliverResult(result(1,"execute","grant-1"));await begun;
      await w.callbacks[1].reportProgress({checkpointId:"new-checkpoint",evidence:[evidence("late")]});
      await waitUntil(()=>env.store.getAttempt(att)?.lastCheckpointId==="new-checkpoint");
      done();await deliver;
      await waitUntil(()=>env.store.getTask(taskId)?.status==="VERIFYING" && env.store.getAttempt(att)?.resultJson!==null);
      expect(JSON.parse(env.store.getAttempt(att)!.verificationJson!).status).toBe("needs_review");
      expect(JSON.parse(env.store.getAttempt(att)!.verificationJson!).reasons).toContain("capability_grant_snapshot_changed");
    }finally{done();await w.client.stop();await env.close();tmp.cleanup();}
  });

});
