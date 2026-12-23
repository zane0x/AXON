// Copy into a production-only installed consumer and run with plain Node.
// Uses only public SDKs and the installed CLI, a temp local SQLite database,
// and an independently constructed synthetic resource decision.
import assert from "node:assert/strict";
import fs from "node:fs";
import {spawn} from "node:child_process";
import {WorkerClient} from "axon/worker-sdk";
import {CapabilityGrantRequestSchema} from "axon/protocol";

const actor="fixture-operator";
const secret="synthetic-protected-operator-token-123456";
const token="synthetic-worker-token";
const pluginPath="./grant-fixture-plugin.mjs";
const principalPath="./grant-fixture-principals.json";
fs.writeFileSync(pluginPath,`
import {definePlugin} from "axon/sdk";
export default definePlugin({name:"grant-fixture",register(ctx){
  ctx.registerWorkPlugin({
    name:"grant-work",requiresVerification:true,matches:e=>e.kind==="grant-fixture",deriveGroupKey:()=>undefined,
    createInitialPlan:()=>({title:"Prepare",goal:"Prepare revision",phase:"prepare",authScope:{mode:"read_only",allowedResources:["repo:fixture"],allowedActions:["read"],forbiddenActions:["production"]},
      requiredResources:["repo:fixture"],deliverableSpec:{requiredEvidenceKinds:["design"]},context:{},
      approvalGate:{key:"phase-approved",requiredForActions:["dispatch_phase"],prompt:"Approve follow-up"}}),
    authorizeCapabilityGrant(ctx,g){return g.actorId==="fixture-operator" && g.request.phase==="execute" &&
      g.request.revision==="immutable-fixture-sha" && g.request.decisionRef==="fixture-decision" &&
      g.request.permissions.length===1 && g.request.permissions[0].action==="write" && g.request.permissions[0].resource==="env:test" &&
      g.request.requiredEvidenceKinds.join()==="receipt" && ctx.attempts.some(a=>a.attemptId===g.request.sourceAttemptId && a.status==="COMPLETED");},
    verifyResult(ctx,r){ if(ctx.phase==="prepare")return {status:"needs_review",summary:"Ready for authorization",reasons:[]};
      const g=ctx.capabilityGrants?.[0],binding=ctx.capabilityGrantBindings?.[0];
      const valid=g?.request.revision==="immutable-fixture-sha" && binding?.attemptId===ctx.attempts.at(-1)?.attemptId &&
        r.capabilityGrantUses?.[0]?.revision==="immutable-fixture-sha" && r.evidence.some(e=>e.id==="receipt-fixture" && e.kind==="receipt" && e.source==="proof:fixture-receipt");
      return {status:valid?"verified":"rejected",summary:"Synthetic independent receipt review",reasons:[]};}
  });
  ctx.registerDecisionPolicy({name:"grant-workflow",decide(ctx){
    return ctx.task.phase==="prepare" && ctx.trigger.kind==="user_directive" && ctx.trigger.payload?.approvalKey==="phase-approved" ?
      {action:"dispatch_phase",expectedInputVersion:ctx.task.inputVersion,reason:"Approved follow-up",nextPhase:{phase:"execute",goal:"Execute exact revision"}} :
      {action:"noop",expectedInputVersion:ctx.task.inputVersion,reason:"Wait"};
  }});
}});
`);
fs.writeFileSync(principalPath,JSON.stringify([[pluginPath,"fixture-reviewer","r1"]]));
let child,client,url;
const wait=async(fn)=>{
  const deadline=Date.now()+10000;
  while(Date.now()<deadline){const value=await fn();if(value)return value;await new Promise(r=>setTimeout(r,25));}
  throw new Error("fixture timed out");
};
const stop=async()=>{if(client){await client.stop();client=undefined;}if(child){if(child.exitCode===null){child.kill("SIGTERM");await new Promise(r=>child.once("exit",r));}child=undefined;}};
const boot=async()=>{
  const env={...process.env,AXON_CAPABILITY_GRANT_OPERATOR_ID:actor,AXON_CAPABILITY_GRANT_OPERATOR_TOKEN:secret};
  child=spawn("./node_modules/.bin/axon",["router","start","--port","0","--db","./grant-fixture.db","--allow-worker","worker-fixture","--token",token,
    "--plugin",pluginPath,"--plugin-principals",principalPath],{env,stdio:["ignore","pipe","pipe"]});
  let stdout="",stderr="";
  child.stdout.on("data",d=>stdout+=d.toString());child.stderr.on("data",d=>stderr+=d.toString());
  const started=await wait(()=>{if(child.exitCode!==null)throw new Error(stderr);return stdout.split("\n").find(l=>l.includes("router_started"));});
  url=JSON.parse(started).url;
};
const request=async(path,body,auth=secret)=>{
  const r=await fetch(url+path,{method:body===undefined?"GET":"POST",headers:{Authorization:"Bearer "+auth,"Content-Type":"application/json"},...(body===undefined?{}:{body:JSON.stringify(body)})});
  return {status:r.status,body:await r.json()};
};
const task=async(id)=>(await request("/api/v1/tasks/"+id,undefined,token)).body;
try{
 await boot();
 const packets=[],callbacks=[];
 client=new WorkerClient({workerId:"worker-fixture",routerUrl:url,authToken:token,autoReconnect:false,adapter:{
  capabilities:{runtime:"fixture",resources:["repo:fixture"],supportsAppendInput:false,supportsCancel:false,supportsQuery:true,supportsResume:false,inputAckGranularity:"received",maxConcurrency:1,supportsCapabilityGrants:true},
  async startAttempt(packet,cb){packets.push(packet);callbacks.push(cb);return {accepted:true,executionHandle:"handle-"+packet.attemptId};}
 }});
 await client.connect();
 const created=await request("/api/v1/events",{source:"fixture",kind:"grant-fixture",payload:{}},token);
 assert.equal(created.status,201);const id=created.body.taskId;
 await wait(async()=>packets.length===1 && (await task(id)).task.status==="RUNNING");
 await callbacks[0].deliverResult({inputVersion:1,conclusion:"Preparation",evidence:[{id:"design",kind:"design",source:"proof:fixture-design",excerpt:"Synthetic"}],artifacts:[],unresolved:[]});
 await wait(async()=>(await task(id)).task.status==="VERIFYING");
 const first=(await task(id)).attempts[0];
 const grantPath="/api/v1/capability-grants/tasks/"+id;
 const submission=CapabilityGrantRequestSchema.parse({grantId:"fixture-grant",inputVersion:1,phase:"execute",sourceAttemptId:first.attemptId,attemptId:"att_fixture_bound",
  permissions:[{action:"write",resource:"env:test"}],revision:"immutable-fixture-sha",expiresAt:new Date(Date.now()+60000).toISOString(),
  reason:"Approved fixture",decisionRef:"fixture-decision",requiredEvidenceKinds:["receipt"]});
 assert.equal((await request(grantPath,submission,token)).status,401);
 const issue=await request(grantPath,submission);assert.equal(issue.status,200);
 assert.deepEqual((await request(grantPath,submission)).body,issue.body);
 assert.equal((await request(grantPath,{...submission,reason:"conflict"})).status,409);
 assert.equal((await request("/api/v1/tasks/"+id+"/approve",{approvalKey:"phase-approved"},token)).status,200);
 await wait(async()=>packets.length===2 && (await task(id)).task.status==="RUNNING");
 const packet=packets[1];assert.equal(packet.attemptId,submission.attemptId);assert.equal(packet.taskId,id);
 assert.deepEqual(packet.authScope,packets[0].authScope);assert.deepEqual(packet.capabilityGrants,[issue.body]);
 const check={attemptId:packet.attemptId,inputVersion:1,workerId:"worker-fixture",executionHandle:"handle-"+packet.attemptId,permission:submission.permissions[0],revision:submission.revision};
 assert.equal((await request(grantPath+"/fixture-grant/check",check)).body.allowed,true);
 assert.equal((await request(grantPath+"/fixture-grant/check",{...check,revision:"wrong"})).body.allowed,false);
 await callbacks[1].deliverResult({inputVersion:1,conclusion:"Execute",artifacts:[],unresolved:[],
  evidence:[{id:"design",kind:"design",source:"proof:fixture-design",excerpt:"Synthetic"},{id:"receipt-fixture",kind:"receipt",source:"proof:fixture-receipt",excerpt:"Synthetic independent fixture"}],
  capabilityGrantUses:[{grantId:"fixture-grant",revision:submission.revision,evidenceIds:["receipt-fixture"]}]});
 await wait(async()=>(await task(id)).task.status==="COMPLETED");
 assert.deepEqual((await task(id)).attempts[0],first);assert.equal((await task(id)).attempts.length,2);
 await stop();await boot();
 assert.deepEqual((await request(grantPath,submission)).body,issue.body);
 const read=await request(grantPath+"/fixture-grant");assert.equal(read.body.binding.attemptId,packet.attemptId);
 const revoke=await request(grantPath+"/fixture-grant/revoke",{reason:"Retire fixture",decisionRef:"retired"});assert.equal(revoke.status,200);
 assert.equal((await request(grantPath+"/fixture-grant/check",check)).body.allowed,false);
 assert.equal((await task(id)).task.status,"COMPLETED");assert.equal((await task(id)).attempts.length,2);
 assert.deepEqual((await request(grantPath,submission)).body,issue.body);
 console.log("Installed capability grant CLI/SDK lifecycle, receipt replay and restart: PASS");
}finally{await stop();}
