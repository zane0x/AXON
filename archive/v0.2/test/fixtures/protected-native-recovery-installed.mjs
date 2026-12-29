// Run from a fresh production-only consumer with the locally packed AXON.
// Synthetic repository/evidence and administrative identities only.
import assert from "node:assert/strict";
import fs from "node:fs";
import crypto from "node:crypto";
import {spawn} from "node:child_process";
import {WorkerClient,submitNativeOutput} from "axon/worker-sdk";
const workerToken="synthetic-worker-token", operatorToken="synthetic-native-recovery-token-123456";
const verifier="./fixture-verifier.mjs",owner="./fixture-owner.mjs",principals="./fixture-principals.json";
const bytes=Buffer.from("synthetic immutable native output");
const sha=crypto.createHash("sha256").update(bytes).digest("hex");
fs.writeFileSync(verifier,`
import {definePlugin} from "axon/sdk";
export default definePlugin({name:"protected-native-fixture",register(ctx){
 ctx.registerWorkPlugin({
  name:"protected-native-work",matches:e=>e.kind==="protected-native",deriveGroupKey:()=>undefined,
  createInitialPlan:()=>({title:"Synthetic root",goal:"Review synthetic output",phase:"inspect",
    authScope:{mode:"read_only",allowedResources:["repo:fixture"],allowedActions:["read"],forbiddenActions:["write"]},
    requiredResources:["repo:fixture"],deliverableSpec:{requiredEvidenceKinds:["proof"]},context:{},
    reworkPolicy:{affinity:"same_worker",maxReworks:0},
    continuation:{executor:"fixture-owner",maxCalls:0,decideBefore:new Date(Date.now()+120000).toISOString()},
    goalOwner:{executor:"fixture-owner",principalId:"fixture-owner-id",reviewBefore:new Date(Date.now()+90000).toISOString(),deferredVerification:true}}),
  readNativeResult:binding=>({binding,outcome:"native_unresolved",originalBytes:Buffer.from("synthetic immutable native output"),
    result:{conclusion:"Independent synthetic normalization",evidence:[{id:"fixture-proof",kind:"proof",source:"immutable-fixture",excerpt:"Synthetic independent review"}]}}),
  verifyResult(_ctx,result){return {status:result.evidence.some(e=>e.id==="fixture-proof")?"verified":"needs_review",summary:"Synthetic review",reasons:[]};}
 });
}});
`);
fs.writeFileSync(owner,`import {definePlugin} from "axon/sdk";
export default definePlugin({name:"protected-native-owner-module",register(ctx){
 ctx.registerContinuationExecutor({name:"fixture-owner",decide(input){return {action:"wait",expectedInputVersion:input.inputVersion,reason:"No new work"};}});
}});
`);
fs.writeFileSync(principals,JSON.stringify([[verifier,"fixture-independent-verifier","r1"],[owner,"fixture-owner-id","r1"]]));
let child,client,url;
const wait=async(fn)=>{const deadline=Date.now()+12000;while(Date.now()<deadline){const v=await fn();if(v)return v;await new Promise(r=>setTimeout(r,25));}throw new Error("Fixture timed out");};
const stop=async()=>{if(client){await client.stop();client=undefined;}if(child){if(child.exitCode===null){child.kill("SIGTERM");await new Promise(r=>child.once("exit",r));}child=undefined;}};
const boot=async()=>{
 child=spawn("./node_modules/.bin/axon",["router","start","--port","0","--db","./protected-native-fixture.db","--allow-worker","fixture-worker","--token",workerToken,
  "--plugin",verifier,"--plugin",owner,"--plugin-principals",principals],
  {env:{...process.env,AXON_RECOVERY_OPERATOR_ID:"fixture-operator",AXON_RECOVERY_OPERATOR_TOKEN:operatorToken},stdio:["ignore","pipe","pipe"]});
 let stdout="",stderr="";child.stdout.on("data",d=>stdout+=d);child.stderr.on("data",d=>stderr+=d);
 const line=await wait(()=>{if(child.exitCode!==null)throw new Error(stderr);return stdout.split("\n").find(l=>l.includes("router_started"));});
 url=JSON.parse(line).url;
};
const request=async(path,body,auth=operatorToken)=>{
 const r=await fetch(url+"/api/v1/"+path,{method:body===undefined?"GET":"POST",headers:{Authorization:"Bearer "+auth,"Content-Type":"application/json"},...(body===undefined?{}:{body:JSON.stringify(body)})});
 return {status:r.status,body:await r.json()};
};
const inspect=async(id)=>(await request("tasks/"+id,undefined,workerToken)).body;
try{
 await boot();
 let packet,callbacks,starts=0;
 client=new WorkerClient({workerId:"fixture-worker",routerUrl:url,authToken:workerToken,autoReconnect:false,adapter:{
   capabilities:{runtime:"fixture",resources:["repo:fixture"],supportsAppendInput:false,supportsQuery:true,supportsCancel:false,supportsResume:false,inputAckGranularity:"received",maxConcurrency:1,supportsProtectedNativeResultRecovery:true},
   async startAttempt(p,c){starts++;packet=p;callbacks=c;return {accepted:true,executionHandle:"fixture-handle:"+p.attemptId};}
 }});
 await client.connect();
 const created=await request("events",{kind:"protected-native",source:"fixture",payload:{}},workerToken);
 assert.equal(created.status,201);const id=created.body.taskId;
 await wait(async()=>packet && (await inspect(id)).task.status==="RUNNING");
 assert.match(packet.nativeResultProtectionSha256,/^[a-f0-9]{64}$/);
 const outcome=await submitNativeOutput(callbacks,{extractCandidates:()=>[{conclusion:"one"},{conclusion:"two"}],retainOriginal:()=>"opaque-fixture-original"},
   {outcome:"completed",externalJobId:"fixture-handle:"+packet.attemptId,operation:"fixture"},bytes);
 assert.equal(outcome.kind,"unresolved");
 await wait(()=>client.getNativeResultDelivery(packet.attemptId)==="recorded");
 const path="recovery/tasks/"+id+"/attempts/"+packet.attemptId;
 const pending=await inspect(id);assert.equal(pending.task.status,"VERIFYING");assert.equal(pending.attempts.length,1);
 assert.equal(pending.attempts[0].resultJson,null);
 const verify={requestId:"fixture-review",expectedInputVersion:packet.inputVersion,reason:"Resolve original immutable output"};
 assert.equal((await request(path+"/verify",verify,workerToken)).status,401);
 const review=await request(path+"/verify",verify);assert.equal(review.body.status,"verified");
 assert.equal((await inspect(id)).task.status,"VERIFYING");
 await stop();await boot();
 assert.equal((await request(path)).body.status,"verified");
 assert.deepEqual((await request(path+"/verify",verify)).body,review.body);
 const adopt={...verify,reason:"Apply independently verified evidence",verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256};
 const adopted=await request(path+"/adopt",adopt);assert.equal(adopted.body.status,"adopted");
 assert.deepEqual((await request(path+"/adopt",adopt)).body,adopted.body);
 const done=await inspect(id);assert.equal(done.task.status,"COMPLETED");assert.equal(done.attempts.length,1);
 assert.equal(JSON.parse(done.attempts[0].verificationJson).status,"verified");
 assert.equal(JSON.parse(done.attempts[0].resultJson).conclusion,"Independent synthetic normalization");
 assert.equal(starts,1);
 console.log("Installed protected native recovery, independent evidence, exact replay and Router restart: PASS");
}finally{await stop();}
