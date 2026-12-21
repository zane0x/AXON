import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore, submitVerifiedConversationInput, type ScopedGoalInput, type ScopedGoalInputPolicy } from "../src/core/index.js";
import { ReadOnlyConversationHost, SqliteConversationJournal } from "../src/sdk/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import type { AttemptAssignMessage, AttemptAppendInputMessage, RouterToWorkerMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { createTempDbPath } from "./helpers.js";

const envelope = () => ({messageId:crypto.randomUUID(),timestamp:new Date().toISOString()});
const caps = {runtime:"fixture",resources:[],supportsAppendInput:true,supportsQuery:false,supportsCancel:true,supportsResume:false,
  inputAckGranularity:"received",maxConcurrency:10};
const baseInput = {actorId:"owner",conversationId:"chat",workerId:"worker",expectedVersion:1,expiresAt:new Date(Date.now()+120_000).toISOString()};

async function start(dbPath: string, authorize: ScopedGoalInputPolicy["authorize"]) {
  const store = new SqliteStore(dbPath), plugins = new PluginRegistry();
  await plugins.use(panicPlugin);
  const router = new RouterService({store,plugins,allowedWorkers:["worker","other"],scopedGoalInput:{authorize}});
  const server = new HttpWsServer({router,host:"127.0.0.1",port:0,authToken:"local-test"});
  const addr = await server.start();
  const request = async (route:string,body:object) => {
    const response = await fetch(addr.url+"/api/v1/"+route,{method:"POST",
      headers:{authorization:"Bearer local-test","content-type":"application/json"},body:JSON.stringify(body)});
    expect(response.ok).toBe(true);
    return response.json();
  };
  const sync = async (enabled=true) => await request("workers/worker/sync",{capabilities:{...caps,supportsAppendInput:enabled}}) as WorkerSyncResponse;
  const send = (body:object,worker="worker") => request(`workers/${worker}/messages`,{...envelope(),...body});
  const admit = async (label:string,enabled=true) => {
    await sync(enabled);
    const out = await request("events",{source:"alertmanager",kind:"panic_alert",
      payload:{service:label,panicType:"fixture",topFrame:"fixture.go:1",requiredResources:[]}});
    const msg = (await sync(enabled)).pendingMessages.find((candidate):candidate is AttemptAssignMessage=>
      candidate.type==="attempt.assign"&&candidate.packet.taskId===out.taskId)!;
    expect(msg).toBeDefined();
    const {taskId,attemptId}=msg.packet, executionHandle="fixture-"+label;
    await send({type:"attempt.accept",taskId,attemptId,inReplyTo:msg.messageId,accepted:true,executionHandle});
    return {taskId,attemptId,executionHandle};
  };
  const question = async (target: {taskId:string;attemptId:string},kind="clarification") => {
    const id = crypto.randomUUID();
    await send({type:"attempt.request_input",taskId:target.taskId,attemptId:target.attemptId,requestId:id,kind,prompt:"Timezone?"});
    const pending = JSON.parse(store.getTask(target.taskId)!.pendingInputRequestJson!);
    return {kind:"clarification" as const,requestId:id,requestedAt:pending.requestedAt,requestMessageId:pending.requestMessageId};
  };
  return {store,router,sync,admit,send,question,request,async inspect(id:string) {
    return (await fetch(addr.url+"/api/v1/tasks/"+id,{headers:{authorization:"Bearer local-test"}})).text();
  },async close(){await server.stop();store.close();}};
}

describe("host-only scoped input", () => {
  it("binds two tasks sharing a Worker, from exact question to honest sent/ack stages and durable replay", async () => {
    const tmp = createTempDbPath();
    const grants = new Set<string>();
    const authorize = ({actorId,conversationId,taskId}: Pick<ScopedGoalInput,"actorId"|"conversationId"|"taskId">) =>
      actorId==="owner" && conversationId==="chat" && grants.has(taskId);
    let env = await start(tmp.dbPath,authorize);
    try {
      const a=await env.admit("monthly"), b=await env.admit("inventory");
      grants.add(a.taskId); grants.add(b.taskId);
      const question = await env.question(a);
      const input = {...baseInput,...a,messageId:"reply",content:"Use UTC",action:question};
      expect(env.router.appendScopedGoalInput({...input,actorId:"outsider"})).toEqual({status:"denied"});
      expect(env.router.appendScopedGoalInput({...input,action:{...question,requestMessageId:"old"}})).toEqual({status:"stale"});
      expect(env.router.appendScopedGoalInput({...input,...b})).toEqual({status:"stale"});
      expect(env.router.appendScopedGoalInput({...input,expiresAt:"2020-01-01T00:00:00.000Z"})).toEqual({status:"stale"});
      const reply = env.router.appendScopedGoalInput(input);
      expect(reply).toMatchObject({status:"recorded",inputVersion:1,stage:"pending"});
      if (reply.status !== "recorded") throw Error("missing receipt");
      expect(env.router.appendScopedGoalInput({...input,content:"Different timezone"})).toEqual({status:"conflict"});
      const revision = {...baseInput,...b,messageId:"new",content:"Keep zero rows",action:{kind:"revision" as const}};
      expect(env.router.appendScopedGoalInput(revision)).toMatchObject({status:"recorded",inputVersion:2,stage:"pending"});
      expect(env.store.getTask(b.taskId)?.inputVersion).toBe(1);
      expect(env.store.getTask(a.taskId)?.status).toBe("WAITING_INPUT");
      expect(await env.inspect(a.taskId)).not.toContain("Use UTC");
      expect(await env.inspect(b.taskId)).not.toContain("Keep zero rows");
      const queued=(await env.sync()).pendingMessages.filter((msg):msg is AttemptAppendInputMessage=>msg.type==="attempt.append_input");
      expect(queued.map(m=>[m.taskId,m.attemptId,m.content])).toEqual([
        [a.taskId,a.attemptId,"Use UTC"],[b.taskId,b.attemptId,"Keep zero rows"],
      ]);
      const ack=(attemptId:string,inputVersion:number,stage:string)=>env.send({type:"message.ack",
        targetMessageId:queued[0].messageId,attemptId,inputVersion,stage});
      await ack(b.attemptId,1,"processed");
      expect(env.router.readScopedGoalInputReceipt("owner","chat",reply.receiptId)).toMatchObject({stage:"sent"});
      await ack(a.attemptId,1,"received");
      expect(env.router.readScopedGoalInputReceipt("owner","chat",reply.receiptId)).toMatchObject({stage:"received"});
      const earlyClarification = await env.send({type:"attempt.result",taskId:a.taskId,attemptId:a.attemptId,inputVersion:1,
        conclusion:"same version while answer is unconfirmed",evidence:[],artifacts:[],unresolved:[]});
      expect(earlyClarification.stage).toBe("rejected");
      expect(earlyClarification.detail).toMatch(/unconfirmed/);
      await ack(a.attemptId,1,"processed");
      expect(env.store.getTask(a.taskId)?.status).toBe("RUNNING");
      expect(env.store.getTask(a.taskId)?.pendingInputRequestJson).toBeNull();
      expect(env.store.scopedInputs?.quarantined(a.attemptId)).toBe(false);
      const afterAck = await env.send({type:"attempt.result",taskId:a.taskId,attemptId:a.attemptId,inputVersion:1,
        conclusion:"committed after matching acknowledgment",evidence:[],artifacts:[],unresolved:[]});
      expect(afterAck.stage).toBe("processed");
      const early = await env.send({type:"attempt.result",taskId:b.taskId,attemptId:b.attemptId,inputVersion:2,
        conclusion:"future revision",evidence:[],artifacts:[],unresolved:[]});
      expect(early.stage).toBe("rejected");
      expect(env.store.getTask(b.taskId)?.inputVersion).toBe(1);
      await env.send({type:"message.ack",targetMessageId:queued[1].messageId,attemptId:b.attemptId,inputVersion:2,
        stage:"processed",detail:"Keep zero rows"});
      expect(env.store.getTask(b.taskId)?.inputVersion).toBe(2);
      expect(await env.inspect(b.taskId)).not.toContain("Keep zero rows");
      await ack(a.attemptId,1,"submitted");
      expect(env.router.readScopedGoalInputReceipt("owner","chat",reply.receiptId)).toMatchObject({stage:"processed"});
      expect(env.router.readScopedGoalInputReceipt("owner","wrong-chat",reply.receiptId)).toEqual({status:"denied"});
      await env.close(); env=await start(tmp.dbPath,authorize);
      expect(env.router.appendScopedGoalInput(input)).toMatchObject({stage:"processed",duplicate:true});
      expect(env.store.listAttemptsByTask(a.taskId)).toHaveLength(1);
      expect(env.store.listAttemptsByTask(b.taskId)).toHaveLength(1);
      expect(env.store.listMessagesByTask(a.taskId).filter(m=>m.msgType==="attempt.append_input")).toHaveLength(1);
    } finally { await env.close();tmp.cleanup(); }
  });

  it("fences unsupported, changed execution, revoked egress and unauthorized question kinds without scheduling", async () => {
    const tmp=createTempDbPath();
    let authorized=true, calls=0, revokeOnSecond=false;
    const env=await start(tmp.dbPath,()=>authorized && (!revokeOnSecond || ++calls===1));
    try {
      const a=await env.admit("unsupported",false);
      const q=await env.question(a);
      const input={...baseInput,...a,messageId:"unsupported",content:"UTC",action:q};
      const before=env.store.getTask(a.taskId);
      expect(env.router.appendScopedGoalInput(input)).toMatchObject({stage:"unsupported",inputVersion:1});
      expect(env.store.getTask(a.taskId)).toEqual(before);
      expect(env.store.listMessagesByTask(a.taskId).filter(m=>m.msgType==="attempt.append_input")).toHaveLength(0);

      const b=await env.admit("retired");
      const revision={...baseInput,...b,messageId:"pending",content:"Keep zero rows",action:{kind:"revision" as const}};
      const put=env.router.appendScopedGoalInput(revision);
      if (put.status!=="recorded") throw Error("missing receipt");
      env.store.updateAttempt(b.attemptId,{executionHandle:"superseding-handle"});
      expect((await env.sync()).pendingMessages.find(m=>m.type==="attempt.append_input")).toBeUndefined();
      expect(env.router.readScopedGoalInputReceipt("owner","chat",put.receiptId)).toMatchObject({stage:"retired"});
      expect(env.router.appendScopedGoalInput({...revision,messageId:"stale"})).toEqual({status:"stale"});

      const c=await env.admit("push-revoked");
      const d=await env.admit("permission");
      const out: RouterToWorkerMessage[]=[];
      env.router.setTransport({send:(_worker,msg)=>{out.push(msg);return true;}});
      revokeOnSecond=true;
      const revoked=env.router.appendScopedGoalInput({...baseInput,...c,messageId:"ws",action:{kind:"revision"},content:"fenced"});
      if (revoked.status!=="recorded") throw Error("missing receipt");
      expect(out).toEqual([]);
      expect(env.store.getTask(c.taskId)?.inputVersion).toBe(1);
      expect(env.store.scopedInputs?.quarantined(c.attemptId)).toBe(false);
      expect(await env.inspect(c.taskId)).not.toContain("fenced");
      expect((await env.sync()).pendingMessages.find(m=>m.type==="attempt.append_input")).toBeUndefined();
      await env.send({type:"attempt.status",taskId:c.taskId,attemptId:c.attemptId,kind:"failed",error:"fixture interrupted"});
      await env.request("workers/other/sync",{capabilities:caps});
      env.router.retryTask(c.taskId,{reason:"synthetic explicit retry"});
      await env.sync();
      await env.request("workers/other/sync",{capabilities:caps});
      const ordinary=env.store.listMessagesByTask(c.taskId).filter(row=>row.msgType==="attempt.assign" &&
        row.attemptId!==c.attemptId).map(row=>JSON.parse(row.payloadJson) as AttemptAssignMessage)[0];
      expect(ordinary).toBeDefined();
      expect(ordinary?.packet.inputVersion).toBe(1);
      expect(JSON.stringify(ordinary)).not.toContain("fenced");
      expect(await env.inspect(c.taskId)).not.toContain("fenced");
      authorized=false;
      expect(env.router.readScopedGoalInputReceipt("owner","chat",revoked.receiptId)).toEqual({status:"denied"});
      expect((await env.sync()).pendingMessages.find(m=>m.type==="attempt.append_input")).toBeUndefined();
      authorized=true; revokeOnSecond=false;
      const permission=await env.question(d,"permission");
      expect(env.router.appendScopedGoalInput({...baseInput,...d,messageId:"approval",action:permission,content:"Approve"}))
        .toEqual({status:"stale"});
      expect(env.store.listAttemptsByTask(c.taskId)).toHaveLength(2); // only explicit retry
      expect(env.store.getTask(d.taskId)?.status).toBe("WAITING_INPUT");
    } finally {await env.close();tmp.cleanup();}
  });
});

it("never forgets an exposed same-version clarification after revocation or restart", async () => {
  const tmp=createTempDbPath();
  let allowed=true;
  let env=await start(tmp.dbPath,()=>allowed);
  try {
    const goal=await env.admit("exposed-clarification");
    const action=await env.question(goal);
    const input={...baseInput,...goal,messageId:"exposed",action,content:"Prefer UTC"};
    env.router.setTransport({send:()=>false});
    const receipt=env.router.appendScopedGoalInput(input);
    if (receipt.status!=="recorded") throw Error("missing receipt");
    expect(receipt.stage).toBe("pending");
    expect(env.store.scopedInputs?.quarantined(goal.attemptId)).toBe(true);
    const sent=(await env.sync()).pendingMessages.find(m=>m.type==="attempt.append_input")!;
    expect(sent).toBeDefined();
    expect(env.store.scopedInputs?.quarantined(goal.attemptId)).toBe(true);
    allowed=false;
    expect((await env.sync()).pendingMessages.find(m=>m.type==="attempt.append_input")).toBeUndefined();
    expect(env.store.scopedInputs?.quarantined(goal.attemptId)).toBe(true);
    await env.close(); env=await start(tmp.dbPath,()=>allowed);
    const late=await env.send({type:"attempt.result",taskId:goal.taskId,attemptId:goal.attemptId,inputVersion:1,
      conclusion:"late while revoked",evidence:[],artifacts:[],unresolved:[]});
    expect(late).toMatchObject({stage:"rejected",detail:expect.stringContaining("unconfirmed")});
    allowed=true;
    expect(env.router.readScopedGoalInputReceipt("owner","chat",receipt.receiptId)).toMatchObject({stage:"retired"});
    expect(env.store.getTask(goal.taskId)?.pendingInputRequestJson).not.toBeNull();
    expect(env.store.getTask(goal.taskId)?.inputVersion).toBe(1);
  } finally {await env.close();tmp.cleanup();}
});

it("composes a verified quote or unique authorized title into the guarded transaction without making the read host writable", async () => {
  const tmp=createTempDbPath();
  const journal=new SqliteConversationJournal(tmp.dir+"/conversation.db");
  const binding={actorId:"owner",conversationId:"chat"};
  const env=await start(tmp.dbPath,scope=>scope.actorId===binding.actorId && scope.conversationId===binding.conversationId);
  try {
    const monthly=await env.admit("monthly-report"), inventory=await env.admit("inventory-report");
    const q=await env.question(monthly);
    const cards=[
      {...monthly,workerId:"worker",inputVersion:1,title:"Monthly Report",clarification:q},
      {...inventory,workerId:"worker",inputVersion:1,title:"Inventory Report"},
    ];
    const read = new ReadOnlyConversationHost({journal,propose:()=>({kind:"overview"}),
      readScope:()=>({status:"visible",goals:cards.map(c=>({id:c.taskId,title:c.title,phase:"running",blocker:"none"}))})});
    const overview=await read.handle({binding,messageId:"overview",text:"List visible goals"},{send:()=>true});
    if(overview.status!=="delivered")throw Error("missing confirmed overview");
    let visible=cards;
    const host={journal,readVisible:(b:typeof binding)=>b.actorId==="owner" && b.conversationId==="chat" ? visible : [],
      append:(command:ScopedGoalInput)=>env.router.appendScopedGoalInput(command)};
    const input={binding,messageId:"revision",expiresAt:baseInput.expiresAt,intent:"revision" as const,content:"Keep zero inventory rows"};
    expect(submitVerifiedConversationInput(input,undefined,host)).toEqual({status:"not_found"});
    expect(submitVerifiedConversationInput({...input,content:"approve"},{title:"Inventory Report"},host)).toEqual({status:"read_only"});
    expect(submitVerifiedConversationInput(input,{title:"Hidden"},host)).toEqual({status:"not_found"});
    expect(submitVerifiedConversationInput({...input,binding:{...binding,actorId:"other"},quotedOverviewId:overview.replyId},
      {previous:2},host)).toEqual({status:"not_found"});
    visible=[cards[0],{...cards[1],title:cards[0].title}];
    expect(submitVerifiedConversationInput(input,{title:"Monthly Report"},host)).toEqual({status:"ambiguous"});
    visible=cards;

    const quotedQuestion={...cards[0],question:q};
    const clarification={binding,messageId:"clarification",expiresAt:baseInput.expiresAt,intent:"clarification" as const,
      content:"Use UTC",quotedQuestion};
    expect(submitVerifiedConversationInput(clarification,{title:"Inventory Report"},host)).toEqual({status:"not_found"});
    expect(submitVerifiedConversationInput({...clarification,quotedQuestion:{...quotedQuestion,question:{...q,requestId:"old"}}},
      undefined,host)).toEqual({status:"not_found"});
    expect(submitVerifiedConversationInput(clarification,undefined,host)).toMatchObject({status:"recorded",stage:"pending"});
    expect(submitVerifiedConversationInput({...input,quotedOverviewId:overview.replyId},{previous:2},host))
      .toMatchObject({status:"recorded",stage:"pending"});
    expect(submitVerifiedConversationInput({...input,quotedOverviewId:overview.replyId},{previous:2},host))
      .toMatchObject({status:"recorded",duplicate:true});
    const outbound=(await env.sync()).pendingMessages.filter((m):m is AttemptAppendInputMessage=>m.type==="attempt.append_input");
    expect(outbound.map(m=>[m.taskId,m.content])).toEqual([[monthly.taskId,"Use UTC"],[inventory.taskId,"Keep zero inventory rows"]]);
    expect(env.store.getTask(inventory.taskId)?.inputVersion).toBe(1);
    expect(env.store.listAttemptsByTask(inventory.taskId)).toHaveLength(1);

    const changed=await env.admit("changed-report");
    visible=[{...changed,workerId:"worker",inputVersion:1,title:"Changed Report"}];
    expect(submitVerifiedConversationInput({...input,messageId:"changed"},{title:"Changed Report"},{
      ...host,append(command){env.store.updateAttempt(changed.attemptId,{executionHandle:"changed-after-resolution"});return host.append(command);},
    })).toEqual({status:"stale"});
    expect(env.store.listMessagesByTask(changed.taskId).filter(m=>m.msgType==="attempt.append_input")).toHaveLength(0);
  } finally {journal.close();await env.close();tmp.cleanup();}
});
