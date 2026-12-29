import { describe, expect, it } from "vitest";
import type { AttemptAssignMessage, TaskPacket, WorkerCapabilities } from "../src/protocol/index.js";
import {
  type WorkerAdapter,
  WorkerClient,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function makePrecheckWorkerAdapter(opts: {
  resources?: string[];
  shouldReject: () => boolean;
  rejectReason?: string;
  proveNoStart?: () => boolean;
  onRejected?: (callback: () => Promise<void>) => void;
}) {
  const receivedPackets: TaskPacket[] = [];
  const startedAttempts: string[] = [];

  const adapter: WorkerAdapter = {
    capabilities: {
      runtime: "precheck-worker",
      resources: opts.resources ?? ["repo:axon"],
      supportsAppendInput: false,
      supportsQuery: true,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    } satisfies WorkerCapabilities,

    async startAttempt(packet, callbacks) {
      receivedPackets.push(packet);
      if (opts.shouldReject()) {
        opts.onRejected?.(()=>callbacks.reportStarted("contradictory-execution"));
        return {
          accepted: false,
          reason: opts.rejectReason ?? "执行前检查未通过",
          ...(opts.proveNoStart?.() ? {preExecutionRejected:true as const} : {}),
        };
      }
      startedAttempts.push(packet.attemptId);
      const handle = `exec_${packet.attemptId}`;
      setTimeout(() => {
        void callbacks.deliverResult({
          inputVersion: packet.inputVersion,
          conclusion: `Completed attempt ${packet.attemptId}`,
          evidence: [
            {
              id: `ev_sf_${packet.attemptId}`,
              kind: "stack_frame",
              source: `mem://stack/${packet.attemptId}`,
              excerpt: "Top panic stack frame captured",
            },
            {
              id: `ev_cl_${packet.attemptId}`,
              kind: "code_location",
              source: `mem://code/${packet.attemptId}#L42`,
              excerpt: "Located root cause line",
            },
          ],
          artifacts: [],
          unresolved: [],
        });
      }, 20);
      return { accepted: true, executionHandle: handle };
    },
  };

  return { adapter, receivedPackets, startedAttempts };
}

describe("Issue #7: bounded explicit worker rejection and controlled recovery", () => {
  it("7A. single worker explicit rejection stops unbounded redispatch across scheduling, heartbeats, and Router restart", async () => {
    const tmp = createTempDbPath("axon-reject-7a-");
    let rejectFlag = true;
    const workerObj = makePrecheckWorkerAdapter({
      resources: ["svc:checkout"],
      shouldReject: () => rejectFlag,
      rejectReason: "执行前检查未通过",
    });

    let env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok",
      allowedWorkers: ["w-1"],
    });

    let client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok",
      adapter: workerObj.adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "checkout",
          panicType: "nil pointer",
          topFrame: "checkout.go:42",
        },
      });
      expect(taskId).toBeTruthy();

      await waitUntil(
        () =>
          workerObj.receivedPackets.length === 1 &&
          env.store.getTask(taskId!)?.status === "WAITING_INPUT",
        4000,
      );

      // Verify exactly 1 attempt created & queryable rejection reason preserved
      const attempts = env.store.listAttemptsByTask(taskId!);
      expect(attempts.length).toBe(1);
      expect(attempts[0].status).toBe("FAILED");
      expect(attempts[0].error).toBe("执行前检查未通过");
      expect(workerObj.startedAttempts.length).toBe(0);

      // Observable blocked state & anomaly notification
      const taskBeforeRestart = env.store.getTask(taskId!)!;
      expect(taskBeforeRestart.status).toBe("WAITING_INPUT");
      expect(taskBeforeRestart.activeAttemptId).toBeNull();
      expect(taskBeforeRestart.pendingInputRequestJson).toBeTruthy();
      expect(JSON.parse(taskBeforeRestart.contextJson).dispatchBlocked).toBe(
        true,
      );
      expect(
        env.notifications.some(
          (n) =>
            n.taskId === taskId &&
            n.kind === "anomaly" &&
            n.summary.includes("执行前检查未通过"),
        ),
      ).toBe(true);

      // Repeated scheduler ticks and supervisor heartbeats must NOT create new attempts
      env.router.schedulePendingTasks();
      await env.router.tickSupervisor();
      await new Promise((r) => setTimeout(r, 80));
      expect(workerObj.receivedPackets.length).toBe(1);
      expect(env.store.listAttemptsByTask(taskId!).length).toBe(1);

      // Full Router restart + worker re-registration on the same SQLite DB must still enforce limit
      await client.stop();
      await env.close();

      env = await startTestRouter({
        dbPath: tmp.dbPath,
        authToken: "rej-tok",
        allowedWorkers: ["w-1"],
      });
      await env.router.startupRecovery();
      client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "rej-tok",
        adapter: workerObj.adapter,
        autoReconnect: false,
      });
      await client.connect();

      env.router.schedulePendingTasks();
      await env.router.tickSupervisor();
      await new Promise((r) => setTimeout(r, 120));

      expect(workerObj.receivedPackets.length).toBe(1);
      expect(env.store.listAttemptsByTask(taskId!).length).toBe(1);
      expect(env.store.getTask(taskId!)?.status).toBe("WAITING_INPUT");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7B. worker A rejects and alternate matching worker B takes over with single active execution and traceability", async () => {
    const tmp = createTempDbPath("axon-reject-7b-");
    const workerA = makePrecheckWorkerAdapter({
      resources: ["svc:billing"],
      shouldReject: () => true,
      rejectReason: "执行前检查未通过",
    });
    const workerB = makePrecheckWorkerAdapter({
      resources: ["svc:billing"],
      shouldReject: () => false,
    });

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok-2",
      allowedWorkers: ["w-1", "w-2"],
    });

    const clientA = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok-2",
      adapter: workerA.adapter,
      autoReconnect: false,
    });
    const clientB = new WorkerClient({
      workerId: "w-2",
      routerUrl: env.addr.url,
      authToken: "rej-tok-2",
      adapter: workerB.adapter,
      autoReconnect: false,
    });

    try {
      await clientA.connect();
      await clientB.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "billing",
          panicType: "panic",
          topFrame: "billing.go:10",
        },
      });

      await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 5000);

      const attempts = env.store.listAttemptsByTask(taskId!);
      expect(attempts.length).toBe(2);

      const rejectedAtt = attempts.find((a) => a.workerId === "w-1")!;
      const acceptedAtt = attempts.find((a) => a.workerId === "w-2")!;
      expect(rejectedAtt.status).toBe("FAILED");
      expect(rejectedAtt.error).toBe("执行前检查未通过");
      expect(acceptedAtt.status).toBe("COMPLETED");
      expect(workerA.receivedPackets.length).toBe(1);
      expect(workerB.startedAttempts.length).toBe(1);

      const acceptedPacket = JSON.parse(acceptedAtt.packetJson) as TaskPacket;
      expect(acceptedPacket.context.lastRejectedAttemptId).toBe(
        rejectedAtt.attemptId,
      );
      expect(
        (acceptedPacket.context.previousRejection as { attemptId: string })
          .attemptId,
      ).toBe(rejectedAtt.attemptId);
    } finally {
      await clientA.stop();
      await clientB.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7C. operator retries after fixing config with attempt traceability, while UNKNOWN tasks remain protected from blind retry", async () => {
    const tmp = createTempDbPath("axon-reject-7c-");
    let rejectFlag = true;
    const workerObj = makePrecheckWorkerAdapter({
      resources: ["svc:auth"],
      shouldReject: () => rejectFlag,
      rejectReason: "执行前检查未通过",
    });

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok-3",
      allowedWorkers: ["w-1"],
    });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok-3",
      adapter: workerObj.adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "auth",
          panicType: "panic",
          topFrame: "auth.go:99",
        },
      });

      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "WAITING_INPUT",
        4000,
      );
      const firstAttempt = env.store.listAttemptsByTask(taskId!)[0];

      // Operator fixes environment/precheck condition and resumes dispatch via HTTP /retry
      rejectFlag = false;
      const retryResp = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/retry`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer rej-tok-3",
          },
          body: JSON.stringify({ reason: "Precheck dependencies restored" }),
        },
      );
      expect(retryResp.status).toBe(200);
      const retryBody = (await retryResp.json()) as {
        dispatchGeneration: number;
        dispatchedAttemptId: string | null;
        resumedFromAttemptId: string | null;
      };
      expect(retryBody.dispatchGeneration).toBe(1);
      expect(retryBody.resumedFromAttemptId).toBe(firstAttempt.attemptId);
      expect(retryBody.dispatchedAttemptId).toBeTruthy();

      await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 4000);
      const allAttempts = env.store.listAttemptsByTask(taskId!);
      expect(allAttempts.length).toBe(2);
      const secondPacket = JSON.parse(allAttempts[1].packetJson) as TaskPacket;
      expect(secondPacket.context.resumedFromAttemptId).toBe(
        firstAttempt.attemptId,
      );

      // UNKNOWN tasks must NOT be bypass-retried (conflict 409)
      const { taskId: unknownTaskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "auth",
          panicType: "unknown-state",
          topFrame: "auth.go:101",
        },
      });
      await waitUntil(() => env.store.getTask(unknownTaskId!) !== undefined, 2000);
      env.store.updateTask(unknownTaskId!, {
        status: "UNKNOWN",
        updatedAt: new Date().toISOString(),
      });
      const unknownRetryResp = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(unknownTaskId!)}/retry`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer rej-tok-3",
          },
          body: JSON.stringify({ reason: "Should be blocked for UNKNOWN" }),
        },
      );
      expect(unknownRetryResp.status).toBe(409);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});

describe("Issue #111: protected no-start dispatch rejection recovery", () => {
  it("commits one receipt before scheduling, replays the original result across a second rejection and restart", async () => {
    const tmp=createTempDbPath("axon-recovery-111-");
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,proveNoStart:()=>true});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    const different={operatorId:"dispatcher:2",authToken:"dispatch-recovery-fixture-token-bbbbbbbb"};
    let env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const connect=async()=>{
      const c=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
        adapter:worker.adapter,autoReconnect:false});await c.connect();return c;
    };
    let client=await connect();
    const ingest=async (tag:string)=>{
      const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
        payload:{service:"checkout",panicType:tag,topFrame:"checkout.go:"+tag}});
      if(!taskId)throw Error("missing task");
      await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
      return taskId;
    };
    const recover=(taskId:string,body:unknown, token=operator.authToken)=>
      fetch(env.addr.url+"/api/v1/dispatch-recovery/tasks/"+taskId,{method:"POST",
        headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},body:JSON.stringify(body)});
    try {
      const taskId=await ingest("first"), first=env.store.listAttemptsByTask(taskId)[0];
      expect(env.store.dispatchRecovery.proof(first.attemptId)).toBeTruthy();
      const req={idempotencyKey:"recover-1",expectedInputVersion:1,
        expectedRejectedAttemptId:first.attemptId,expectedDispatchGeneration:0,reason:"precheck restored"};
      expect((await recover(taskId,req,"test-secret-token")).status).toBe(401);
      expect((await recover(taskId,{...req,expectedDispatchGeneration:1})).status).toBe(409);
      expect((await recover(taskId,{...req,expectedInputVersion:2})).status).toBe(409);
      expect((await recover(taskId,{...req,unknown:true})).status).toBe(400);
      const [lost,concurrent]=await Promise.all([recover(taskId,req),recover(taskId,req)]);
      expect(lost.status).toBe(200); // deliberately discard the first body
      await lost.body?.cancel();
      expect(concurrent.status).toBe(200);
      const receipt=await concurrent.json();
      expect(receipt).toEqual({taskId,recoveredAttemptId:first.attemptId,inputVersion:1,
        dispatchGeneration:1,status:"reopened"});
      await waitUntil(()=>env.store.listAttemptsByTask(taskId).length===2 &&
        env.store.getTask(taskId)?.status==="WAITING_INPUT");
      const second=env.store.listAttemptsByTask(taskId)[1];
      expect(second.attemptId).not.toBe(first.attemptId);
      expect(worker.startedAttempts).toEqual([]);
      const blocked=env.store.getTask(taskId);
      expect(await (await recover(taskId,req)).json()).toEqual(receipt);
      expect((await recover(taskId,{...req,reason:"changed"})).status).toBe(409);
      expect((await recover(taskId,{...req,idempotencyKey:"different-key"})).status).toBe(409);
      expect(env.store.getTask(taskId)).toEqual(blocked);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);

      await client.stop();await env.close();
      env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:different});
      client=await connect();
      expect((await recover(taskId,req)).status).toBe(401);
      expect((await recover(taskId,req,different.authToken)).status).toBe(409);
      await client.stop();await env.close();
      env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
      client=await connect();
      expect(await (await recover(taskId,req)).json()).toEqual(receipt);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(2);
      expect(JSON.parse(env.store.getTask(taskId)!.contextJson).dispatchGeneration).toBe(1);
      // Explicitly target the NEW rejection; the original request did not consume it.
      const secondReq={...req,idempotencyKey:"recover-2",expectedRejectedAttemptId:second.attemptId,expectedDispatchGeneration:1};
      expect((await recover(taskId,secondReq)).status).toBe(200);
      await waitUntil(()=>env.store.listAttemptsByTask(taskId).length===3 && env.store.getTask(taskId)?.status==="WAITING_INPUT");
    } finally {await client.stop();await env.close();tmp.cleanup();}
  });

  it("refuses unproved, changed, revoked, or non-dispatch waits without mutating state", async()=>{
    const tmp=createTempDbPath("axon-recovery-111-deny-");
    let explicit=false;
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,
      proveNoStart:()=>explicit});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    const env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const client=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
      adapter:worker.adapter,autoReconnect:false});
    try{
      await client.connect();
      const blockedTask=async(tag:string)=>{
        const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
          payload:{service:"checkout",panicType:tag,topFrame:"checkout.go:"+tag}});
        if(!taskId)throw Error("missing task");
        await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
        return {taskId,attempt:env.store.listAttemptsByTask(taskId)[0]};
      };
      const assertDenied=async(taskId:string,attemptId:string)=>{
        const before=env.store.getTask(taskId);
        const res=await fetch(env.addr.url+"/api/v1/dispatch-recovery/tasks/"+taskId,{method:"POST",
          headers:{Authorization:"Bearer "+operator.authToken,"Content-Type":"application/json"},
          body:JSON.stringify({idempotencyKey:"key",expectedInputVersion:1,expectedRejectedAttemptId:attemptId,
            expectedDispatchGeneration:0,reason:"recovered"})});
        expect(res.status).toBe(409);expect(env.store.getTask(taskId)).toEqual(before);
        expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
      };
      const legacy=await blockedTask("legacy");
      await assertDenied(legacy.taskId,legacy.attempt.attemptId);
      explicit=true;
      const stale=await blockedTask("stale");
      expect(env.store.dispatchRecovery.proof(stale.attempt.attemptId)).toBeTruthy();
      env.store.updateTask(stale.taskId,{inputVersion:2});
      await assertDenied(stale.taskId,stale.attempt.attemptId);
      const revoked=await blockedTask("revoked");
      env.store.updateTask(revoked.taskId,{revokedActionsJson:'["dispatch_phase"]'});
      await assertDenied(revoked.taskId,revoked.attempt.attemptId);
      const other=await blockedTask("other");
      env.store.updateTask(other.taskId,{pendingInputRequestJson:JSON.stringify({requestId:"other",kind:"decision",
        attemptId:other.attempt.attemptId,prompt:"Business decision",requestedAt:new Date().toISOString()})});
      await assertDenied(other.taskId,other.attempt.attemptId);
      const unknown=await blockedTask("unknown");
      env.store.updateTask(unknown.taskId,{status:"UNKNOWN"});
      await assertDenied(unknown.taskId,unknown.attempt.attemptId);
    } finally {await client.stop();await env.close();tmp.cleanup();}
  });
  it("honors later permission revocation for a queued recovery, and fails closed on contradictory Worker lifecycle", async()=>{
    const tmp=createTempDbPath("axon-recovery-111-queue-");
    let lateStart: (()=>Promise<void>) | undefined;
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,
      proveNoStart:()=>true,onRejected:cb=>{lateStart=cb;}});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    const env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const connect=async()=>{
      const c=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
        adapter:worker.adapter,autoReconnect:false});await c.connect();return c;
    };
    let client=await connect();
    const blocked=async (tag:string)=>{
      const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
        payload:{service:"checkout",panicType:tag,topFrame:"checkout.go:"+tag}});
      if(!taskId)throw Error("missing task");
      await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
      const attemptId=env.store.listAttemptsByTask(taskId)[0].attemptId;
      expect(env.store.dispatchRecovery.proof(attemptId)).toBeTruthy();
      return {taskId,attemptId};
    };
    const recover=(taskId:string,attemptId:string)=>fetch(env.addr.url+"/api/v1/dispatch-recovery/tasks/"+taskId,
      {method:"POST",headers:{Authorization:"Bearer "+operator.authToken,"Content-Type":"application/json"},
        body:JSON.stringify({idempotencyKey:"key",expectedInputVersion:1,expectedRejectedAttemptId:attemptId,
          expectedDispatchGeneration:0,reason:"resolved"})});
    try {
      const contradicted=await blocked("contradicted");
      await lateStart!();
      await waitUntil(()=>!env.store.dispatchRecovery.proof(contradicted.attemptId));
      expect((await recover(contradicted.taskId,contradicted.attemptId)).status).toBe(409);
      const queued=await blocked("queued");
      await client.stop();
      await waitUntil(()=>!env.store.getWorker("w-1")?.online);
      const res=await recover(queued.taskId,queued.attemptId);
      expect(res.status).toBe(200);
      const receipt=await res.json();
      expect(env.store.getTask(queued.taskId)?.status).toBe("OPEN");
      env.router.revokePermission(queued.taskId,{actions:["dispatch_phase"],reason:"authorization withdrawn"});
      client=await connect();
      env.router.schedulePendingTasks();
      await new Promise(r=>setTimeout(r,100));
      expect(env.store.listAttemptsByTask(queued.taskId)).toHaveLength(1);
      expect(await (await recover(queued.taskId,queued.attemptId)).json()).toEqual(receipt);
    } finally {await client.stop();await env.close();tmp.cleanup();}
  });

  it("quarantines a committed recovery when its proof is contradicted before reservation, even on reused inbound ID", async()=>{
    const tmp=createTempDbPath("axon-recovery-111-quarantine-");
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,proveNoStart:()=>true});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    let env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const connect=async()=>{
      const c=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
        adapter:worker.adapter,autoReconnect:false});await c.connect();return c;
    };
    let client=await connect();
    const recover=(taskId:string,attemptId:string)=>fetch(env.addr.url+"/api/v1/dispatch-recovery/tasks/"+taskId,
      {method:"POST",headers:{Authorization:"Bearer "+operator.authToken,"Content-Type":"application/json"},
        body:JSON.stringify({idempotencyKey:"key",expectedInputVersion:1,expectedRejectedAttemptId:attemptId,
          expectedDispatchGeneration:0,reason:"resolved"})});
    try{
      const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
        payload:{service:"checkout",panicType:"quarantine",topFrame:"checkout.go:quarantine"}});
      if(!taskId)throw Error("missing task");
      await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
      const first=env.store.listAttemptsByTask(taskId)[0], proof=env.store.dispatchRecovery.proof(first.attemptId)!;
      expect(proof).toBeTruthy();
      await client.stop();
      await waitUntil(()=>!env.store.getWorker("w-1")?.online);
      const result=await recover(taskId,first.attemptId);
      expect(result.status).toBe(200);const receipt=await result.json();
      expect(env.store.getTask(taskId)?.status).toBe("OPEN");
      // Contradiction has the exact original message ID, but a different type and payload.
      await env.router.handleWorkerMessage("w-1",{messageId:proof.inboundId,timestamp:new Date().toISOString(),
        type:"attempt.status",taskId,attemptId:first.attemptId,kind:"started",executionHandle:"unexpected"});
      expect(env.store.dispatchRecovery.proof(first.attemptId)).toBeUndefined();
      await env.close();
      env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
      client=await connect();
      env.router.schedulePendingTasks();
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
      expect(await(await recover(taskId,first.attemptId)).json()).toEqual(receipt);
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
    }finally{await client.stop();await env.close();tmp.cleanup();}
  });

  it("records monotone possible exposure, then refuses actual handoff when another SQLite connection contradicts the proof", async()=>{
    const tmp=createTempDbPath("axon-recovery-111-egress-");
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,proveNoStart:()=>true});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    const env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const client=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
      adapter:worker.adapter,autoReconnect:false});
    const {SqliteStore}=await import("../src/core/index.js");
    const sibling=new SqliteStore(tmp.dbPath);
    try{
      await client.connect();
      const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
        payload:{service:"checkout",panicType:"egress",topFrame:"checkout.go:egress"}});
      if(!taskId)throw Error("missing task");
      await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
      const first=env.store.listAttemptsByTask(taskId)[0];
      await client.stop();await waitUntil(()=>!env.store.getWorker("w-1")?.online);
      const req={idempotencyKey:"key",expectedInputVersion:1,expectedRejectedAttemptId:first.attemptId,
        expectedDispatchGeneration:0,reason:"resolved"};
      const receipt=env.router.recoverDispatchRejection(taskId,req,operator.operatorId);
      expect(receipt.status).toBe("reopened");
      env.store.setWorkerOnline("w-1",true,new Date().toISOString());
      const tx=env.store.dispatchRecovery.transaction.bind(env.store.dispatchRecovery);
      let interrupted=false;
      env.store.dispatchRecovery.transaction=<T>(fn:()=>T):T=>{
        const result=tx(fn);
        const later=env.store.listAttemptsByTask(taskId).at(-1)!;
        // Simulate a second Router's contradiction in the exact gap AFTER
        // committed exposure but BEFORE the transaction that does actual send.
        if (!interrupted && later.attemptId!==first.attemptId && env.store.getChildDispatchExposure(later.attemptId)===true){
          interrupted=true;sibling.dispatchRecovery.invalidateProof(first.attemptId);
        }
        return result;
      };
      let sends=0;
      env.router.setTransport({send:()=>{sends++;return true;}});
      env.router.schedulePendingTasks();
      expect(interrupted).toBe(true);expect(sends).toBe(0);
      const later=env.store.listAttemptsByTask(taskId).at(-1)!;
      expect(later.attemptId).not.toBe(first.attemptId);
      expect(env.store.getChildDispatchExposure(later.attemptId)).toBe(true);
      expect(env.router.recoverDispatchRejection(taskId,req,operator.operatorId)).toEqual(receipt);
      env.router.schedulePendingTasks();expect(sends).toBe(0);
    }finally{await client.stop();sibling.close();await env.close();tmp.cleanup();}
  });

  it("at protected egress refuses a different Worker, altered envelope ID or altered packet despite a valid proof",async()=>{
    const tmp=createTempDbPath("axon-recovery-111-binding-");
    const worker=makePrecheckWorkerAdapter({resources:["svc:checkout"],shouldReject:()=>true,proveNoStart:()=>true});
    const operator={operatorId:"dispatcher:1",authToken:"dispatch-recovery-fixture-token-aaaaaaaa"};
    const env=await startTestRouter({dbPath:tmp.dbPath,allowedWorkers:["w-1"],dispatchRecovery:operator});
    const client=new WorkerClient({workerId:"w-1",routerUrl:env.addr.url,authToken:"test-secret-token",
      adapter:worker.adapter,autoReconnect:false});
    try{
      await client.connect();
      const {taskId}=await env.router.ingestEvent({source:"alertmanager",kind:"panic_alert",
        payload:{service:"checkout",panicType:"binding",topFrame:"checkout.go:binding"}});
      if(!taskId)throw Error("missing task");
      await waitUntil(()=>env.store.getTask(taskId)?.status==="WAITING_INPUT");
      const first=env.store.listAttemptsByTask(taskId)[0];
      await client.stop();await waitUntil(()=>!env.store.getWorker("w-1")?.online);
      env.router.recoverDispatchRejection(taskId,{idempotencyKey:"key",expectedInputVersion:1,
        expectedRejectedAttemptId:first.attemptId,expectedDispatchGeneration:0,reason:"resolved"},operator.operatorId);
      env.store.setWorkerOnline("w-1",true,new Date().toISOString());
      env.router.setTransport({send:()=>false});
      env.router.schedulePendingTasks();
      const later=env.store.listAttemptsByTask(taskId).at(-1)!;
      expect(later.attemptId).not.toBe(first.attemptId);
      const row=env.store.listMessagesByTask(taskId).find(m=>m.attemptId===later.attemptId && m.msgType==="attempt.assign")!;
      const assignment=JSON.parse(row.payloadJson) as AttemptAssignMessage;
      const capture=(msg:AttemptAssignMessage,workerId:string)=>
        env.router.withProtectedDispatchEgress([msg],workerId,current=>current.length);
      expect(capture(assignment,"another-worker")).toBe(0);
      expect(capture({...assignment,messageId:"forged"},"w-1")).toBe(0);
      expect(capture({...assignment,packet:{...assignment.packet,goal:"forged goal"}},"w-1")).toBe(0);
      expect(capture({...assignment,packet:{...assignment.packet,inputVersion:2,taskId:"forged-task"}},"w-1")).toBe(0);
      expect(capture({...assignment,packet:{...assignment.packet,inputVersion:2,taskId:"forged-task",attemptId:"forged-attempt"}},"w-1")).toBe(0);
      expect(capture(assignment,"w-1")).toBe(1);
    }finally{await client.stop();await env.close();tmp.cleanup();}
  });

});
