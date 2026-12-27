import crypto from "node:crypto";
import http from "node:http";
import https from "node:https";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";
import {
  AdoptDeliveredResultRequestSchema,
  CapabilityGrantRequestSchema, CapabilityGrantCheckSchema, CapabilityGrantRevokeSchema,
  AppendTaskInputRequestSchema,
  ApproveTaskRequestSchema,
  CancelTaskRequestSchema,
  GrantChildPlanStartsRequestSchema,
  IngestEventRequestSchema,
  MonetaryAuthorizationReviseRequestSchema,
  MonetaryAuthorizationRevokeRequestSchema,
  MonetarySettlementRequestSchema,
  RebindTaskRequestSchema,
  ReconcileAttemptRequestSchema,
  RetryTaskRequestSchema,
  RecoverDispatchRejectionRequestSchema,
  ReverifyAttemptRequestSchema,
  RevokePermissionRequestSchema,
  type RouterToWorkerMessage,
  VerifyDeliveredResultRequestSchema,
  WorkerSyncRequestSchema,
  WorkerToRouterMessageSchema,
} from "../../protocol/index.js";
import {
  RouterAuthError,
  RouterConflictError,
  RouterNotFoundError,
  RouterResultVerificationUnavailableError,
  type RegisterWorkerOutcome,
  type RouterService,
  newId,
} from "../router/router-service.js";

export interface HttpWsServerOptions {
  router: RouterService;
  host?: string;
  port?: number;
  authToken: string;
  /** Default off. This credential is isolated from the shared Router/Worker bearer. */
  resultRecovery?: { operatorId: string; authToken: string };
  /** Default off; independent authority for ordinary no-start recovery only. */
  dispatchRecovery?: { operatorId: string; authToken: string };
  /** Protected grant policy/operator credential; never shared with Workers. */
  capabilityGrants?: { operatorId:string; authToken:string };
  /** Dedicated operator credential for opt-in shared monetary cap and settlement routes. */
  monetaryBudget?: { operatorId: string; authToken: string };
  tls?: {
    key: string | Buffer;
    cert: string | Buffer;
  };
  supervisorIntervalMs?: number;
}

export interface ServerAddressInfo {
  host: string;
  port: number;
  url: string;
  wsUrl: string;
}

interface ActiveSocketEntry {
  ws: WebSocket;
  connToken: object;
}

export class HttpWsServer {
  private readonly router: RouterService;
  private readonly host: string;
  private readonly requestedPort: number;
  private readonly authToken: string;
  private readonly resultRecovery?: { operatorId: string; authToken: string };
  private readonly dispatchRecovery?: { operatorId: string; authToken: string };
  private readonly capabilityGrants?: {operatorId:string;authToken:string};
  private readonly monetaryBudget?: { operatorId: string; authToken: string };
  private readonly tls?: { key: string | Buffer; cert: string | Buffer };
  private readonly supervisorIntervalMs: number;

  private readonly sockets = new Map<string, ActiveSocketEntry>();
  private server: http.Server | https.Server | null = null;
  private wss: WebSocketServer | null = null;
  private supervisorTimer: NodeJS.Timeout | null = null;

  constructor(opts: HttpWsServerOptions) {
    if (!opts.authToken || opts.authToken.trim() === "") {
      throw new Error("HttpWsServer requires a non-empty authToken");
    }
    this.router = opts.router;
    this.host = opts.host ?? "127.0.0.1";
    this.requestedPort = opts.port ?? 8787;
    this.authToken = opts.authToken;
    if (opts.resultRecovery) {
      const { authToken, operatorId } = opts.resultRecovery;
      if (!operatorId?.trim() || operatorId.length > 128 || !authToken || authToken.trim() !== authToken ||
          Buffer.byteLength(authToken) < 32 || authToken === opts.authToken.trim()) {
        throw new Error("Delivered result recovery requires a distinct operator credential and operator ID");
      }
      this.resultRecovery = { operatorId: operatorId.trim(), authToken };
    }
    if (opts.dispatchRecovery) {
      const { authToken, operatorId } = opts.dispatchRecovery;
      if (!operatorId?.trim() || operatorId !== operatorId.trim() || operatorId.length > 128 ||
          !authToken || authToken.trim() !== authToken || Buffer.byteLength(authToken) < 32 ||
          authToken === opts.authToken.trim() || authToken === this.resultRecovery?.authToken)
        throw new Error("Dispatch recovery requires a distinct operator credential and operator ID");
      this.dispatchRecovery = { operatorId, authToken };
    }
    if(opts.capabilityGrants){
      const { operatorId,authToken }=opts.capabilityGrants;
      if(!authToken || authToken!==authToken.trim() || Buffer.byteLength(authToken)<32 ||
          authToken===opts.authToken.trim() || authToken===this.resultRecovery?.authToken ||
          authToken===this.dispatchRecovery?.authToken) throw new Error("Capability grants require a distinct operator credential");
      this.router.configureCapabilityGrantOperator(operatorId);
      this.capabilityGrants={operatorId,authToken};
    }
    if (opts.monetaryBudget) {
      const { operatorId, authToken } = opts.monetaryBudget;
      if (
        !operatorId?.trim() ||
        operatorId !== operatorId.trim() ||
        operatorId.length > 128 ||
        !authToken ||
        authToken !== authToken.trim() ||
        Buffer.byteLength(authToken) < 32 ||
        authToken === opts.authToken.trim() ||
        authToken === this.resultRecovery?.authToken ||
        authToken === this.dispatchRecovery?.authToken ||
        authToken === this.capabilityGrants?.authToken
      ) {
        throw new Error("Monetary budget requires a distinct operator credential and operator ID");
      }
      this.router.configureMonetaryBudgetOperator(operatorId);
      this.monetaryBudget = { operatorId, authToken };
    }
    this.router.setNativeResultRecoveryConfigured(!!this.resultRecovery);
    this.tls = opts.tls;
    this.supervisorIntervalMs = opts.supervisorIntervalMs ?? 0;

    this.router.setTransport({
      send: (workerId, msg) => this.sendToWorker(workerId, msg),
    });
  }

  async start(): Promise<ServerAddressInfo> {
    if (this.server) {
      return this.getAddressInfo();
    }

    await this.router.startupRecovery();

    const handler = (
      req: http.IncomingMessage,
      res: http.ServerResponse,
    ) => {
      void this.handleHttpRequest(req, res);
    };

    this.server = this.tls
      ? https.createServer({ key: this.tls.key, cert: this.tls.cert }, handler)
      : http.createServer(handler);

    this.wss = new WebSocketServer({ noServer: true });
    this.server.on("upgrade", (req, socket, head) => {
      this.handleUpgrade(req, socket, head);
    });

    await new Promise<void>((resolve, reject) => {
      const onError = (err: Error) => {
        this.server?.off("listening", onListening);
        reject(err);
      };
      const onListening = () => {
        this.server?.off("error", onError);
        resolve();
      };
      this.server!.once("error", onError);
      this.server!.once("listening", onListening);
      this.server!.listen(this.requestedPort, this.host);
    });

    await this.router.startReturnChannels();
    if (this.supervisorIntervalMs > 0) {
      this.supervisorTimer = setInterval(() => {
        void this.router.tickSupervisor();
      }, this.supervisorIntervalMs);
      this.supervisorTimer.unref();
    }

    return this.getAddressInfo();
  }

  async stop(): Promise<void> {
    const drained = this.router.stopReturnChannels().then(() => true, () => false);
    if (this.supervisorTimer) {
      clearInterval(this.supervisorTimer);
      this.supervisorTimer = null;
    }

    this.router.setTransport(null);

    for (const entry of this.sockets.values()) {
      try {
        entry.ws.terminate();
      } catch {
        // ignore close errors during shutdown
      }
    }
    this.sockets.clear();

    if (this.wss) {
      await new Promise<void>((resolve) => {
        this.wss!.close(() => resolve());
      });
      this.wss = null;
    }

    if (this.server) {
      await new Promise<void>((resolve) => {
        this.server!.close(() => resolve());
      });
      this.server = null;
    }
    if (!await drained) throw new Error("Return channel shutdown failed");
  }

  getAddressInfo(): ServerAddressInfo {
    if (!this.server) {
      throw new Error("Server has not been started");
    }
    const addr = this.server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("Unexpected server address format");
    }
    const proto = this.tls ? "https" : "http";
    const wsProto = this.tls ? "wss" : "ws";
    return {
      host: this.host,
      port: addr.port,
      url: `${proto}://${this.host}:${addr.port}`,
      wsUrl: `${wsProto}://${this.host}:${addr.port}`,
    };
  }

  sendToWorker(workerId: string, msg: RouterToWorkerMessage): boolean {
    const entry = this.sockets.get(workerId);
    if (!entry || entry.ws.readyState !== WebSocket.OPEN) {
      return false;
    }
    return this.router.withProtectedDispatchEgress([msg],workerId,current=>{
      if (!current.length) return false;
      entry.ws.send(JSON.stringify(current[0]));
      this.router.markOutboundSent(current[0].messageId);
      return true;
    });
  }

  private isAuthorized(req: http.IncomingMessage, token = this.authToken): boolean {
    const header = req.headers.authorization;
    if (!header || !header.startsWith("Bearer ")) {
      return false;
    }
    const provided = header.slice("Bearer ".length).trim();
    if (!provided) return false;
    const expectedHash = crypto
      .createHash("sha256")
      .update(token)
      .digest();
    const providedHash = crypto
      .createHash("sha256")
      .update(provided)
      .digest();
    return crypto.timingSafeEqual(expectedHash, providedHash);
  }

  private handleUpgrade(
    req: http.IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): void {
    if (!this.isAuthorized(req)) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }

    const url = new URL(req.url ?? "/", "http://localhost");
    const match = /^\/ws\/workers\/([^/]+)$/.exec(url.pathname);
    if (!match || !this.wss) {
      socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
      socket.destroy();
      return;
    }
    const workerId = decodeURIComponent(match[1]);

    const connToken = {};
    try {
      this.router.attachConnection(workerId, connToken);
    } catch (err) {
      if (err instanceof RouterAuthError) {
        socket.write("HTTP/1.1 403 Forbidden\r\n\r\n");
        socket.destroy();
        return;
      }
      socket.write("HTTP/1.1 500 Internal Server Error\r\n\r\n");
      socket.destroy();
      return;
    }

    this.wss.handleUpgrade(req, socket, head, (ws) => {
      this.sockets.set(workerId, { ws, connToken });

      ws.on("message", (rawData) => {
        void this.handleWsMessage(workerId, ws, rawData.toString(), connToken);
      });

      const cleanup = () => {
        const current = this.sockets.get(workerId);
        if (current?.connToken === connToken) {
          this.sockets.delete(workerId);
        }
        this.router.detachConnection(workerId, connToken);
      };

      ws.on("close", cleanup);
      ws.on("error", cleanup);
    });
  }

  private readonly registeredSockets = new WeakSet<WebSocket>();

  private async handleWsMessage(
    workerId: string,
    ws: WebSocket,
    rawText: string,
    connToken: object,
  ): Promise<void> {
    let jsonObj: unknown;
    try {
      jsonObj = JSON.parse(rawText);
    } catch {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            messageId: newId("msg"),
            timestamp: new Date().toISOString(),
            type: "message.ack",
            targetMessageId: "unknown",
            stage: "rejected",
            detail: "invalid JSON",
          }),
        );
      }
      return;
    }

    const parsed = WorkerToRouterMessageSchema.safeParse(jsonObj);
    if (!parsed.success) {
      const candidateId =
        typeof jsonObj === "object" &&
        jsonObj !== null &&
        "messageId" in jsonObj &&
        typeof (jsonObj as { messageId: unknown }).messageId === "string"
          ? (jsonObj as { messageId: string }).messageId
          : "unknown";
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            messageId: newId("msg"),
            timestamp: new Date().toISOString(),
            type: "message.ack",
            targetMessageId: candidateId,
            stage: "rejected",
            detail: parsed.error.message,
          }),
        );
      }
      return;
    }

    try {
      if (parsed.data.type === "worker.register" && this.sockets.get(workerId)?.connToken !== connToken) return;
      const outcome = await this.router.handleWorkerMessage(
        workerId,
        parsed.data,
        this.registeredSockets.has(ws) ? connToken : undefined,
      );
      if (ws.readyState !== WebSocket.OPEN) return;

      if (isRegisterOutcome(outcome)) {
        if (this.sockets.get(workerId)?.connToken !== connToken) return;
        this.registeredSockets.add(ws);
        if(parsed.data.type==="worker.register")this.router.markConnectionRegistered(workerId,connToken,parsed.data.capabilities);
        ws.send(JSON.stringify(outcome.registered));
        for (const msg of outcome.outboundToPush) {
          if (ws.readyState === WebSocket.OPEN) {
            this.sendToWorker(workerId,msg);
          }
        }
        // Dispatch queued work only AFTER registered + reconcile messages are sent
        this.router.schedulePendingTasks();
      } else {
        ws.send(JSON.stringify(outcome));
      }
    } catch (err) {
      if (ws.readyState === WebSocket.OPEN && err instanceof RouterResultVerificationUnavailableError) {
        // The Worker SDK removes an envelope after any ACK, including rejected.
        // Close without acknowledging so durable replay keeps the original result.
        ws.close(1013, "retry result verification");
        return;
      }
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({
            messageId: newId("msg"),
            timestamp: new Date().toISOString(),
            type: "message.ack",
            targetMessageId: parsed.data.messageId,
            stage: "rejected",
            detail: err instanceof Error ? err.message : String(err),
          }),
        );
      }
    }
  }

  private async handleHttpRequest(
    req: http.IncomingMessage,
    res: http.ServerResponse,
  ): Promise<void> {
    const url = new URL(req.url ?? "/", "http://localhost");
    const method = req.method ?? "GET";

    if (method === "GET" && url.pathname === "/health") {
      sendJson(res, 200, {
        ok: true,
        serverInstanceId: this.router.serverInstanceId,
      });
      return;
    }

    const grantPath=/^\/api\/v1\/capability-grants\/tasks\/([^/]+)(?:\/([^/]+)(?:\/(revoke|check))?)?$/.exec(url.pathname);
    if(grantPath){
      res.setHeader("Cache-Control","no-store");
      if(!this.capabilityGrants){sendJson(res,404,{error:"not found"});return;}
      if(!this.isAuthorized(req,this.capabilityGrants.authToken)){sendJson(res,401,{error:"unauthorized"});return;}
      const actorId=this.capabilityGrants.operatorId;
      let taskId:string,id:string|undefined,body:unknown;
      try{
        taskId=decodeURIComponent(grantPath[1]);id=grantPath[2]?decodeURIComponent(grantPath[2]):undefined;
        if(method==="POST")body=await readJsonBody(req,16384);
      }catch{sendJson(res,400,{error:"invalid grant request"});return;}
      try{
        if(method==="POST"&&!id){
          const parsed=CapabilityGrantRequestSchema.safeParse(body);
          if(!parsed.success){sendJson(res,400,{error:"invalid grant request"});return;}
          sendJson(res,200,this.router.issueCapabilityGrant(taskId,parsed.data,actorId));return;
        }
        if(method==="GET"&&id&&!grantPath[3]){
          sendJson(res,200,this.router.getCapabilityGrant(taskId,id,actorId));return;
        }
        if(method==="POST"&&id&&grantPath[3]==="revoke"){
          const parsed=CapabilityGrantRevokeSchema.safeParse(body);
          if(!parsed.success){sendJson(res,400,{error:"invalid revoke request"});return;}
          sendJson(res,200,this.router.revokeCapabilityGrant(taskId,id,parsed.data,actorId));return;
        }
        if(method==="POST"&&id&&grantPath[3]==="check"){
          const parsed=CapabilityGrantCheckSchema.safeParse(body);
          if(!parsed.success){sendJson(res,400,{error:"invalid grant check"});return;}
          sendJson(res,200,this.router.checkCapabilityGrant(taskId,id,parsed.data,actorId));return;
        }
        sendJson(res,404,{error:"not found"});
      }catch(err){
        sendJson(res,err instanceof RouterNotFoundError?404:err instanceof RouterAuthError?403:
          err instanceof RouterConflictError?409:500,{error:"grant unavailable or conflicting"});
      }
      return;
    }

    const monetaryPath = /^\/api\/v1\/monetary-budget\/tasks\/([^/]+)(?:\/(authorizations|reservations|settlements)(?:\/([^/]+))?(?:\/(reconcile))?)?$/.exec(url.pathname);
    if (monetaryPath) {
      res.setHeader("Cache-Control", "no-store");
      if (!this.monetaryBudget) { sendJson(res, 404, { error: "not found" }); return; }
      if (!this.isAuthorized(req, this.monetaryBudget.authToken)) { sendJson(res, 401, { error: "unauthorized" }); return; }
      const actorId = this.monetaryBudget.operatorId;
      let rootTaskId: string;
      let sub: string | undefined;
      let third: string | undefined;
      let fourth: string | undefined;
      let body: unknown;
      try {
        rootTaskId = decodeURIComponent(monetaryPath[1]);
        sub = monetaryPath[2];
        third = monetaryPath[3] ? decodeURIComponent(monetaryPath[3]) : undefined;
        fourth = monetaryPath[4];
        if (method === "POST") body = await readJsonBody(req, 65_536);
      } catch {
        sendJson(res, 400, { error: "invalid monetary budget request" });
        return;
      }
      try {
        if (method === "GET" && !sub && !url.search) {
          sendJson(res, 200, this.router.getMonetaryBudgetDetails(rootTaskId));
          return;
        }
        if (method === "POST" && sub === "authorizations" && !third && !fourth) {
          const parsed = MonetaryAuthorizationReviseRequestSchema.safeParse(body);
          if (!parsed.success) { sendJson(res, 400, { error: "invalid monetary authorization revision" }); return; }
          const out = this.router.reviseMonetaryAuthorization(rootTaskId, parsed.data, actorId);
          sendJson(res, out.idempotent ? 200 : 201, out);
          return;
        }
        if (method === "POST" && sub === "authorizations" && third === "revoke" && !fourth) {
          const parsed = MonetaryAuthorizationRevokeRequestSchema.safeParse(body);
          if (!parsed.success) { sendJson(res, 400, { error: "invalid monetary authorization revocation" }); return; }
          sendJson(res, 200, this.router.revokeMonetaryAuthorization(rootTaskId, parsed.data, actorId));
          return;
        }
        if (method === "GET" && sub === "reservations" && third && !fourth && !url.search) {
          sendJson(res, 200, this.router.getMonetaryReservationOutcome(rootTaskId, third));
          return;
        }
        if (method === "POST" && sub === "reservations" && third && fourth === "reconcile") {
          const out = await this.router.reconcileMonetaryReservation(rootTaskId, third, actorId);
          const status =
            out.outcome === "indeterminate" || out.outcome === "provisional"
              ? 202
              : out.outcome === "conflict"
                ? 409
                : 200;
          sendJson(res, status, out);
          return;
        }
        if (method === "POST" && sub === "settlements" && !third && !fourth) {
          const parsed = MonetarySettlementRequestSchema.safeParse(body);
          if (!parsed.success) { sendJson(res, 400, { error: "invalid monetary settlement request" }); return; }
          const out = await this.router.settleMonetaryReservation(rootTaskId, parsed.data, actorId);
          const status =
            out.outcome === "indeterminate" || out.outcome === "provisional"
              ? 202
              : out.outcome === "conflict"
                ? 409
                : 200;
          sendJson(res, status, out);
          return;
        }
        sendJson(res, 404, { error: "not found" });
      } catch (err) {
        if (err instanceof RouterNotFoundError) sendJson(res, 404, { error: err.message });
        else if (err instanceof RouterAuthError) sendJson(res, 403, { error: err.message });
        else if (err instanceof RouterConflictError) sendJson(res, 409, { error: err.message });
        else sendJson(res, 500, { error: "monetary budget unavailable" });
      }
      return;
    }

    const dispatchRecovery = /^\/api\/v1\/dispatch-recovery\/tasks\/([^/]+)$/.exec(url.pathname);
    if (dispatchRecovery) {
      res.setHeader("Cache-Control","no-store");
      if (!this.dispatchRecovery) { sendJson(res,404,{error:"not found"}); return; }
      if (!this.isAuthorized(req,this.dispatchRecovery.authToken)) {
        sendJson(res,401,{error:"unauthorized"}); return;
      }
      if (method!=="POST" || url.search) { sendJson(res,404,{error:"not found"}); return; }
      let taskId: string, body: unknown;
      try { taskId=decodeURIComponent(dispatchRecovery[1]); body=await readJsonBody(req,8192); }
      catch { sendJson(res,400,{error:"invalid recovery request"}); return; }
      const parsed=RecoverDispatchRejectionRequestSchema.safeParse(body);
      if (!parsed.success || !taskId || taskId.length>160) {
        sendJson(res,400,{error:"invalid recovery request"}); return;
      }
      try {
        sendJson(res,200,this.router.recoverDispatchRejection(taskId,parsed.data,this.dispatchRecovery.operatorId));
      } catch (err) {
        if (err instanceof RouterConflictError) sendJson(res,409,{error:"dispatch rejection recovery conflict"});
        else sendJson(res,500,{error:"dispatch recovery unavailable"});
      }
      return;
    }

    const recovery = /^\/api\/v1\/recovery\/tasks\/([^/]+)\/attempts\/([^/]+)(?:\/(verify|adopt))?$/.exec(url.pathname);
    if (recovery) {
      res.setHeader("Cache-Control", "no-store");
      if (!this.resultRecovery) {
        sendJson(res, 404, { error: "not found" });
        return;
      }
      if (!this.isAuthorized(req, this.resultRecovery.authToken)) {
        sendJson(res, 401, { error: "unauthorized" });
        return;
      }
      try {
        let taskId: string, attemptId: string;
        try { taskId = decodeURIComponent(recovery[1]); attemptId = decodeURIComponent(recovery[2]); }
        catch { sendJson(res, 400, { error: "invalid recovery assignment" }); return; }
        if (url.search) { sendJson(res, 400, { error: "unexpected recovery query" }); return; }
        const action = recovery[3];
        if (method === "GET" && !action) {
          sendJson(res, 200, this.router.getDeliveredResultRecoveryForOperator(taskId,attemptId,this.resultRecovery.operatorId));
          return;
        }
        if (method === "POST" && action) {
          let body: unknown;
          try { body = await readJsonBody(req, 8_192); }
          catch { sendJson(res, 400, { error: "invalid recovery body" }); return; }
          if (action === "verify") {
            const parsed = VerifyDeliveredResultRequestSchema.safeParse(body);
            if (!parsed.success) { sendJson(res, 400, { error: "invalid verification request" }); return; }
            const record = await this.router.verifyDeliveredResult(taskId, attemptId, parsed.data, this.resultRecovery.operatorId);
            sendJson(res, record.status === "pending" ? 202 : 200, record);
            return;
          }
          const parsed = AdoptDeliveredResultRequestSchema.safeParse(body);
          if (!parsed.success) { sendJson(res, 400, { error: "invalid adoption request" }); return; }
          const record = this.router.adoptDeliveredResult(taskId, attemptId, parsed.data, this.resultRecovery.operatorId);
          sendJson(res, 200, record);
          return;
        }
        sendJson(res, 404, { error: "not found" });
      } catch (err) {
        if (err instanceof RouterNotFoundError) sendJson(res, 404, { error: err.message });
        else if (err instanceof RouterConflictError) sendJson(res, 409, { error: err.message });
        else sendJson(res, 500, { error: "delivered result recovery unavailable" });
      }
      return;
    }

    if (!this.isAuthorized(req)) {
      sendJson(res, 401, { error: "unauthorized" });
      return;
    }

    try {
      // POST /api/v1/workers/:workerId/sync
      const syncMatch = /^\/api\/v1\/workers\/([^/]+)\/sync$/.exec(
        url.pathname,
      );
      if (method === "POST" && syncMatch) {
        const workerId = decodeURIComponent(syncMatch[1]);
        const body = await readJsonBody(req);
        const parsed = WorkerSyncRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.syncWorker(workerId, parsed.data);
        this.router.withProtectedDispatchEgress(out.pendingMessages,workerId,current=>{
          sendJson(res,200,{...out,pendingMessages:current});
          for (const msg of current) this.router.markOutboundSent(msg.messageId);
        });
        return;
      }

      const adviceMatch = /^\/api\/v1\/workers\/([^/]+)\/tasks\/([^/]+)\/attempts\/([^/]+)\/advice$/.exec(url.pathname);
      if (method === "GET" && adviceMatch) {
        res.setHeader("Cache-Control", "no-store");
        const [rawVersion, ...extraVersions] = url.searchParams.getAll("inputVersion");
        const version = Number(rawVersion);
        if (!rawVersion || !/^[1-9]\d*$/.test(rawVersion) || !Number.isSafeInteger(version) ||
            extraVersions.length > 0 || [...url.searchParams.keys()].some((key) => key !== "inputVersion")) {
          sendJson(res, 400, { error: "only one positive inputVersion is allowed" });
          return;
        }
        let ids: string[];
        try { ids = adviceMatch.slice(1).map(decodeURIComponent); }
        catch { sendJson(res, 400, { error: "invalid assignment path" }); return; }
        const [workerId, taskId, attemptId] = ids;
        try {
          const out = await this.router.getWorkerAttemptAdvice(workerId, taskId, attemptId, version);
          sendJson(res, 200, out);
        } catch (err) {
          const status = err instanceof RouterAuthError ? 403 : err instanceof RouterNotFoundError ? 404 :
            err instanceof RouterConflictError ? 409 : 500;
          sendJson(res, status, { error: status === 403 ? "worker not allowed" :
            status === 404 ? "assignment not found" :
            status === 409 ? "assignment is no longer current or executable" : "advice unavailable" });
        }
        return;
      }

      const originalMatch = /^\/api\/v1\/workers\/([^/]+)\/tasks\/([^/]+)\/attempts\/([^/]+)\/original$/.exec(url.pathname);
      if (method === "GET" && originalMatch) {
        res.setHeader("Cache-Control", "no-store");
        const q = url.searchParams;
        const inputVersion = Number(q.get("inputVersion")), revision = Number(q.get("revision"));
        const requestId = q.get("requestId");
        if ([...q].length !== 3 || !requestId || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(requestId) ||
            !Number.isSafeInteger(inputVersion) || !Number.isSafeInteger(revision) ||
            revision < 1 || revision > inputVersion || q.get("revision") !== String(revision) ||
            q.get("inputVersion") !== String(inputVersion)) {
          sendJson(res, 400, { error: "Invalid original input query" });
          return;
        }
        try {
          const [workerId, taskId, attemptId] = originalMatch.slice(1).map(decodeURIComponent);
          const original = this.router.getWorkerOriginal(workerId, taskId, attemptId, inputVersion, revision);
          sendJson(res, 200, { workerId, taskId, attemptId, inputVersion, requestId, original });
        } catch {
          sendJson(res, 409, { error: "Original input unavailable" });
        }
        return;
      }

      const authCheckMatch = /^\/api\/v1\/workers\/([^/]+)\/tasks\/([^/]+)\/attempts\/([^/]+)\/authorization$/.exec(url.pathname);
      if (method === "GET" && authCheckMatch) {
        res.setHeader("Cache-Control", "no-store");
        const [rawVersion, ...extraVersions] = url.searchParams.getAll("inputVersion");
        const [rawRequestId, ...extraRequestIds] = url.searchParams.getAll("requestId");
        const version = Number(rawVersion);
        if (
          !rawVersion || !/^[1-9]\d*$/.test(rawVersion) || !Number.isSafeInteger(version) ||
          extraVersions.length > 0 ||
          !rawRequestId || !/^[A-Za-z0-9_.:-]{8,128}$/.test(rawRequestId) ||
          extraRequestIds.length > 0 ||
          [...url.searchParams.keys()].some((key) => key !== "inputVersion" && key !== "requestId")
        ) {
          sendJson(res, 400, { error: "one positive inputVersion and one valid requestId are required" });
          return;
        }
        let ids: string[];
        try { ids = authCheckMatch.slice(1).map(decodeURIComponent); }
        catch { sendJson(res, 400, { error: "invalid assignment path" }); return; }
        const [workerId, taskId, attemptId] = ids;
        try {
          const out = await this.router.recheckWorkerAttemptAuthorization(workerId, taskId, attemptId, version, rawRequestId);
          sendJson(res, 200, out);
        } catch (err) {
          const status = err instanceof RouterAuthError ? 403 : err instanceof RouterNotFoundError ? 404 :
            err instanceof RouterConflictError ? 409 : 500;
          sendJson(res, status, { error: status === 403 ? "worker not allowed" :
            status === 404 ? "assignment not found" :
            status === 409 ? "assignment is no longer current or pre-start executable" : "authorization check unavailable" });
        }
        return;
      }

      // POST /api/v1/workers/:workerId/messages
      const msgMatch = /^\/api\/v1\/workers\/([^/]+)\/messages$/.exec(
        url.pathname,
      );
      if (method === "POST" && msgMatch) {
        const workerId = decodeURIComponent(msgMatch[1]);
        const body = await readJsonBody(req);
        const parsed = WorkerToRouterMessageSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.handleWorkerMessage(
          workerId,
          parsed.data,
        );
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/events
      if (method === "POST" && url.pathname === "/api/v1/events") {
        const body = await readJsonBody(req);
        const parsed = IngestEventRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.ingestEvent(parsed.data);
        sendJson(res, out.duplicate || out.coalesced ? 200 : 201, out);
        return;
      }

      // GET /api/v1/tasks
      if (method === "GET" && url.pathname === "/api/v1/tasks") {
        const tasks = this.router.store.listTasks();
        sendJson(res, 200, { tasks });
        return;
      }

      // GET /api/v1/tasks/:taskId/child-starts/:operationId?inputVersion=N
      const startReceiptMatch = /^\/api\/v1\/tasks\/([^/]+)\/child-starts\/([^/]+)$/.exec(url.pathname);
      if (method === "GET" && startReceiptMatch) {
        res.setHeader("Cache-Control","no-store");
        const versions = url.searchParams.getAll("inputVersion");
        const version = Number(versions[0]);
        if (versions.length !== 1 || !Number.isSafeInteger(version) || version < 1) {
          sendJson(res,400,{error:"positive inputVersion required"}); return;
        }
        sendJson(res,200,this.router.childStartOutcome(decodeURIComponent(startReceiptMatch[1]),version,decodeURIComponent(startReceiptMatch[2])));
        return;
      }

      // GET /api/v1/tasks/:taskId
      const taskGetMatch = /^\/api\/v1\/tasks\/([^/]+)$/.exec(url.pathname);
      if (method === "GET" && taskGetMatch) {
        const taskId = decodeURIComponent(taskGetMatch[1]);
        const task = this.router.store.getTask(taskId);
        if (!task) {
          sendJson(res, 404, { error: "task not found" });
          return;
        }
        sendJson(res, 200, {
          task,
          dispatchWait: this.router.describeDispatchWait(task),
          ...this.router.describeTaskRework(taskId),
          ...this.router.describeCapabilityGrants(taskId),
          ...this.router.describeTaskContinuation(taskId),
          ...this.router.describeTaskMonetaryBudget(taskId),
          ...this.router.describeGoalOwner(taskId),
          ...this.router.describeGoalParentHandoffs(taskId),
          ...this.router.describeGoalParentNativeHandoffs(taskId),
          ...this.router.describeChildWork(taskId),
          attempts: this.router.store.listAttemptsByTask(taskId),
          artifacts: this.router.store.listArtifactsByTask(taskId),
          messages: this.router.store.listMessagesByTask(taskId).map(row => {
            if (!["attempt.status","attempt.query_response","attempt.result"].includes(row.msgType)) return row;
            try {
              const payload=JSON.parse(row.payloadJson);
              const marker=payload.decodeFailureReceipt;
              if (marker?.nativeReason || marker?.nativeOperation || payload.kind==="unresolved_result" ||
                  (row.attemptId && this.router.store.getDeliveredResultRecovery?.(row.attemptId)?.binding.nativeReason)) {
                return {...row,detail:null,payloadJson:JSON.stringify({type:row.msgType,summary:"Native result under protected review"})};
              }
            } catch { /* non-JSON legacy row */ }
            return row;
          }),
          notifications: this.router.store.listNotificationsByTask(taskId),
          decisions: this.router.store.listDecisionsByTask(taskId),
        });
        return;
      }

      // POST /api/v1/tasks/:taskId/input
      const inputMatch = /^\/api\/v1\/tasks\/([^/]+)\/input$/.exec(
        url.pathname,
      );
      if (method === "POST" && inputMatch) {
        const taskId = decodeURIComponent(inputMatch[1]);
        const body = await readJsonBody(req);
        const parsed = AppendTaskInputRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.appendUserInput(taskId, parsed.data);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/cancel
      const cancelMatch = /^\/api\/v1\/tasks\/([^/]+)\/cancel$/.exec(
        url.pathname,
      );
      if (method === "POST" && cancelMatch) {
        const taskId = decodeURIComponent(cancelMatch[1]);
        const body = await readJsonBody(req);
        const parsed = CancelTaskRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = this.router.requestCancel(taskId, parsed.data.reason);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/reconcile
      const reconcileMatch = /^\/api\/v1\/tasks\/([^/]+)\/reconcile$/.exec(
        url.pathname,
      );
      if (method === "POST" && reconcileMatch) {
        const taskId = decodeURIComponent(reconcileMatch[1]);
        const body = await readJsonBody(req);
        const parsed = ReconcileAttemptRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.reconcileAttemptWithEvidence(
          taskId,
          parsed.data,
        );
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/reverify
      const reverifyMatch = /^\/api\/v1\/tasks\/([^/]+)\/reverify$/.exec(
        url.pathname,
      );
      if (method === "POST" && reverifyMatch) {
        const taskId = decodeURIComponent(reverifyMatch[1]);
        const body = await readJsonBody(req);
        const parsed = ReverifyAttemptRequestSchema.passthrough().safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.reverifyAttempt(taskId, parsed.data);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/approve
      const approveMatch = /^\/api\/v1\/tasks\/([^/]+)\/approve$/.exec(
        url.pathname,
      );
      if (method === "POST" && approveMatch) {
        const taskId = decodeURIComponent(approveMatch[1]);
        const body = await readJsonBody(req);
        const parsed = ApproveTaskRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = await this.router.approveTask(taskId, parsed.data);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/revoke
      const revokeMatch = /^\/api\/v1\/tasks\/([^/]+)\/revoke$/.exec(
        url.pathname,
      );
      if (method === "POST" && revokeMatch) {
        const taskId = decodeURIComponent(revokeMatch[1]);
        const body = await readJsonBody(req);
        const parsed = RevokePermissionRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = this.router.revokePermission(taskId, parsed.data);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/retry
      const retryMatch = /^\/api\/v1\/tasks\/([^/]+)\/retry$/.exec(
        url.pathname,
      );
      if (method === "POST" && retryMatch) {
        const taskId = decodeURIComponent(retryMatch[1]);
        const body = await readJsonBody(req);
        const parsed = RetryTaskRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = this.router.retryTask(taskId, parsed.data);
        sendJson(res, 200, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/rebind
      const rebindMatch = /^\/api\/v1\/tasks\/([^/]+)\/rebind$/.exec(
        url.pathname,
      );
      if (method === "POST" && rebindMatch) {
        const taskId = decodeURIComponent(rebindMatch[1]);
        const body = await readJsonBody(req);
        const parsed = RebindTaskRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = this.router.rebindTask(taskId, parsed.data);
        sendJson(res, out.idempotent ? 200 : 201, out);
        return;
      }

      // POST /api/v1/tasks/:taskId/child-plan/start-grants
      const grantMatch = /^\/api\/v1\/tasks\/([^/]+)\/child-plan\/start-grants$/.exec(
        url.pathname,
      );
      if (method === "POST" && grantMatch) {
        const taskId = decodeURIComponent(grantMatch[1]);
        const body = await readJsonBody(req);
        const parsed = GrantChildPlanStartsRequestSchema.safeParse(body);
        if (!parsed.success) {
          sendJson(res, 400, { error: parsed.error.flatten() });
          return;
        }
        const out = this.router.grantChildPlanStarts(taskId, parsed.data);
        sendJson(res, out.idempotent ? 200 : 201, out);
        return;
      }

      sendJson(res, 404, { error: "not found" });
    } catch (err) {
      if (err instanceof RouterAuthError) {
        sendJson(res, 403, { error: err.message });
      } else if (err instanceof RouterNotFoundError) {
        sendJson(res, 404, { error: err.message });
      } else if (err instanceof RouterConflictError) {
        sendJson(res, 409, { error: err.message });
      } else if (err instanceof RouterResultVerificationUnavailableError) {
        sendJson(res, 503, { error: err.message });
      } else {
        sendJson(res, 500, {
          error: err instanceof Error ? err.message : String(err),
        });
      }
    }
  }
}

function isRegisterOutcome(
  val: unknown,
): val is RegisterWorkerOutcome {
  return (
    typeof val === "object" &&
    val !== null &&
    "registered" in val &&
    "outboundToPush" in val
  );
}

function sendJson(
  res: http.ServerResponse,
  statusCode: number,
  body: unknown,
): void {
  const payload = JSON.stringify(body);
  res.statusCode = statusCode;
  res.setHeader("Content-Type", "application/json");
  res.end(payload);
}

async function readJsonBody(req: http.IncomingMessage, maxBytes = Infinity): Promise<unknown> {
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    bytes += buffer.byteLength;
    if (bytes > maxBytes) { req.resume(); throw new Error("request body too large"); }
    chunks.push(buffer);
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  return JSON.parse(raw);
}
