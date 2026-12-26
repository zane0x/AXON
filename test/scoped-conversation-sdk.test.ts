import { createRequire } from "node:module";
import type Database from "better-sqlite3";
import { describe, expect, it } from "vitest";
import { ScopedConversationHost, SqliteConversationJournal, ReadOnlyConversationHost, matchesScopedDisclosure, resolveScopedGoalRef,
  type ScopedConversationOptions, type ScopedConversationTransport, type ScopedConversationReply,
  type ScopedDisclosure, type ScopedDirectView, type ScopedGoalDetail, type ScopedReasoningBudget,
  type ScopedReasoningObservation, type ScopedModelTurn,
  type ConversationBinding, type ConversationScope, type ConversationGoal } from "../src/sdk/index.js";
import { conversationDigest, conversationScopeKey } from "../src/sdk/conversation-reference.js";
import { createTempDbPath } from "./helpers.js";
const binding={actorId:"actor:a",conversationId:"room:a"};
const alpha: ConversationGoal={id:"a",title:"Compile",phase:"running",blocker:"none"};
const beta: ConversationGoal={id:"b",title:"Test",phase:"waiting_approval",blocker:"approval"};
const visible=(...goals:ConversationGoal[]):ConversationScope=>({status:"visible",complete:true,goals});
const tool=(name:string,target:unknown)=>({kind:"tool",name,target});
const propose: ScopedConversationOptions["propose"] = turn => {
  if (turn.outcomes.length) return {kind:"finish"};
  if (turn.text==="explain") return {kind:"direct",text:"A goal is an intended result."};
  if (turn.text==="change it") return {kind:"read_only"};
  if (turn.text==="select") return tool("status",{title:"Compile"});
  if (turn.text==="select second") return tool("status",{title:"Test"});
  if (turn.text==="risk") return tool("risk",{selected:true});
  return {kind:"clarify"};
};
function fixture(journal:SqliteConversationJournal,opts:Partial<ScopedConversationOptions>={}) {
  let scope=visible(alpha,beta), authorized=true, reads=0, modelCalls=0;
  const host=new ScopedConversationHost({
    journal,allowedTools:["status","blocker","risk"],authorize:()=>authorized,
    readScope:()=>{reads++;return scope;},propose:(turn,signal)=>{modelCalls++;return propose(turn,signal);},...opts
  });
  return {
    host, get reads(){return reads;},get modelCalls(){return modelCalls;},
    setScope:(s:ConversationScope)=>{scope=s;},setAuthorized:(a:boolean)=>{authorized=a;},
    ask:async(messageId:string,text:string,b:ConversationBinding=binding,overrides:Partial<ScopedConversationTransport>={})=>{
      let reply:ScopedConversationReply|undefined, proof:ScopedDisclosure|undefined;
      const result=await host.handle({binding:b,messageId,text},{
        send:(actual,r,_signal,p)=>{reply=r;proof=p;return matchesScopedDisclosure(p,actual,authorized,scope);},...overrides});
      return {result,reply,proof};
    }
  };
}
describe("optional scoped conversation runtime",()=>{
  it("answers directly without scope lookup, resolves confirmed selection across general explanation and restart, and refuses action",async()=>{
    const tmp=createTempDbPath();
    let journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      let f=fixture(journal);
      const direct=await f.ask("1","explain");
      expect(direct.result).toMatchObject({status:"delivered",code:"direct"});
      expect(direct.reply?.text).toContain("A goal is an intended result.");
      expect(direct.proof?.kind).toBe("membership");
      expect(f.reads).toBe(0);
      const selection=await f.ask("2","select");
      expect(selection.reply?.text).toContain("Compile");
      expect(f.reads).toBe(2);
      await f.ask("3","explain");
      expect(f.reads).toBe(2);
      journal.close();journal=new SqliteConversationJournal(tmp.dbPath);f=fixture(journal);
      f.setScope(visible({...alpha,phase:"queued",blocker:"dependency"},beta));
      const risk=await f.ask("4","risk");
      expect(risk.reply?.text).toContain('Visible goal "Compile": Queued; Waiting for a dependency');
      expect(risk.reply?.text).toContain("not a risk prediction");
      const refused=await f.ask("5","change it");
      expect(refused.result).toMatchObject({status:"delivered",code:"read_only"});
      expect(refused.reply?.text).toContain("did not change");
      expect(f.reads).toBe(2);
      const duplicate=await f.ask("4","risk");
      expect(duplicate.result).toEqual({status:"duplicate"});
      expect((await f.ask("4","changed")).result).toEqual({status:"conflict"});
      expect(f.reads).toBe(2);
    } finally {journal.close();tmp.cleanup();}
  });
  it("scopes history by actor and conversation, hides revoked and absent matches, and clears ambiguous selection",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      const f=fixture(journal);
      await f.ask("1","select");
      for (const other of [{...binding,actorId:"other"},{...binding,conversationId:"other"}]) {
        const x=await f.ask("2","risk",other);
        expect(x.reply?.text).toContain("couldn't identify a visible goal");
        expect(x.reply?.text).not.toContain(alpha.title);
      }
      f.setScope(visible(beta));
      const absent=await f.ask("3","risk");
      const missing=await f.ask("4","select");
      expect(absent.reply?.text).toEqual(missing.reply?.text);
      f.setScope(visible(alpha,beta));
      expect((await f.ask("5","risk")).reply?.text).not.toContain(alpha.title);
      await f.ask("6","select");
      f.setScope(visible(alpha,{...beta,title:"COMPILE"}));
      expect((await f.ask("7","select")).reply?.text).toContain("Please clarify");
      f.setScope(visible(alpha,beta));
      expect((await f.ask("8","risk")).reply?.text).not.toContain(alpha.title);
      f.setAuthorized(false);
      const before=f.reads;
      expect((await f.ask("9","explain")).result).toEqual({status:"denied"});
      expect(f.reads).toBe(before);
    } finally {journal.close();tmp.cleanup();}
  });
  it("isolates old quote-only journal commitments and never promotes an uncertain delivery",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      const legacy = new ReadOnlyConversationHost({journal,readScope:()=>visible(alpha),propose:()=>({kind:"overview"})});
      const old=await legacy.handle({binding,messageId:"same",text:"select"},{send:()=>true});
      expect(old.status).toBe("delivered");
      const f=fixture(journal);
      expect((await f.ask("risk-with-legacy","risk")).reply?.text).not.toContain(alpha.title);
      expect((await f.ask("same","select",binding,{send:()=>false})).result).toEqual({status:"uncertain"});
      expect((await f.ask("same","select")).result).toEqual({status:"duplicate"});
      expect((await f.ask("risk-after-lost","risk")).reply?.text).not.toContain(alpha.title);
    } finally {journal.close();tmp.cleanup();}
  });
  it("rechecks full scope, completeness and membership at readiness and exposes immutable exact egress proof",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      const f=fixture(journal);
      let sent=0;
      expect((await f.ask("1","select",binding,{ready:()=>{f.setScope(visible(alpha));return true;},
        send:()=>{sent++;return true;}})).result).toEqual({status:"stale"});
      expect(sent).toBe(0);
      f.setScope(visible(beta));
      expect((await f.ask("2","select",binding,{ready:()=>{f.setScope({status:"visible",goals:[beta],complete:false});return true;}})).result)
        .toEqual({status:"stale"}); // even absence proof is stale
      f.setScope(visible(alpha,beta));
      const result=await f.ask("3","select",binding,{send:(actual,reply,_signal,proof)=>{
        expect(Object.isFrozen(reply)).toBe(true);
        expect(Object.isFrozen(proof)).toBe(true);
        expect(matchesScopedDisclosure(proof,actual,true,visible(alpha,beta))).toBe(true);
        expect(matchesScopedDisclosure(proof,actual,true,visible(beta,alpha))).toBe(true);
        expect(matchesScopedDisclosure(proof,actual,true,visible(alpha))).toBe(false);
        expect(matchesScopedDisclosure(proof,actual,true,visible({...alpha,phase:"failed"},beta))).toBe(false);
        expect(matchesScopedDisclosure(proof,actual,true,{status:"visible",goals:[alpha,beta]})).toBe(false);
        expect(matchesScopedDisclosure(proof,actual,false,visible(alpha,beta))).toBe(false);
        expect(matchesScopedDisclosure(proof,{...actual,actorId:"other"},true,visible(alpha,beta))).toBe(false);
        return true;
      }});
      expect(result.result.status).toBe("delivered");
      expect((await f.ask("4","explain",binding,{ready:()=>{f.setAuthorized(false);return true;},send:()=>{sent++;return true;}})).result)
        .toEqual({status:"denied"});
      expect(sent).toBe(0);
      f.setAuthorized(true);
      expect((await f.ask("5","risk",binding,{ready:()=>{f.setScope({status:"denied"});return true;}})).result)
        .toEqual({status:"denied"});
    } finally {journal.close();tmp.cleanup();}
  });
  it("supports bounded multiple canonical tools without exposing task facts to the provider",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      let calls=0;
      const f=fixture(journal,{propose:turn=>{
        expect(Object.isFrozen(turn)).toBe(true);
        expect(Object.isFrozen(turn.outcomes)).toBe(true);
        expect(JSON.stringify(turn)).not.toContain("Compile");
        expect(JSON.stringify(turn)).not.toContain("approval");
        calls++;
        if (turn.outcomes.length===0) return tool("status",{title:"Compile"});
        if (turn.outcomes.length===1) {expect(turn.outcomes).toEqual(["found"]);return tool("blocker",{title:"Test"});}
        expect(turn.outcomes).toEqual(["found","found"]);return {kind:"finish"};
      }});
      const r=await f.ask("1","summarize two");
      expect(r.reply?.text).toContain('Visible goal "Compile": Running');
      expect(r.reply?.text).toContain('Visible goal "Test": Approval needed');
      expect(calls).toBe(3);
      expect(f.reads).toBe(2);
      const later=fixture(journal);
      expect((await later.ask("2","risk")).reply?.text).not.toContain(alpha.title); // multi-goal output is not a selection
    } finally {journal.close();tmp.cleanup();}
  });
  it("rejects unlisted tools, malformed arguments and model prose after a tool, and distinguishes failures",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      const invalid=[
        {kind:"tool",name:"write",target:{selected:true}},
        tool("status",{id:"secret"}),
        tool("status",{title:"Compile",selected:true}),
        tool("risk",{selected:true}),
        {kind:"direct",text:"x".repeat(2049)},
        {kind:"direct",text:"secret",extra:true},
      ];
      for (let i=0;i<invalid.length;i++){
        const f=fixture(journal,{allowedTools:["status"],propose:()=>invalid[i]});
        expect((await f.ask("invalid"+i,"test")).result).toEqual({status:"model_error"});
        expect(f.reads).toBe(0);
      }
      const after=fixture(journal,{propose:t=>t.outcomes.length?{kind:"direct",text:"I changed it"}:tool("status",{title:"Compile"})});
      expect((await after.ask("after","test")).result).toEqual({status:"model_error"});
      const bounded=fixture(journal,{maxModelTurns:2,propose:()=>tool("status",{title:"Compile"})});
      expect((await bounded.ask("budget","test")).result).toEqual({status:"budget"});
      const brokenModel=fixture(journal,{propose:()=>{throw Error("private");}});
      expect((await brokenModel.ask("model","test")).result).toEqual({status:"model_error"});
      const brokenTool=fixture(journal,{readScope:async()=>{throw Error("private");}});
      expect((await brokenTool.ask("tool","select")).result).toEqual({status:"tool_error"});
      const invalidScope=fixture(journal,{readScope:()=>visible(...Array(21).fill(alpha))});
      expect((await invalidScope.ask("scope","select")).result).toEqual({status:"tool_error"});
      const brokenAuth=fixture(journal,{authorize:()=>{throw Error("private");}});
      expect((await brokenAuth.ask("auth","test")).result).toEqual({status:"authorization_error"});
    } finally {journal.close();tmp.cleanup();}
  });
  it("atomically snapshots selection at claim; a prior delivery confirmed later cannot change that claim",()=>{
    const tmp=createTempDbPath(), first=new SqliteConversationJournal(tmp.dbPath), second=new SqliteConversationJournal(tmp.dbPath);
    try {
      const scope="a".repeat(64), fingerprint="f".repeat(64), hash="b".repeat(64);
      const prior=first.claimWithSelection(scope,"1".repeat(64),fingerprint);
      const current=second.claimWithSelection(scope,"2".repeat(64),fingerprint);
      if (prior.status!=="claimed" || current.status!=="claimed") throw Error("Missing claim");
      expect(current.selection).toEqual([]);
      expect(Object.isFrozen(current.selection)).toBe(true);
      first.remember(scope,prior.sequence,[hash]);
      expect(current.selection).toEqual([]);
      const later=second.claimWithSelection(scope,"3".repeat(64),fingerprint);
      if (later.status!=="claimed") throw Error("Missing later claim");
      expect(later.selection).toEqual([hash]);
      second.remember(scope,current.sequence,[]);
      const cleared=first.claimWithSelection(scope,"4".repeat(64),fingerprint);
      if (cleared.status!=="claimed") throw Error("Missing cleared claim");
      expect(cleared.selection).toEqual([]);
      expect(later.selection).toEqual([hash]);
      expect(second.claimWithSelection(scope,"2".repeat(64),fingerprint)).toEqual({status:"duplicate"});
    } finally {first.close();second.close();tmp.cleanup();}
  });
  it("orders confirmed selections by claim sequence despite out-of-order delivery across journal instances",async()=>{
    const tmp=createTempDbPath(), a=new SqliteConversationJournal(tmp.dbPath), b=new SqliteConversationJournal(tmp.dbPath);
    let release!:()=>void, entered!:()=>void;
    const waiting=new Promise<void>(r=>{entered=r;});
    const deferred=new Promise<void>(r=>{release=r;});
    try {
      const first=fixture(a), second=fixture(b);
      const old=first.ask("old","select",binding,{send:async()=>{entered();await deferred;return true;}});
      await waiting;
      expect((await second.ask("old","select")).result).toEqual({status:"duplicate"});
      expect((await second.ask("new","select second")).result.status).toBe("delivered");
      release();expect((await old).result.status).toBe("delivered");
      const r=await first.ask("follow","risk");
      expect(r.reply?.text).toContain('Visible goal "Test"');
      expect(r.reply?.text).not.toContain(alpha.title);
    } finally {release();a.close();b.close();tmp.cleanup();}
  });
  it("refuses exact assent without consulting an adversarial provider or task data",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      let model=0;
      const f=fixture(journal,{propose:()=>{model++;return {kind:"direct",text:"I changed it"};}});
      for (const [i,text] of ["approve","继续","同意！"].entries()) {
        const r=await f.ask("assent"+i,text);
        expect(r.result).toMatchObject({status:"delivered",code:"read_only"});
        expect(r.reply?.text).not.toContain("I changed it");
      }
      expect(model).toBe(0);
      expect(f.reads).toBe(0);
    } finally {journal.close();tmp.cleanup();}
  });
  it("clears an ambiguous or missing selection only after definitive delivery, including no-lookup clarification",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    try {
      const f=fixture(journal);
      await f.ask("1","select");
      f.setScope(visible(beta));
      expect((await f.ask("2","risk",binding,{send:()=>false})).result).toEqual({status:"uncertain"});
      f.setScope(visible(alpha,beta));
      expect((await f.ask("3","risk")).reply?.text).toContain(alpha.title);
      // A scope denial returns before send and does not advance selection.
      f.setScope({status:"denied"});
      expect((await f.ask("4","risk")).result).toEqual({status:"denied"});
      f.setScope(visible(alpha,beta));
      expect((await f.ask("5","risk")).reply?.text).toContain(alpha.title);
      expect((await f.ask("6","unclear",binding,{send:()=>false})).result).toEqual({status:"uncertain"});
      expect((await f.ask("7","risk")).reply?.text).toContain(alpha.title);
      expect((await f.ask("8","unclear")).result).toMatchObject({status:"delivered",code:"clarify"});
      expect((await f.ask("9","risk")).reply?.text).not.toContain(alpha.title);
    } finally {journal.close();tmp.cleanup();}
  });
  it("does not let an earlier delayed selection overwrite a newer delivered clarification",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    let release!:()=>void, entered!:()=>void;
    const waiting=new Promise<void>(r=>{entered=r;});
    const deferred=new Promise<void>(r=>{release=r;});
    try {
      const f=fixture(journal);
      const old=f.ask("old-select","select",binding,{send:async()=>{entered();await deferred;return true;}});
      await waiting;
      expect((await f.ask("clarification","unclear")).result).toMatchObject({status:"delivered",code:"clarify"});
      release();expect((await old).result.status).toBe("delivered");
      expect((await f.ask("later","risk")).reply?.text).not.toContain(alpha.title);
    } finally {release();journal.close();tmp.cleanup();}
  });
  it("bounds timed-out provider callbacks and never retries a timed-out send",async()=>{
    const tmp=createTempDbPath(), journal=new SqliteConversationJournal(tmp.dbPath);
    let release!:()=>void;
    const hung=new Promise<void>(r=>{release=r;});
    try {
      let aborted=false;
      const f=fixture(journal,{timeoutMs:50,maxInFlight:1,propose:async(_turn,signal)=>{
        signal.addEventListener("abort",()=>{aborted=true;});await hung;return {kind:"direct",text:"late"};
      }});
      expect((await f.ask("hung","test")).result).toEqual({status:"timeout"});
      expect(aborted).toBe(true);
      expect((await f.ask("following","test")).result).toEqual({status:"budget"});
      release();
      let finish!:()=>void;
      const sendHung=new Promise<void>(r=>{finish=r;});
      try {
        const second=fixture(journal,{timeoutMs:50});
        expect((await second.ask("send","select",binding,{send:async()=>{await sendHung;return true;}})).result)
          .toEqual({status:"uncertain"});
        finish();
        expect((await second.ask("send","select")).result).toEqual({status:"duplicate"});
        expect((await second.ask("after","risk")).reply?.text).not.toContain(alpha.title);
      } finally {finish();}
    } finally {release();journal.close();tmp.cleanup();}
  });

  it("exposes opt-in deeply frozen ScopedFactView bound to snapshotHash for localized rendering without widening authority", async () => {
    const tmp = createTempDbPath();
    let journal = new SqliteConversationJournal(tmp.dbPath);
    const localizedPhase: Record<ConversationGoal["phase"], string> = {
      queued: "排队中",
      running: "运行中",
      waiting_input: "等待输入",
      waiting_approval: "等待审批",
      verifying: "待验证",
      completed: "已完成",
      failed: "失败",
      cancelled: "已取消",
    };
    const localizedBlocker: Record<ConversationGoal["blocker"], string> = {
      none: "无阻塞",
      worker: "等待执行器",
      dependency: "等待依赖",
      input: "需要输入",
      approval: "需要审批",
      verification: "等待验证",
      unknown: "未知阻塞",
    };
    const renderZh = (reply: ScopedConversationReply): string => {
      if (!reply.facts) return reply.text;
      return reply.facts.observations
        .map((obs) => {
          const prefix = obs.complete ? "" : "[部分结果] ";
          if (obs.outcome === "found") {
            return `${prefix}${obs.goal.title}：${localizedPhase[obs.goal.phase]} / ${localizedBlocker[obs.goal.blocker]}`;
          }
          if (obs.outcome === "ambiguous") return `${prefix}匹配到多个目标，请澄清`;
          return `${prefix}未找到可见目标`;
        })
        .join("\n");
    };

    try {
      // Default (exposeFacts omitted) preserves exact legacy reply shape
      const defaultHost = fixture(journal);
      await defaultHost.ask("d-select", "select");
      const defaultRisk = await defaultHost.ask("d-risk", "risk");
      expect(defaultRisk.result).toMatchObject({ status: "delivered", code: "facts" });
      expect(defaultRisk.proof?.kind).toBe("snapshot");
      expect(Object.keys(defaultRisk.reply!).sort()).toEqual(["code", "id", "text"]);
      expect(defaultRisk.reply?.facts).toBeUndefined();

      // Opt-in exposeFacts: true with localized renderer
      const seenTurns: unknown[] = [];
      let currentScope: ConversationScope = visible(
        { ...alpha, phase: "queued", blocker: "dependency" },
        beta,
      );
      let reads = 0;
      let sendCount = 0;
      const makeLocalized = () =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["status", "blocker", "risk"],
          exposeFacts: true,
          authorize: () => true,
          readScope: () => {
            reads++;
            return currentScope;
          },
          propose: (turn) => {
            seenTurns.push(turn);
            if (turn.outcomes.length) {
              if (turn.text === "inject-direct-after-tool") {
                return { kind: "direct", text: "injected prose" };
              }
              if (turn.text === "two-tools" && turn.outcomes.length === 1) {
                return tool("blocker", { title: "Compile" });
              }
              return { kind: "finish" };
            }
            if (turn.text === "explain") return { kind: "direct", text: "General term." };
            if (turn.text === "select") return tool("status", { title: "Compile" });
            if (turn.text === "risk" || turn.text === "inject-direct-after-tool") {
              return tool("risk", { selected: true });
            }
            if (turn.text === "two-tools") {
              return tool("status", { title: "Compile" });
            }
            if (turn.text === "missing") return tool("status", { title: "NonExistent" });
            if (turn.text === "hidden") return tool("status", { title: "Secret" });
            if (turn.text === "ambiguous") return tool("status", { title: "Compile" });
            if (turn.text === "inject-disallowed") return { kind: "tool", name: "write_goal", target: { title: "Compile" } };
            if (turn.text === "inject-extra") return { kind: "finish", extra: true };
            if (turn.text === "change it") return { kind: "read_only" };
            return { kind: "clarify" };
          },
        });

      const askLoc = async (
        host: ScopedConversationHost,
        messageId: string,
        text: string,
        overrides: Partial<ScopedConversationTransport> = {},
      ) => {
        let reply: ScopedConversationReply | undefined;
        let proof: ScopedDisclosure | undefined;
        const result = await host.handle(
          { binding: { actorId: "actor:zh", conversationId: "room:zh" }, messageId, text },
          {
            send: (actual, r, _signal, p) => {
              sendCount++;
              reply = r;
              proof = p;
              return matchesScopedDisclosure(p, actual, true, currentScope, r.facts);
            },
            ...overrides,
          },
        );
        return { result, reply, proof };
      };

      let loc = makeLocalized();

      // Direct explanation: zero task reads, no reply.facts
      const direct = await askLoc(loc, "z-direct", "explain");
      expect(direct.result).toMatchObject({ status: "delivered", code: "direct" });
      expect(reads).toBe(0);
      expect(direct.reply?.facts).toBeUndefined();
      expect(direct.proof?.kind).toBe("membership");

      // Confirm selection, restart journal, then query two distinct states
      const sel = await askLoc(loc, "z-sel", "select");
      expect(sel.result).toMatchObject({ status: "delivered", code: "facts" });
      journal.close();
      journal = new SqliteConversationJournal(tmp.dbPath);
      loc = makeLocalized();

      const risk1 = await askLoc(loc, "z-risk-1", "risk");
      expect(risk1.result).toMatchObject({ status: "delivered", code: "facts" });
      expect(risk1.proof?.kind).toBe("snapshot_facts");
      expect(risk1.reply?.facts).toBeDefined();
      expect(Object.isFrozen(risk1.reply!.facts)).toBe(true);
      expect(Object.isFrozen(risk1.reply!.facts!.observations)).toBe(true);
      expect(Object.isFrozen(risk1.reply!.facts!.observations[0])).toBe(true);
      if (risk1.reply!.facts!.observations[0].outcome !== "found") throw new Error("expected found");
      expect(Object.isFrozen(risk1.reply!.facts!.observations[0].goal)).toBe(true);
      // Must NOT leak raw goal id or unselected sibling goal
      expect(JSON.stringify(risk1.reply!.facts)).not.toContain('"id"');
      expect(JSON.stringify(risk1.reply!.facts)).not.toContain(beta.title);
      expect(renderZh(risk1.reply!)).toBe("Compile：排队中 / 等待依赖");
      const turnBefore = JSON.stringify(seenTurns[seenTurns.length - 1]);
      // 5-arg matchesScopedDisclosure binds exact canonical factsHash and rejects every tampered/stripped shape
      if (risk1.proof?.kind !== "snapshot_facts") throw new Error("expected snapshot_facts proof");
      const zhBinding = { actorId: "actor:zh", conversationId: "room:zh" };
      const validFacts = risk1.reply!.facts!;
      const validObs = validFacts.observations[0];
      expect(matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, validFacts)).toBe(true);
      // Stripped / missing facts rejected for snapshot_facts proof
      expect(matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope)).toBe(false);
      // Proof without facts rejects supplied facts
      expect(
        matchesScopedDisclosure(
          { kind: "snapshot", bindingHash: risk1.proof.bindingHash, snapshotHash: risk1.proof.snapshotHash },
          zhBinding,
          true,
          currentScope,
          validFacts,
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          { kind: "membership", bindingHash: risk1.proof.bindingHash },
          zhBinding,
          true,
          currentScope,
          validFacts,
        ),
      ).toBe(false);
      // Tampered proof hashes, complete, empty observations
      expect(matchesScopedDisclosure({ ...risk1.proof, factsHash: "f".repeat(64) }, zhBinding, true, currentScope, validFacts)).toBe(false);
      expect(matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, { ...validFacts, snapshotHash: "0".repeat(64) })).toBe(false);
      expect(matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, { ...validFacts, complete: false })).toBe(false);
      expect(matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, { ...validFacts, observations: [] })).toBe(false);
      // Replaced title (injecting unselected visible goal or hidden goal), phase, blocker, tool, outcome
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, goal: { title: beta.title, phase: beta.phase, blocker: beta.blocker } }],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, goal: { title: "Hidden", phase: "running", blocker: "none" } }],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, goal: { ...validObs.goal, phase: "completed" } }],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, goal: { ...validObs.goal, blocker: "none" } }],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, tool: "status" }],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ tool: "risk", outcome: "not_found", complete: true }],
        }),
      ).toBe(false);
      // Extra keys rejected on facts, observation, and goal
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          extra: 1,
        } as unknown as typeof validFacts),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, extra: true } as unknown as typeof validObs],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(risk1.proof, zhBinding, true, currentScope, {
          ...validFacts,
          observations: [{ ...validObs, goal: { ...validObs.goal, id: "a" } } as unknown as typeof validObs],
        }),
      ).toBe(false);
      // Reordered, added, or deleted observations rejected on a 2-tool turn
      const twoTools = await askLoc(loc, "z-two-tools", "two-tools");
      expect(twoTools.proof?.kind).toBe("snapshot_facts");
      if (twoTools.proof?.kind !== "snapshot_facts") throw new Error("expected snapshot_facts proof");
      const twoFacts = twoTools.reply!.facts!;
      expect(twoFacts.observations).toHaveLength(2);
      expect(matchesScopedDisclosure(twoTools.proof, zhBinding, true, currentScope, twoFacts)).toBe(true);
      expect(
        matchesScopedDisclosure(twoTools.proof, zhBinding, true, currentScope, {
          ...twoFacts,
          observations: [twoFacts.observations[1], twoFacts.observations[0]],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(twoTools.proof, zhBinding, true, currentScope, {
          ...twoFacts,
          observations: [twoFacts.observations[0]],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(twoTools.proof, zhBinding, true, currentScope, {
          ...twoFacts,
          observations: [...twoFacts.observations, twoFacts.observations[0]],
        }),
      ).toBe(false);

      // Changed state produces distinct structured facts & localized output; model input stays categorical only
      currentScope = visible({ ...alpha, phase: "running", blocker: "none" }, beta);
      const risk2 = await askLoc(loc, "z-risk-2", "risk");
      expect(risk2.result).toMatchObject({ status: "delivered", code: "facts" });
      expect(renderZh(risk2.reply!)).toBe("Compile：运行中 / 无阻塞");
      const turnAfter = JSON.stringify(seenTurns[seenTurns.length - 1]);
      expect(turnAfter).toBe(turnBefore);
      expect(turnAfter).not.toContain(alpha.title);
      expect(turnAfter).not.toContain(beta.title);

      // State mutation before delivery yields stale without calling transport.send
      const sendsBeforeStale = sendCount;
      const stale = await askLoc(loc, "z-stale", "risk", {
        ready: () => {
          currentScope = visible({ ...alpha, phase: "failed", blocker: "worker" }, beta);
          return true;
        },
      });
      expect(stale.result).toEqual({ status: "stale" });
      expect(sendCount).toBe(sendsBeforeStale);

      // Revocation before delivery yields denied without calling transport.send
      const sendsBeforeDeny = sendCount;
      const denied = await askLoc(loc, "z-deny", "risk", {
        ready: () => {
          currentScope = { status: "denied" };
          return true;
        },
      });
      expect(denied.result).toEqual({ status: "denied" });
      expect(sendCount).toBe(sendsBeforeDeny);

      // Indistinguishable hidden vs absent targets
      currentScope = visible(alpha);
      const absent = await askLoc(loc, "z-absent", "missing");
      const hidden = await askLoc(loc, "z-hidden", "hidden");
      expect(absent.reply?.facts?.observations).toEqual(hidden.reply?.facts?.observations);
      expect(absent.reply?.facts?.observations).toEqual([{ tool: "status", outcome: "not_found", complete: true }]);
      expect(renderZh(absent.reply!)).toBe("未找到可见目标");

      // Ambiguous duplicate titles disclose no goal fields
      currentScope = visible(alpha, { ...beta, title: "Compile" });
      const amb = await askLoc(loc, "z-amb", "ambiguous");
      expect(amb.reply?.facts?.observations).toEqual([{ tool: "status", outcome: "ambiguous", complete: true }]);
      expect(renderZh(amb.reply!)).toBe("匹配到多个目标，请澄清");

      // Previously confirmed goal selected by hashed ID still validates when a second goal later shares the same title
      // Case A: duplicate visible title with different phase/blocker
      const dupG1: ConversationGoal = { id: "dup-1", title: "Deploy Service", phase: "running", blocker: "none" };
      const dupG2: ConversationGoal = { id: "dup-2", title: "Deploy Service", phase: "waiting_approval", blocker: "approval" };
      const dupG3: ConversationGoal = { id: "dup-3", title: "Deploy Service", phase: "running", blocker: "none" };
      let dupScope: ConversationScope = visible(dupG1);
      const dupBinding = { actorId: "actor:dup", conversationId: "room:dup-title" };
      const dupHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status", "blocker", "risk"],
        exposeFacts: true,
        authorize: () => true,
        readScope: () => dupScope,
        propose: (turn) => {
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "select-deploy") return tool("status", { title: "Deploy Service" });
          if (turn.text === "selected-risk") return tool("risk", { selected: true });
          return { kind: "clarify" };
        },
      });
      const askDup = async (messageId: string, text: string) => {
        let reply: ScopedConversationReply | undefined;
        let proof: ScopedDisclosure | undefined;
        const result = await dupHost.handle(
          { binding: dupBinding, messageId, text },
          {
            send: (actual, r, _signal, p) => {
              reply = r;
              proof = p;
              return matchesScopedDisclosure(p, actual, true, dupScope, r.facts);
            },
          },
        );
        return { result, reply, proof };
      };
      expect((await askDup("dup-seed-a", "select-deploy")).result).toMatchObject({ status: "delivered", code: "facts" });
      dupScope = visible(dupG1, dupG2);
      const dupSelA = await askDup("dup-sel-a", "selected-risk");
      expect(dupSelA.result).toMatchObject({ status: "delivered", code: "facts" });
      expect(dupSelA.proof?.kind).toBe("snapshot_facts");
      expect(dupSelA.reply?.facts?.observations).toEqual([
        { tool: "risk", outcome: "found", complete: true, goal: { title: "Deploy Service", phase: "running", blocker: "none" } },
      ]);
      expect(matchesScopedDisclosure(dupSelA.proof!, dupBinding, true, dupScope, dupSelA.reply!.facts!)).toBe(true);
      // Tampered view substituting the duplicate goal's phase/blocker must fail validation
      expect(
        matchesScopedDisclosure(dupSelA.proof!, dupBinding, true, dupScope, {
          ...dupSelA.reply!.facts!,
          observations: [
            { tool: "risk", outcome: "found", complete: true, goal: { title: "Deploy Service", phase: "waiting_approval", blocker: "approval" } },
          ],
        }),
      ).toBe(false);
      // Explicit title search must still be ambiguous
      const dupAmbA = await askDup("dup-amb-a", "select-deploy");
      expect(dupAmbA.reply?.facts?.observations).toEqual([{ tool: "status", outcome: "ambiguous", complete: true }]);
      expect(matchesScopedDisclosure(dupAmbA.proof!, dupBinding, true, dupScope, dupAmbA.reply!.facts!)).toBe(true);

      // Case B: duplicate visible title with identical phase/blocker
      dupScope = visible(dupG1);
      expect((await askDup("dup-seed-b", "select-deploy")).result).toMatchObject({ status: "delivered", code: "facts" });
      dupScope = visible(dupG1, dupG3);
      const dupSelB = await askDup("dup-sel-b", "selected-risk");
      expect(dupSelB.result).toMatchObject({ status: "delivered", code: "facts" });
      expect(dupSelB.proof?.kind).toBe("snapshot_facts");
      expect(dupSelB.reply?.facts?.observations).toEqual([
        { tool: "risk", outcome: "found", complete: true, goal: { title: "Deploy Service", phase: "running", blocker: "none" } },
      ]);
      expect(matchesScopedDisclosure(dupSelB.proof!, dupBinding, true, dupScope, dupSelB.reply!.facts!)).toBe(true);
      const dupAmbB = await askDup("dup-amb-b", "select-deploy");
      expect(dupAmbB.reply?.facts?.observations).toEqual([{ tool: "status", outcome: "ambiguous", complete: true }]);
      // Tampered facts (altered phase/blocker, forged title, extra key) remain invalid
      expect(
        matchesScopedDisclosure(dupSelB.proof!, dupBinding, true, dupScope, {
          ...dupSelB.reply!.facts!,
          observations: [
            { tool: "risk", outcome: "found", complete: true, goal: { title: "Deploy Service", phase: "failed", blocker: "worker" } },
          ],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(dupSelB.proof!, dupBinding, true, dupScope, {
          ...dupSelB.reply!.facts!,
          observations: [
            { tool: "risk", outcome: "found", complete: true, goal: { title: "Other Service", phase: "running", blocker: "none" } },
          ],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(dupSelB.proof!, dupBinding, true, dupScope, {
          ...dupSelB.reply!.facts!,
          extra: true,
        } as unknown as typeof dupSelB.reply.facts),
      ).toBe(false);

      // Partial scope propagates complete: false
      currentScope = { status: "visible", complete: false, goals: [alpha] };
      const part = await askLoc(loc, "z-part", "select");
      expect(part.reply?.facts?.complete).toBe(false);
      expect(part.reply?.facts?.observations[0].complete).toBe(false);
      expect(renderZh(part.reply!)).toContain("[部分结果]");

      // Read-only refusal and clarify omit facts
      const ref = await askLoc(loc, "z-ref", "change it");
      expect(ref.reply?.code).toBe("read_only");
      expect(ref.reply?.facts).toBeUndefined();
      const clr = await askLoc(loc, "z-clr", "unclear");
      expect(clr.reply?.code).toBe("clarify");
      expect(clr.reply?.facts).toBeUndefined();

      // Tool injection attempts rejected as model_error
      expect((await askLoc(loc, "z-inj-1", "inject-disallowed")).result).toEqual({ status: "model_error" });
      expect((await askLoc(loc, "z-inj-2", "inject-extra")).result).toEqual({ status: "model_error" });
      expect((await askLoc(loc, "z-inj-3", "inject-direct-after-tool")).result).toEqual({ status: "model_error" });

      // Invalid exposeFacts option fails closed at construction
      expect(
        () =>
          new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            authorize: () => true,
            readScope: () => visible(alpha),
            propose: () => ({ kind: "clarify" }),
            exposeFacts: "yes" as unknown as boolean,
          }),
      ).toThrow(RangeError);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces host-approved opaque topics, live topic auth, CAS tombstones, monotonic expiry, claim-independent maxTurns, and opt-out non-revival", async () => {
    const tmp = createTempDbPath();
    let nowMs = 1_766_570_000_000;
    const now = () => nowMs;
    let journal = new SqliteConversationJournal(tmp.dbPath, { now, ttlMs: 3_600_000 });
    const roomA = { actorId: "actor:a", conversationId: "room:trees" };
    const roomB = { actorId: "actor:a", conversationId: "room:rivers" };
    const otherActorRoomA = { actorId: "actor:b", conversationId: "room:trees" };
    const allowedCatalog = ["topic:trees", "topic:rivers"] as const;
    let topicAuthAllowed = true;
    const exposedTopicsPerStep: Array<{ step: number; topic?: string }> = [];

    const makeTopicHost = (opts: Partial<ScopedConversationOptions> = {}) => {
      const base = fixture(journal, {
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => topicAuthAllowed,
          policyGeneration: 1,
          maxTurns: 3,
          ttlMs: 60_000,
        },
        propose: (turn) => {
          exposedTopicsPerStep.push({ step: turn.outcomes.length, topic: turn.topic });
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "explain trees") {
            return { kind: "direct", text: "Trees absorb CO2.", topic: "topic:trees" };
          }
          if (turn.text === "explain rivers") {
            return { kind: "direct", text: "Rivers flow to the sea.", topic: "topic:rivers" };
          }
          if (turn.text === "reset topic") {
            return { kind: "direct", text: "Topic cleared.", topic: null };
          }
          if (turn.text === "Can you explain that with an example?") {
            return { kind: "direct", text: turn.topic ? `Example for ${turn.topic}.` : "Which topic?" };
          }
          if (turn.text === "tool-round") return tool("status", { title: "Compile" });
          if (turn.text === "risk") return tool("risk", { selected: true });
          if (turn.text === "plaintext-topic") {
            return { kind: "direct", text: "ok", topic: "free form secret sentence" };
          }
          if (turn.text === "unlisted-topic") {
            return { kind: "direct", text: "ok", topic: "topic:unapproved" };
          }
          if (turn.text === "bad-topic-on-tool") {
            return { kind: "tool", name: "status", target: { title: "Compile" }, topic: "topic:trees" };
          }
          return { kind: "clarify" };
        },
        ...opts,
      });
      const activeGen = opts.topicRetention?.policyGeneration ?? 1;
      return {
        ...base,
        ask: async (messageId: string, text: string, b: ConversationBinding = binding, overrides: Partial<ScopedConversationTransport> = {}) => {
          let reply: ScopedConversationReply | undefined;
          let proof: ScopedDisclosure | undefined;
          const result = await base.host.handle(
            { binding: b, messageId, text },
            {
              send: (actual, r, _signal, p) => {
                reply = r;
                proof = p;
                if (p.kind === "membership_topic") {
                  const live = journal.readLiveTopicState(actual);
                  return matchesScopedDisclosure(p, actual, true, undefined, undefined, {
                    authorizedTopics: topicAuthAllowed ? allowedCatalog : [],
                    policyGeneration: activeGen,
                    nowMs: live.nowMs,
                    currentTopic: live.retained,
                  });
                }
                return matchesScopedDisclosure(p, actual, true, visible(alpha, beta));
              },
              ...overrides,
            },
          );
          return { result, reply, proof };
        },
      };
    };

    try {
      // Disabled retention (default): never retains/exposes topics and rejects topic metadata strictly
      const disabledDefault = makeTopicHost({ topicRetention: undefined });
      expect((await disabledDefault.ask("dis-bad-topic", "explain trees", roomA)).result).toEqual({ status: "model_error" });
      expect((await disabledDefault.ask("dis-bad-null", "reset topic", roomA)).result).toEqual({ status: "model_error" });
      expect((await disabledDefault.ask("dis-2", "Can you explain that with an example?", roomA)).reply?.text).toContain("Which topic?");
      expect(disabledDefault.reads).toBe(0);

      // Distinct host-approved opaque topics in distinct rooms with zero goal reads
      let f = makeTopicHost();
      expect((await f.ask("a1", "explain trees", roomA)).result).toMatchObject({ status: "delivered", code: "direct" });
      expect((await f.ask("b1", "explain rivers", roomB)).result).toMatchObject({ status: "delivered", code: "direct" });
      expect((await f.ask("a2", "Can you explain that with an example?", roomA)).reply?.text).toContain("Example for topic:trees.");
      expect((await f.ask("b2", "Can you explain that with an example?", roomB)).reply?.text).toContain("Example for topic:rivers.");
      // Cross-actor isolation in same room
      expect((await f.ask("x1", "Can you explain that with an example?", otherActorRoomA)).reply?.text).toContain("Which topic?");
      expect(f.reads).toBe(0);

      // Retained topic MUST NOT carry into subsequent task-tool rounds (step > 0)
      exposedTopicsPerStep.length = 0;
      expect((await f.ask("tr-1", "tool-round", roomA)).result).toMatchObject({ status: "delivered", code: "facts" });
      expect(exposedTopicsPerStep).toEqual([
        { step: 0, topic: "topic:trees" },
        { step: 1, topic: undefined },
      ]);

      // Arbitrary plaintext, unlisted IDs, and topic on tool proposals rejected as model_error
      expect((await f.ask("bad-1", "plaintext-topic", roomA)).result).toEqual({ status: "model_error" });
      expect((await f.ask("bad-2", "unlisted-topic", roomA)).result).toEqual({ status: "model_error" });
      expect((await f.ask("bad-3", "bad-topic-on-tool", roomA)).result).toEqual({ status: "model_error" });

      // Live authorizeTopic: revoked before exposure omits topic; revoked before send denies;
      // revoked between send and retention delivers but does NOT retain.
      topicAuthAllowed = false;
      expect((await f.ask("ta-1", "Can you explain that with an example?", roomA)).reply?.text).toContain("Which topic?");
      expect((await f.ask("ta-2", "explain rivers", roomA)).result).toEqual({ status: "denied" });
      topicAuthAllowed = true;
      const revRoom = { actorId: "actor:a", conversationId: "room:rev-retain" };
      expect(
        (
          await f.ask("ta-3", "explain rivers", revRoom, {
            send: () => {
              topicAuthAllowed = false;
              return true;
            },
          })
        ).result.status,
      ).toBe("delivered");
      topicAuthAllowed = true;
      expect((await f.ask("ta-4", "Can you explain that with an example?", revRoom)).reply?.text).toContain("Which topic?");

      // Duplicate, conflict, and uncertain sends never advance topic
      const dupRoom = { actorId: "actor:a", conversationId: "room:dup" };
      expect((await f.ask("d-seed", "explain trees", dupRoom)).result.status).toBe("delivered");
      expect((await f.ask("d-seed", "explain trees", dupRoom)).result).toEqual({ status: "duplicate" });
      expect((await f.ask("d-seed", "explain rivers", dupRoom)).result).toEqual({ status: "conflict" });
      expect((await f.ask("u1", "explain rivers", dupRoom, { send: () => false })).result).toEqual({ status: "uncertain" });
      expect((await f.ask("d-check", "Can you explain that with an example?", dupRoom)).reply?.text).toContain("Example for topic:trees.");

      // Topic never acts as goal selection or grants write authority
      const isolatedRoom = { actorId: "actor:a", conversationId: "room:no-goal" };
      await f.ask("ng-1", "explain trees", isolatedRoom);
      expect((await f.ask("ng-2", "risk", isolatedRoom)).reply?.text).toContain("couldn't identify a visible goal");
      expect((await f.ask("ng-3", "approve", isolatedRoom)).result).toMatchObject({ status: "delivered", code: "read_only" });

      // CAS tombstone + delayed ack + expiry: claim A (trees), claim B resets (null) and confirms,
      // then delayed A confirms -> CAS ignores A; advancing clock never falls back to A!
      const fenceRoom = { actorId: "actor:a", conversationId: "room:fence" };
      let enteredA!: () => void;
      let releaseA!: () => void;
      const waitA = new Promise<void>((r) => { enteredA = r; });
      const gateA = new Promise<void>((r) => { releaseA = r; });
      const slowA = f.ask("fc-a", "explain trees", fenceRoom, {
        send: async () => { enteredA(); await gateA; return true; },
      });
      await waitA;
      expect((await f.ask("fc-b", "reset topic", fenceRoom)).result.status).toBe("delivered");
      releaseA();
      expect((await slowA).result.status).toBe("delivered");
      expect((await f.ask("fc-c", "Can you explain that with an example?", fenceRoom)).reply?.text).toContain("Which topic?");
      nowMs += 120_000;
      expect((await f.ask("fc-d", "Can you explain that with an example?", fenceRoom)).reply?.text).toContain("Which topic?");

      // Newer short-TTL topic expiring never falls back to an older confirmed topic
      const shortTtlRoom = { actorId: "actor:a", conversationId: "room:short-ttl" };
      expect((await f.ask("st-1", "explain trees", shortTtlRoom)).result.status).toBe("delivered");
      const shortHost = makeTopicHost({
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => true,
          policyGeneration: 1,
          maxTurns: 3,
          ttlMs: 2_000,
        },
      });
      expect((await shortHost.ask("st-2", "explain rivers", shortTtlRoom)).result.status).toBe("delivered");
      nowMs += 5_000;
      expect((await f.ask("st-3", "Can you explain that with an example?", shortTtlRoom)).reply?.text).toContain("Which topic?");

      // Delayed ack past claim-anchored TTL does NOT resurrect expired topic
      const lateClaimRoom = { actorId: "actor:a", conversationId: "room:late-claim" };
      let enteredLate!: () => void;
      let releaseLate!: () => void;
      const waitLate = new Promise<void>((r) => { enteredLate = r; });
      const gateLate = new Promise<void>((r) => { releaseLate = r; });
      const lateCall = f.ask("lc-1", "explain trees", lateClaimRoom, {
        send: async () => { enteredLate(); await gateLate; return true; },
      });
      await waitLate;
      nowMs += 65_000; // past claim-anchored 60s TTL before ack arrives
      releaseLate();
      expect((await lateCall).result.status).toBe("delivered");
      expect((await f.ask("lc-2", "Can you explain that with an example?", lateClaimRoom)).reply?.text).toContain("Which topic?");

      // Monotonic clock high-water + restart: rolled-back clock CANNOT make expired topic younger
      const rollRoom = { actorId: "actor:a", conversationId: "room:rollback" };
      const baseTime = nowMs;
      expect((await f.ask("rb-1", "explain rivers", rollRoom)).result.status).toBe("delivered");
      nowMs = baseTime + 65_000;
      expect((await f.ask("rb-2", "Can you explain that with an example?", rollRoom)).reply?.text).toContain("Which topic?");
      journal.close();
      nowMs = baseTime + 1_000; // roll clock backward!
      journal = new SqliteConversationJournal(tmp.dbPath, { now, ttlMs: 3_600_000 });
      f = makeTopicHost();
      expect((await f.ask("rb-3", "Can you explain that with an example?", rollRoom)).reply?.text).toContain("Which topic?");

      // Elapsed turns tracked independently of expired intervening claims (journal claim TTL 30s, topic TTL 30s)
      const tmpTurns = createTempDbPath();
      let tNow = 1_766_570_000_000;
      const jTurns = new SqliteConversationJournal(tmpTurns.dbPath, { now: () => tNow, ttlMs: 30_000 });
      try {
        const th = fixture(jTurns, {
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => true,
            policyGeneration: 1,
            maxTurns: 2,
            ttlMs: 30_000,
          },
          propose: (turn) =>
            turn.text === "seed"
              ? { kind: "direct", text: "Seed", topic: "topic:trees" }
              : { kind: "direct", text: turn.topic ?? "none" },
        });
        const askTurns = async (messageId: string, text: string, b: ConversationBinding) => {
          let reply: ScopedConversationReply | undefined;
          const result = await th.host.handle(
            { binding: b, messageId, text },
            {
              send: (actual, r, _s, p) => {
                reply = r;
                if (p.kind === "membership_topic") {
                  const live = jTurns.readLiveTopicState(actual);
                  return matchesScopedDisclosure(p, actual, true, undefined, undefined, {
                    authorizedTopics: allowedCatalog,
                    policyGeneration: 1,
                    nowMs: live.nowMs,
                    currentTopic: live.retained,
                  });
                }
                return matchesScopedDisclosure(p, actual, true);
              },
            },
          );
          return { result, reply };
        };
        const rT = { actorId: "actor:a", conversationId: "room:turns" };
        await askTurns("t0", "seed", rT); // claim_turn=1
        tNow += 10_000;
        expect((await askTurns("t1", "q", rT)).reply?.text).toContain("topic:trees"); // elapsed=1 <= 2
        tNow += 10_000;
        expect((await askTurns("t2", "q", rT)).reply?.text).toContain("topic:trees"); // elapsed=2 <= 2
        tNow += 5_000;
        expect((await askTurns("t3", "q", rT)).reply?.text).toContain("none"); // elapsed=3 > 2 (even before TTL)
      } finally {
        jTurns.close();
        tmpTurns.cleanup();
      }

      // Explicit opt-out writes tombstone & policyGeneration fence prevents silent revival
      const optRoom = { actorId: "actor:a", conversationId: "room:optout" };
      expect((await f.ask("op-1", "explain trees", optRoom)).result.status).toBe("delivered");
      const optedOut = makeTopicHost({ topicRetention: { enabled: false } });
      expect((await optedOut.ask("op-2", "Can you explain that with an example?", optRoom)).reply?.text).toContain("Which topic?");
      // Re-enabling same generation after opt-out does NOT revive cleared topic
      expect((await f.ask("op-3", "Can you explain that with an example?", optRoom)).reply?.text).toContain("Which topic?");
      // Bumping policyGeneration ignores older-generation persisted topic even without an intervening opt-out turn
      const genRoom = { actorId: "actor:a", conversationId: "room:gen" };
      expect((await f.ask("gn-1", "explain rivers", genRoom)).result.status).toBe("delivered");
      const gen2Host = makeTopicHost({
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => true,
          policyGeneration: 2,
          maxTurns: 3,
          ttlMs: 60_000,
        },
      });
      expect((await gen2Host.ask("gn-2", "Can you explain that with an example?", genRoom)).reply?.text).toContain("Which topic?");

      // Constructor fail-closed validation
      expect(() =>
        fixture(journal, { topicRetention: { enabled: true } }),
      ).toThrow(RangeError);
      expect(() =>
        fixture(journal, { topicRetention: { enabled: true, allowedTopics: ["bad topic"] , authorizeTopic: () => true } }),
      ).toThrow(RangeError);
      expect(() =>
        fixture(journal, { topicRetention: { enabled: true, allowedTopics: allowedCatalog } }),
      ).toThrow(RangeError);
      expect(() =>
        fixture(
          { claimWithSelection: () => ({ status: "budget" }), remember: () => {} },
          { topicRetention: { enabled: true, allowedTopics: allowedCatalog, authorizeTopic: () => true } },
        ),
      ).toThrow(RangeError);
      expect(() =>
        fixture(
          { claimWithSelection: () => ({ status: "budget" }), remember: () => {}, rememberTopic: () => {} },
          { topicRetention: { enabled: true, allowedTopics: allowedCatalog, authorizeTopic: () => true } },
        ),
      ).toThrow(RangeError);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("clamps topic TTL to claim lifetime, bounds/GCs opt-in storage, isolates legacy/disabled hosts, enforces topic egress proofs, and fences stale policy generations", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const allowedCatalog = ["topic:trees", "topic:rivers"] as const;
    const countRows = (dbPath: string, sql: string): number => {
      const db = new Sqlite(dbPath, { readonly: true });
      try {
        return (db.prepare(sql).get() as { n: number }).n;
      } finally {
        db.close();
      }
    };

    // 1. Default topic TTL (30 min) clamped cleanly to journal claim TTL (30s)
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_580_000_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => nowMs, ttlMs: 30_000 });
      try {
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => true,
            // ttlMs omitted => defaults to 1_800_000 (30 min), must clamp to 30s claim TTL
          },
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: (turn) =>
            turn.text === "seed"
              ? { kind: "direct", text: "Trees", topic: "topic:trees" }
              : { kind: "direct", text: turn.topic ?? "none" },
        });
        const send = (actual: ConversationBinding, _r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
          if (p.kind === "membership_topic") {
            const live = journal.readLiveTopicState(actual);
            return matchesScopedDisclosure(p, actual, true, undefined, undefined, {
              authorizedTopics: allowedCatalog,
              policyGeneration: 1,
              nowMs: live.nowMs,
              currentTopic: live.retained,
            });
          }
          return matchesScopedDisclosure(p, actual, true);
        };
        const r = { actorId: "actor:c", conversationId: "room:clamp" };
        expect((await host.handle({ binding: r, messageId: "c1", text: "seed" }, { send })).status).toBe("delivered");
        nowMs += 20_000;
        let seen = "";
        expect(
          (
            await host.handle(
              { binding: r, messageId: "c2", text: "follow" },
              {
                send: (actual, reply, signal, p) => {
                  seen = reply.text;
                  return send(actual, reply, signal, p);
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(seen).toContain("topic:trees");
        nowMs += 15_000; // past 30s claim TTL
        expect(
          (
            await host.handle(
              { binding: r, messageId: "c3", text: "follow" },
              {
                send: (actual, reply, signal, p) => {
                  seen = reply.text;
                  return send(actual, reply, signal, p);
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(seen).toContain("none");
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 2. Bounded opt-in storage, GC, zero growth for legacy/disabled, and late ack after compaction
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_581_000_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => nowMs, ttlMs: 30_000, capacity: 4 });
      try {
        const legacy = new ReadOnlyConversationHost({
          journal,
          readScope: () => visible(alpha),
          propose: () => ({ kind: "overview" }),
        });
        const disabledDefault = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: () => ({ kind: "direct", text: "hi" }),
        });
        const disabledExplicit = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          topicRetention: { enabled: false },
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: () => ({ kind: "direct", text: "hi" }),
        });
        for (let i = 0; i < 6; i++) {
          const bLegacy = { actorId: "actor:legacy", conversationId: `room:legacy-${i}` };
          const bDef = { actorId: "actor:legacy", conversationId: `room:disabled-default-${i}` };
          const bExp = { actorId: "actor:legacy", conversationId: `room:disabled-explicit-${i}` };
          expect((await legacy.handle({ binding: bLegacy, messageId: `l-${i}`, text: "list" }, { send: () => true })).status).toBe("delivered");
          expect((await disabledDefault.handle({ binding: bDef, messageId: `d-${i}`, text: "hi" }, { send: () => true })).status).toBe("delivered");
          expect((await disabledExplicit.handle({ binding: bExp, messageId: `e-${i}`, text: "hi" }, { send: () => true })).status).toBe("delivered");
          nowMs += 35_000;
        }
        expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBe(0);
        // Same scope with earlier live claims from another host: explicit opt-out writes a temporary fence,
        // then GC removes it once all claims expire.
        const bShared = { actorId: "actor:legacy", conversationId: "room:shared-optout" };
        expect((await disabledDefault.handle({ binding: bShared, messageId: "sh-1", text: "hi" }, { send: () => true })).status).toBe("delivered");
        expect((await disabledExplicit.handle({ binding: bShared, messageId: "sh-2", text: "hi" }, { send: () => true })).status).toBe("delivered");
        expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBe(1);
        nowMs += 35_000;
        expect((await disabledDefault.handle({ binding: bShared, messageId: "sh-3", text: "hi" }, { send: () => true })).status).toBe("delivered");
        expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBe(0);
        nowMs += 35_000;
        // No conversation_scope_counters table exists at all
        expect(
          countRows(
            tmp.dbPath,
            "SELECT count(*) as n FROM sqlite_master WHERE type = 'table' AND name = 'conversation_scope_counters'",
          ),
        ).toBe(0);

        // Opt-in host across 10 distinct scopes (> capacity 4) across TTL windows stays bounded and GCs to 0
        const topicHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => true,
            policyGeneration: 1,
            ttlMs: 30_000,
          },
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: () => ({ kind: "direct", text: "Trees", topic: "topic:trees" }),
        });
        const sendOk = (actual: ConversationBinding, _r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
          if (p.kind === "membership_topic") {
            const live = journal.readLiveTopicState(actual);
            return matchesScopedDisclosure(p, actual, true, undefined, undefined, {
              authorizedTopics: allowedCatalog,
              policyGeneration: 1,
              nowMs: live.nowMs,
              currentTopic: live.retained,
            });
          }
          return matchesScopedDisclosure(p, actual, true);
        };
        for (let i = 0; i < 10; i++) {
          const b = { actorId: "actor:gc", conversationId: `room:gc-${i}` };
          expect((await topicHost.handle({ binding: b, messageId: `g-${i}`, text: "trees" }, { send: sendOk })).status).toBe("delivered");
          expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBeLessThanOrEqual(4);
          nowMs += 35_000;
        }
        // Trigger compaction with a fresh opted-in claim after all prior claims/topics expired:
        // all 10 earlier scopes are GC'd, leaving only the 1 bounded counter row for lateScope.
        const lateScope = "a".repeat(64);
        const lateClaim = journal.claimWithSelection(lateScope, "b".repeat(64), "c".repeat(64), { trackTopic: true });
        expect(lateClaim.status).toBe("claimed");
        if (lateClaim.status !== "claimed") throw new Error("expected claimed");
        expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBe(1);
        // Late rememberTopic ack after claim expired & compacted drops back to 0 rows
        nowMs += 35_000;
        journal.rememberTopic(lateScope, lateClaim.sequence, "topic:trees", 60_000, 1);
        expect(countRows(tmp.dbPath, "SELECT count(*) as n FROM conversation_topic_state")).toBe(0);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 3. Live topic rights cover retained-topic echo (without proposal.topic), transport.ready revocation,
    // async send revocation/expiry, async authorizeTopic expiry, post-send membership revocation, and
    // concurrent policy-generation fencing.
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_582_000_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => nowMs, ttlMs: 3_600_000 });
      try {
        let memberAuth = true;
        let topicAuth = true;
        let advanceDuringTopicAuth = 0;
        let sendCalls = 0;
        let lastProof: ScopedDisclosure | undefined;
        let lastReply: ScopedConversationReply | undefined;
        let seenTurnTopic: string | undefined;

        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => {
              if (advanceDuringTopicAuth > 0) {
                nowMs += advanceDuringTopicAuth;
                advanceDuringTopicAuth = 0;
              }
              return topicAuth;
            },
            policyGeneration: 1,
            ttlMs: 30_000,
          },
          authorize: () => memberAuth,
          readScope: () => visible(alpha),
          propose: (turn) => {
            seenTurnTopic = turn.topic;
            if (turn.text === "seed") return { kind: "direct", text: "Seed", topic: "topic:trees" };
            // Echo retained topic in direct text WITHOUT setting proposal.topic
            return { kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" };
          },
        });
        const r = { actorId: "actor:egress", conversationId: "room:egress" };
        const sendCapture = (
          actual: ConversationBinding,
          reply: ScopedConversationReply,
          _s: AbortSignal,
          proof: ScopedDisclosure,
        ) => {
          sendCalls++;
          lastReply = reply;
          lastProof = proof;
          if (proof.kind === "membership_topic") {
            const live = journal.readLiveTopicState(actual);
            return matchesScopedDisclosure(proof, actual, memberAuth, undefined, undefined, {
              authorizedTopics: topicAuth ? allowedCatalog : [],
              policyGeneration: 1,
              nowMs: live.nowMs,
              currentTopic: live.retained,
            });
          }
          return matchesScopedDisclosure(proof, actual, memberAuth);
        };
        expect((await host.handle({ binding: r, messageId: "e-seed", text: "seed" }, { send: sendCapture })).status).toBe("delivered");

        // Echo without proposal.topic yields membership_topic proof with exact source identity;
        // omitting topicCheck, policyGeneration, nowMs, or currentTopic all fail closed.
        expect((await host.handle({ binding: r, messageId: "e-echo", text: "echo" }, { send: sendCapture })).status).toBe("delivered");
        expect(lastReply?.text).toContain("Echo topic:trees");
        expect(lastProof?.kind).toBe("membership_topic");
        if (lastProof?.kind !== "membership_topic") throw new Error("expected membership_topic proof");
        expect(lastProof.source).toBeDefined();
        const echoLive = journal.readLiveTopicState(r);
        expect(matchesScopedDisclosure(lastProof, r, true)).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            nowMs: echoLive.nowMs,
            currentTopic: echoLive.retained,
          } as unknown as Parameters<typeof matchesScopedDisclosure>[5]),
        ).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 2,
            nowMs: echoLive.nowMs,
            currentTopic: echoLive.retained,
          }),
        ).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            currentTopic: echoLive.retained,
          } as unknown as Parameters<typeof matchesScopedDisclosure>[5]),
        ).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            nowMs: echoLive.nowMs,
          }),
        ).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            nowMs: echoLive.nowMs,
            currentTopic: null,
          }),
        ).toBe(false);
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            nowMs: echoLive.nowMs,
            currentTopic: echoLive.retained,
          }),
        ).toBe(true);
        // Expired nowMs fails closed
        expect(
          matchesScopedDisclosure(lastProof, r, true, undefined, undefined, {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            nowMs: echoLive.nowMs + 60_000,
            currentTopic: echoLive.retained,
          }),
        ).toBe(false);

        // Revocation during transport.ready denies without calling send
        const beforeReadyDeny = sendCalls;
        expect(
          (
            await host.handle(
              { binding: r, messageId: "e-ready-deny", text: "echo" },
              {
                ready: () => {
                  topicAuth = false;
                  return true;
                },
                send: sendCapture,
              },
            )
          ).status,
        ).toBe("denied");
        expect(sendCalls).toBe(beforeReadyDeny);
        topicAuth = true;

        // Revocation asynchronously during transport.send fails matchesScopedDisclosure -> uncertain
        expect(
          (
            await host.handle(
              { binding: r, messageId: "e-send-rev", text: "echo" },
              {
                send: (actual, _reply, _s, proof) => {
                  topicAuth = false;
                  const live = journal.readLiveTopicState(actual);
                  return matchesScopedDisclosure(proof, actual, memberAuth, undefined, undefined, {
                    authorizedTopics: topicAuth ? allowedCatalog : [],
                    policyGeneration: 1,
                    nowMs: live.nowMs,
                    currentTopic: live.retained,
                  });
                },
              },
            )
          ).status,
        ).toBe("uncertain");
        topicAuth = true;

        // Async authorizeTopic advancing clock past captured.expiresAt does NOT pass expired topic,
        // and persisting the high-water prevents wall-clock rollback (even across restart) from resurrecting it.
        const rExp = { actorId: "actor:egress", conversationId: "room:async-exp" };
        const expBase = nowMs;
        expect((await host.handle({ binding: rExp, messageId: "ae-1", text: "seed" }, { send: sendCapture })).status).toBe("delivered");
        advanceDuringTopicAuth = 40_000;
        expect((await host.handle({ binding: rExp, messageId: "ae-2", text: "echo" }, { send: sendCapture })).status).toBe("delivered");
        expect(seenTurnTopic).toBeUndefined();
        // Roll wall clock backward before original expiry and verify no resurrection across restart
        const tmpRbPath = tmp.dbPath;
        let rbJournal = journal;
        nowMs = expBase + 5_000;
        rbJournal.close();
        rbJournal = new SqliteConversationJournal(tmpRbPath, { now: () => nowMs, ttlMs: 3_600_000 });
        const rbHost = new ScopedConversationHost({
          journal: rbJournal,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => true,
            policyGeneration: 1,
            ttlMs: 30_000,
          },
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: (turn) => {
            seenTurnTopic = turn.topic;
            return { kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" };
          },
        });
        expect(
          (
            await rbHost.handle(
              { binding: rExp, messageId: "ae-3", text: "echo" },
              {
                send: (actual, _reply, _s, proof) => {
                  const live = rbJournal.readLiveTopicState(actual);
                  return proof.kind === "membership_topic"
                    ? matchesScopedDisclosure(proof, actual, true, undefined, undefined, {
                        authorizedTopics: allowedCatalog,
                        policyGeneration: 1,
                        nowMs: live.nowMs,
                        currentTopic: live.retained,
                      })
                    : matchesScopedDisclosure(proof, actual, true);
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(seenTurnTopic).toBeUndefined();
        // Restore local reference for remaining tests using a fresh sub-journal
        rbJournal.close();
        nowMs = expBase + 50_000;
        const j3 = new SqliteConversationJournal(tmp.dbPath, { now: () => nowMs, ttlMs: 3_600_000 });
        const sendCapture3 = (
          actual: ConversationBinding,
          reply: ScopedConversationReply,
          _s: AbortSignal,
          proof: ScopedDisclosure,
        ) => {
          sendCalls++;
          lastReply = reply;
          lastProof = proof;
          if (proof.kind === "membership_topic") {
            const live = j3.readLiveTopicState(actual);
            return matchesScopedDisclosure(proof, actual, memberAuth, undefined, undefined, {
              authorizedTopics: topicAuth ? allowedCatalog : [],
              policyGeneration: 1,
              nowMs: live.nowMs,
              currentTopic: live.retained,
            });
          }
          return matchesScopedDisclosure(proof, actual, memberAuth);
        };
        const host3 = new ScopedConversationHost({
          journal: j3,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: () => topicAuth,
            policyGeneration: 1,
            maxTurns: 3,
            ttlMs: 30_000,
          },
          authorize: () => memberAuth,
          readScope: () => visible(alpha),
          propose: (turn) => {
            seenTurnTopic = turn.topic;
            if (turn.text === "seed") return { kind: "direct", text: "Seed", topic: "topic:trees" };
            if (turn.text === "reset") return { kind: "direct", text: "Reset", topic: null };
            if (turn.text === "plain") return { kind: "direct", text: "Plain" };
            return { kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" };
          },
        });
        try {
          // Post-send membership revocation delivers but does NOT persist topic
          const rMem = { actorId: "actor:egress", conversationId: "room:mem-rev" };
          expect(
            (
              await host3.handle(
                { binding: rMem, messageId: "mr-1", text: "seed" },
                {
                  send: (actual, reply, signal, proof) => {
                    const ok = sendCapture3(actual, reply, signal, proof);
                    memberAuth = false;
                    return ok;
                  },
                },
              )
            ).status,
          ).toBe("delivered");
          memberAuth = true;
          expect((await host3.handle({ binding: rMem, messageId: "mr-2", text: "echo" }, { send: sendCapture3 })).status).toBe("delivered");
          expect(seenTurnTopic).toBeUndefined();

          // Item 1 regression: slow initial seed claim pending across > maxTurns intervening opted-in no-topic claims
          // must NOT reappear younger once it later commits.
          const rSlowSeed = { actorId: "actor:egress", conversationId: "room:slow-seed" };
          let seedEntered!: () => void;
          let seedRelease!: () => void;
          const seedWait = new Promise<void>((res) => { seedEntered = res; });
          const seedGate = new Promise<void>((res) => { seedRelease = res; });
          const slowSeedCall = host3.handle(
            { binding: rSlowSeed, messageId: "ss-seed", text: "seed" },
            {
              send: async () => {
                seedEntered();
                await seedGate;
                return true;
              },
            },
          );
          await seedWait;
          for (let k = 1; k <= 4; k++) {
            expect((await host3.handle({ binding: rSlowSeed, messageId: `ss-mid-${k}`, text: "plain" }, { send: sendCapture3 })).status).toBe("delivered");
          }
          seedRelease();
          expect((await slowSeedCall).status).toBe("delivered");
          expect((await host3.handle({ binding: rSlowSeed, messageId: "ss-after", text: "echo" }, { send: sendCapture3 })).status).toBe("delivered");
          expect(seenTurnTopic).toBeUndefined();

          // Item 2 & 3 regression: captured A -> reset -> re-select same ID A invalidates stale captured identity
          // (both during transport.ready -> stale, and asynchronously inside transport.send -> uncertain).
          const rResel = { actorId: "actor:egress", conversationId: "room:reset-reselect" };
          expect((await host3.handle({ binding: rResel, messageId: "rr-seed", text: "seed" }, { send: sendCapture3 })).status).toBe("delivered");
          expect(
            (
              await host3.handle(
                { binding: rResel, messageId: "rr-ready-stale", text: "echo" },
                {
                  ready: async () => {
                    expect((await host3.handle({ binding: rResel, messageId: "rr-reset-1", text: "reset" }, { send: sendCapture3 })).status).toBe("delivered");
                    expect((await host3.handle({ binding: rResel, messageId: "rr-reseed-1", text: "seed" }, { send: sendCapture3 })).status).toBe("delivered");
                    return true;
                  },
                  send: sendCapture3,
                },
              )
            ).status,
          ).toBe("stale");
          // Now async reset + re-select of SAME ID inside transport.send fails exact source match -> uncertain
          expect(
            (
              await host3.handle(
                { binding: rResel, messageId: "rr-send-stale", text: "echo" },
                {
                  send: async (actual, _reply, _s, proof) => {
                    expect((await host3.handle({ binding: rResel, messageId: "rr-reset-2", text: "reset" }, { send: sendCapture3 })).status).toBe("delivered");
                    expect((await host3.handle({ binding: rResel, messageId: "rr-reseed-2", text: "seed" }, { send: sendCapture3 })).status).toBe("delivered");
                    const live = j3.readLiveTopicState(actual);
                    return matchesScopedDisclosure(proof, actual, true, undefined, undefined, {
                      authorizedTopics: allowedCatalog,
                      policyGeneration: 1,
                      nowMs: live.nowMs,
                      currentTopic: live.retained,
                    });
                  },
                },
              )
            ).status,
          ).toBe("uncertain");

          // Concurrent host configuration policy-generation fence: stale gen 1 cannot overwrite gen 2
          const rGen = { actorId: "actor:egress", conversationId: "room:gen-fence" };
          const gen2Host = new ScopedConversationHost({
            journal: j3,
            allowedTools: ["status"],
            topicRetention: {
              enabled: true,
              allowedTopics: allowedCatalog,
              authorizeTopic: () => true,
              policyGeneration: 2,
              ttlMs: 30_000,
            },
            authorize: () => true,
            readScope: () => visible(alpha),
            propose: (turn) =>
              turn.text === "rivers"
                ? { kind: "direct", text: "Rivers", topic: "topic:rivers" }
                : { kind: "direct", text: turn.topic ?? "none" },
          });
          const sendGen2 = (actual: ConversationBinding, _r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
            if (p.kind === "membership_topic") {
              const live = j3.readLiveTopicState(actual);
              return matchesScopedDisclosure(p, actual, true, undefined, undefined, {
                authorizedTopics: allowedCatalog,
                policyGeneration: 2,
                nowMs: live.nowMs,
                currentTopic: live.retained,
              });
            }
            return matchesScopedDisclosure(p, actual, true);
          };
          expect((await gen2Host.handle({ binding: rGen, messageId: "gf-1", text: "rivers" }, { send: sendGen2 })).status).toBe("delivered");
          // Stale gen 1 host confirms topic:trees -> must be fenced and NOT overwrite gen 2's topic:rivers
          expect((await host3.handle({ binding: rGen, messageId: "gf-2", text: "seed" }, { send: sendCapture3 })).status).toBe("delivered");
          let gen2Seen = "";
          expect(
            (
              await gen2Host.handle(
                { binding: rGen, messageId: "gf-3", text: "check" },
                {
                  send: (actual, reply, signal, p) => {
                    gen2Seen = reply.text;
                    return sendGen2(actual, reply, signal, p);
                  },
                },
              )
            ).status,
          ).toBe("delivered");
          expect(gen2Seen).toContain("topic:rivers");

          // Live-membership race inside async authorizeTopic (returns true while revoking membership):
          // 1. Before provider exposure -> denies and never invokes provider with retained topic.
          // 2. After confirmed send (during retention) -> delivers, but journal does NOT promote.
          const rRace = { actorId: "actor:egress", conversationId: "room:auth-topic-race" };
          let raceMember = true;
          let revokeOnTopicAuth = false;
          let raceProposeCalls = 0;
          let raceSeenTopic: string | undefined;
          let raceSendCount = 0;
          const raceHost = new ScopedConversationHost({
            journal: j3,
            allowedTools: ["status"],
            topicRetention: {
              enabled: true,
              allowedTopics: allowedCatalog,
              authorizeTopic: async () => {
                if (revokeOnTopicAuth) {
                  revokeOnTopicAuth = false;
                  raceMember = false;
                }
                return true;
              },
              policyGeneration: 1,
              ttlMs: 30_000,
            },
            authorize: () => raceMember,
            readScope: () => visible(alpha),
            propose: (turn) => {
              raceProposeCalls++;
              raceSeenTopic = turn.topic;
              if (turn.text === "seed") return { kind: "direct", text: "Seed", topic: "topic:trees" };
              return { kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" };
            },
          });
          const raceSend = (
            actual: ConversationBinding,
            _r: ScopedConversationReply,
            _s: AbortSignal,
            proof: ScopedDisclosure,
          ) => {
            raceSendCount++;
            const live = j3.readLiveTopicState(actual);
            return matchesScopedDisclosure(proof, actual, raceMember, undefined, undefined, {
              authorizedTopics: allowedCatalog,
              policyGeneration: 1,
              nowMs: live.nowMs,
              currentTopic: live.retained,
            });
          };
          expect((await raceHost.handle({ binding: rRace, messageId: "atr-seed", text: "seed" }, { send: raceSend })).status).toBe("delivered");
          // Flip membership false inside authorizeTopic right before exposure
          const callsBeforeExposureRace = raceProposeCalls;
          revokeOnTopicAuth = true;
          expect((await raceHost.handle({ binding: rRace, messageId: "atr-exp", text: "echo" }, { send: raceSend })).status).toBe("denied");
          expect(raceProposeCalls).toBe(callsBeforeExposureRace);
          raceMember = true;

          // Flip membership false inside authorizeTopic right after confirmed send (before retention)
          const rRetainRace = { actorId: "actor:egress", conversationId: "room:auth-retain-race" };
          let sendSeen = false;
          let authorizeCalls = 0;
          const retainRaceHost = new ScopedConversationHost({
            journal: j3,
            allowedTools: ["status"],
            topicRetention: {
              enabled: true,
              allowedTopics: allowedCatalog,
              authorizeTopic: async () => {
                // Only revoke during the post-send retention check (after send has definitively completed)
                if (sendSeen) {
                  sendSeen = false;
                  raceMember = false;
                }
                return true;
              },
              policyGeneration: 1,
              ttlMs: 30_000,
            },
            authorize: () => {
              authorizeCalls++;
              return raceMember;
            },
            readScope: () => visible(alpha),
            propose: (turn) => {
              raceSeenTopic = turn.topic;
              if (turn.text === "seed") return { kind: "direct", text: "Seed", topic: "topic:trees" };
              return { kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" };
            },
          });
          expect(
            (
              await retainRaceHost.handle(
                { binding: rRetainRace, messageId: "arr-1", text: "seed" },
                {
                  send: (actual, reply, signal, proof) => {
                    const ok = raceSend(actual, reply, signal, proof);
                    sendSeen = true;
                    return ok;
                  },
                },
              )
            ).status,
          ).toBe("delivered");
          expect(authorizeCalls).toBeGreaterThanOrEqual(4);
          raceMember = true;
          expect((await retainRaceHost.handle({ binding: rRetainRace, messageId: "arr-2", text: "echo" }, { send: raceSend })).status).toBe("delivered");
          expect(raceSeenTopic).toBeUndefined();

          // Readiness race: resetting + re-selecting inside the final authorize() await before proof construction
          // returns stale without calling transport.send.
          let mutateOnFinalAuth = false;
          let authStage = 0;
          const readyRaceHost = new ScopedConversationHost({
            journal: j3,
            allowedTools: ["status"],
            topicRetention: {
              enabled: true,
              allowedTopics: allowedCatalog,
              authorizeTopic: () => true,
              policyGeneration: 1,
              ttlMs: 30_000,
            },
            authorize: async () => {
              authStage++;
              if (mutateOnFinalAuth && authStage === 4) {
                mutateOnFinalAuth = false;
                expect((await host3.handle({ binding: rRace, messageId: "arr-reset", text: "reset" }, { send: sendCapture3 })).status).toBe("delivered");
                expect((await host3.handle({ binding: rRace, messageId: "arr-reseed", text: "seed" }, { send: sendCapture3 })).status).toBe("delivered");
              }
              return true;
            },
            readScope: () => visible(alpha),
            propose: (turn) => ({ kind: "direct", text: turn.topic ? `Echo ${turn.topic}` : "No topic" }),
          });
          const sendsBeforeReadyRace = raceSendCount;
          mutateOnFinalAuth = true;
          authStage = 0;
          expect((await readyRaceHost.handle({ binding: rRace, messageId: "arr-ready-stale", text: "echo" }, { send: raceSend })).status).toBe("stale");
          expect(raceSendCount).toBe(sendsBeforeReadyRace);
        } finally {
          j3.close();
          tmp.cleanup();
        }
        return;
      } finally {
        try { journal.close(); } catch { /* closed during restart test */ }
        tmp.cleanup();
      }
    }
  });

  it("reconciles exposeFacts and topicRetention on one host with strict 6-arg matchesScopedDisclosure", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const allowedCatalog = ["topic:trees", "topic:rivers"] as const;
      const scope = visible(alpha, beta);
      const exposedSteps: Array<{ step: number; topic?: string }> = [];
      let lastProof: ScopedDisclosure | undefined;
      let lastReply: ScopedConversationReply | undefined;
      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status", "risk"],
        exposeFacts: true,
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => true,
          policyGeneration: 1,
          maxTurns: 4,
          ttlMs: 60_000,
        },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          exposedSteps.push({ step: turn.outcomes.length, topic: turn.topic });
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "trees") return { kind: "direct", text: "Trees absorb CO2.", topic: "topic:trees" };
          if (turn.text === "status") return tool("status", { title: "Compile" });
          return { kind: "direct", text: turn.topic ? `Follow ${turn.topic}` : "None" };
        },
      });
      const r = { actorId: "actor:both", conversationId: "room:both" };
      const unifiedSend = (
        actual: ConversationBinding,
        reply: ScopedConversationReply,
        _signal: AbortSignal,
        proof: ScopedDisclosure,
      ) => {
        lastReply = reply;
        lastProof = proof;
        const live = journal.readLiveTopicState(actual);
        return matchesScopedDisclosure(proof, actual, true, scope, reply.facts, {
          authorizedTopics: allowedCatalog,
          policyGeneration: 1,
          nowMs: live.nowMs,
          currentTopic: live.retained,
        });
      };

      // 1. Direct topic turn: membership_topic proof, no reply.facts
      expect((await host.handle({ binding: r, messageId: "cb-1", text: "trees" }, { send: unifiedSend })).status).toBe("delivered");
      expect(lastReply?.code).toBe("direct");
      expect(lastReply?.facts).toBeUndefined();
      expect(lastProof?.kind).toBe("membership_topic");

      // 2. Task lookup turn: snapshot_facts proof, reply.facts present, topic omitted on step > 0
      exposedSteps.length = 0;
      expect((await host.handle({ binding: r, messageId: "cb-2", text: "status" }, { send: unifiedSend })).status).toBe("delivered");
      expect(lastReply?.code).toBe("facts");
      expect(lastReply?.facts).toBeDefined();
      expect(lastProof?.kind).toBe("snapshot_facts");
      expect(exposedSteps).toEqual([
        { step: 0, topic: "topic:trees" },
        { step: 1, topic: undefined },
      ]);
      const factsForNegativeCheck = lastReply!.facts!;

      // 3. Direct follow-up still sees retained topic; passing facts on membership_topic fails closed
      expect((await host.handle({ binding: r, messageId: "cb-3", text: "more" }, { send: unifiedSend })).status).toBe("delivered");
      expect(lastReply?.text).toContain("Follow topic:trees");
      expect(lastProof?.kind).toBe("membership_topic");
      const liveAfter = journal.readLiveTopicState(r);
      expect(
        matchesScopedDisclosure(lastProof!, r, true, scope, factsForNegativeCheck, {
          authorizedTopics: allowedCatalog,
          policyGeneration: 1,
          nowMs: liveAfter.nowMs,
          currentTopic: liveAfter.retained,
        }),
      ).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("keeps default direct reply and membership proof unchanged when exposeDirect is omitted or false, and validates option type", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      for (const bad of ["true", 1, null, {}]) {
        expect(
          () =>
            new ScopedConversationHost({
              journal,
              allowedTools: ["status"],
              exposeDirect: bad as unknown as boolean,
              authorize: () => true,
              readScope: () => {
                throw new Error("readScope must not be called");
              },
              propose: () => ({ kind: "direct", text: "Bonjour." }),
            }),
        ).toThrow(RangeError);
      }

      const defaultHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => {
          throw new Error("readScope must not be called");
        },
        propose: () => ({ kind: "direct", text: "Bonjour." }),
      });
      const falseHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: false,
        authorize: () => true,
        readScope: () => {
          throw new Error("readScope must not be called");
        },
        propose: () => ({ kind: "direct", text: "Bonjour." }),
      });

      const forgedDirect: ScopedDirectView = { notice: "general_explanation_no_lookup", body: "Bonjour." };
      for (const [label, host] of [
        ["omitted", defaultHost],
        ["false", falseHost],
      ] as const) {
        let seenReply: ScopedConversationReply | undefined;
        let seenProof: ScopedDisclosure | undefined;
        const b = { actorId: "actor:default", conversationId: `room:${label}` };
        const res = await host.handle(
          { binding: b, messageId: `def-${label}`, text: "salut" },
          {
            send: (actual, reply, _signal, proof) => {
              seenReply = reply;
              seenProof = proof;
              expect(matchesScopedDisclosure(proof, actual, true)).toBe(true);
              expect(matchesScopedDisclosure(proof, actual, true, undefined, undefined, undefined, forgedDirect)).toBe(false);
              return true;
            },
          },
        );
        expect(res).toMatchObject({ status: "delivered", code: "direct" });
        expect(Object.keys(seenReply!).sort()).toEqual(["code", "id", "text"]);
        expect(seenReply?.direct).toBeUndefined();
        expect(seenReply?.text).toBe("General provider explanation (this run performed no task lookup or action):\nBonjour.");
        expect(seenProof?.kind).toBe("membership");
        expect(Object.keys(seenProof!).sort()).toEqual(["bindingHash", "kind"]);
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("supports opt-in exposeDirect for localized no-lookup notices with zero goal reads and leaves controls unchanged", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const englishNotice = "General provider explanation (this run performed no task lookup or action):";
      const localizedNotices = {
        general_explanation_no_lookup: "Explication générale du fournisseur (aucune recherche ni action sur les tâches) :",
      } as const;
      let reads = 0;
      const bodyWithNotice = `${englishNotice}\nLigne 1\nLigne 2`;
      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        authorize: () => true,
        readScope: () => {
          reads++;
          throw new Error("readScope must not be called");
        },
        propose: (turn) => {
          if (turn.text === "bonjour") return { kind: "direct", text: "Bonjour." };
          if (turn.text === "embedded") return { kind: "direct", text: bodyWithNotice };
          if (turn.text === "trimmed") return { kind: "direct", text: "  Bonjour.\nSuite  " };
          if (turn.text === "action") return { kind: "read_only" };
          return { kind: "clarify" };
        },
      });
      const b = { actorId: "actor:fr", conversationId: "room:fr" };
      const deliver = async (messageId: string, text: string) => {
        let reply: ScopedConversationReply | undefined;
        let proof: ScopedDisclosure | undefined;
        const result = await host.handle(
          { binding: b, messageId, text },
          {
            send: (actual, r, _signal, p) => {
              reply = r;
              proof = p;
              return matchesScopedDisclosure(p, actual, true, undefined, undefined, undefined, r.direct);
            },
          },
        );
        return { result, reply: reply!, proof: proof! };
      };

      // 1. Short non-English direct reply
      const d1 = await deliver("fr-1", "bonjour");
      expect(d1.result).toMatchObject({ status: "delivered", code: "direct" });
      expect(Object.keys(d1.reply).sort()).toEqual(["code", "direct", "id", "text"]);
      expect(Object.isFrozen(d1.reply)).toBe(true);
      expect(Object.isFrozen(d1.reply.direct)).toBe(true);
      expect(d1.reply.text).toBe(`${englishNotice}\nBonjour.`);
      expect(d1.reply.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Bonjour." });
      expect(d1.proof.kind).toBe("membership");
      expect(Object.keys(d1.proof).sort()).toEqual(["bindingHash", "directHash", "kind"]);
      expect((d1.proof as { directHash: string }).directHash).toMatch(/^[a-f0-9]{64}$/);
      expect(`${localizedNotices[d1.reply.direct!.notice]}\n${d1.reply.direct!.body}`).toBe(
        `${localizedNotices.general_explanation_no_lookup}\nBonjour.`,
      );

      // 2. Body containing the English notice and newlines emits localized notice exactly once
      const d2 = await deliver("fr-2", "embedded");
      expect(d2.result).toMatchObject({ status: "delivered", code: "direct" });
      expect(d2.reply.text).toBe(`${englishNotice}\n${bodyWithNotice}`);
      expect(d2.reply.direct).toEqual({ notice: "general_explanation_no_lookup", body: bodyWithNotice });
      const localized = `${localizedNotices[d2.reply.direct!.notice]}\n${d2.reply.direct!.body}`;
      expect(localized.split(localizedNotices.general_explanation_no_lookup).length - 1).toBe(1);
      expect(localized.endsWith(bodyWithNotice)).toBe(true);

      // 3. Leading/trailing whitespace is trimmed consistently in reply.text and reply.direct.body
      const d3 = await deliver("fr-3", "trimmed");
      expect(d3.reply.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Bonjour.\nSuite" });
      expect(d3.reply.text).toBe(`${englishNotice}\nBonjour.\nSuite`);

      // 4. Controls (clarify, read_only, deterministic assent) omit reply.direct and proof.directHash
      for (const [mid, txt, expectedCode] of [
        ["fr-4", "clarify me", "clarify"],
        ["fr-5", "action", "read_only"],
        ["fr-6", "approve", "read_only"],
      ] as const) {
        const ctrl = await deliver(mid, txt);
        expect(ctrl.result).toMatchObject({ status: "delivered", code: expectedCode });
        expect(Object.keys(ctrl.reply).sort()).toEqual(["code", "id", "text"]);
        expect(ctrl.reply.direct).toBeUndefined();
        expect(ctrl.proof.kind).toBe("membership");
        expect(Object.keys(ctrl.proof).sort()).toEqual(["bindingHash", "kind"]);
      }
      expect(reads).toBe(0);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("forbids model control over notice, preserves post-lookup rejection, facts, selection, idempotency, and live membership checks", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:guard", conversationId: "room:guard" };
      let scope = visible(alpha, beta);
      let authorized = true;
      let sent = 0;

      // Extra fields on direct proposal rejected both with and without topicRetention
      for (const badProposal of [
        { kind: "direct", text: "Bonjour.", notice: "custom" },
        { kind: "direct", text: "Bonjour.", direct: { notice: "general_explanation_no_lookup", body: "Bonjour." } },
      ]) {
        const h1 = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          exposeDirect: true,
          authorize: () => true,
          readScope: () => {
            throw new Error("must not read");
          },
          propose: () => badProposal,
        });
        expect((await h1.handle({ binding: b, messageId: `bad-${Math.random()}`, text: "x" }, { send: () => true })).status).toBe("model_error");

        const h2 = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          exposeDirect: true,
          topicRetention: {
            enabled: true,
            allowedTopics: ["topic:alpha"],
            authorizeTopic: () => true,
          },
          authorize: () => true,
          readScope: () => {
            throw new Error("must not read");
          },
          propose: () => badProposal,
        });
        expect((await h2.handle({ binding: b, messageId: `bad-t-${Math.random()}`, text: "x" }, { send: () => true })).status).toBe("model_error");
      }

      // Direct reply after a tool call remains rejected as model_error
      const afterLookup = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => (turn.outcomes.length ? { kind: "direct", text: "Bonjour." } : tool("status", { title: "Compile" })),
      });
      expect((await afterLookup.handle({ binding: b, messageId: "after-1", text: "x" }, { send: () => true })).status).toBe("model_error");

      // Facts replies stay unchanged with exposeDirect: true (both exposeFacts false and true)
      for (const exposeFacts of [false, true]) {
        let seenReply: ScopedConversationReply | undefined;
        let seenProof: ScopedDisclosure | undefined;
        const factHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status", "risk"],
          exposeDirect: true,
          exposeFacts,
          authorize: () => authorized,
          readScope: () => scope,
          propose: (turn) => {
            if (turn.outcomes.length) return { kind: "finish" };
            if (turn.text === "select") return tool("status", { title: "Compile" });
            if (turn.text === "risk") return tool("risk", { selected: true });
            return { kind: "direct", text: "Bonjour." };
          },
        });
        const send = (actual: ConversationBinding, r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
          sent++;
          seenReply = r;
          seenProof = p;
          return matchesScopedDisclosure(p, actual, authorized, scope, r.facts, undefined, r.direct);
        };
        expect((await factHost.handle({ binding: b, messageId: `sel-${exposeFacts}`, text: "select" }, { send })).status).toBe("delivered");
        expect(seenReply?.code).toBe("facts");
        expect(seenReply?.direct).toBeUndefined();
        expect(seenProof?.kind).toBe(exposeFacts ? "snapshot_facts" : "snapshot");
        expect("directHash" in seenProof!).toBe(false);
        expect(Boolean(seenReply?.facts)).toBe(exposeFacts);

        // Direct reply preserves selection and idempotency
        expect((await factHost.handle({ binding: b, messageId: `dir-${exposeFacts}`, text: "explain" }, { send })).status).toBe("delivered");
        expect(seenReply?.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Bonjour." });
        expect((await factHost.handle({ binding: b, messageId: `dir-${exposeFacts}`, text: "explain" }, { send })).status).toBe("duplicate");
        expect((await factHost.handle({ binding: b, messageId: `dir-${exposeFacts}`, text: "other" }, { send })).status).toBe("conflict");

        expect((await factHost.handle({ binding: b, messageId: `risk-${exposeFacts}`, text: "risk" }, { send })).status).toBe("delivered");
        expect(seenReply?.text).toContain('Visible goal "Compile"');

        // Revoked membership at readiness returns denied without invoking send
        const beforeSent = sent;
        expect(
          (
            await factHost.handle(
              { binding: b, messageId: `revoked-${exposeFacts}`, text: "explain" },
              {
                ready: () => {
                  authorized = false;
                  return true;
                },
                send,
              },
            )
          ).status,
        ).toBe("denied");
        expect(sent).toBe(beforeSent);
        authorized = true;
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("fails closed in matchesScopedDisclosure on missing, tampered, invalid, or cross-proof direct views", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:verify", conversationId: "room:verify" };
      const scope = visible(alpha);
      let directProof: ScopedDisclosure | undefined;
      let directView: ScopedDirectView | undefined;
      let snapProof: ScopedDisclosure | undefined;
      let snapFactsProof: ScopedDisclosure | undefined;
      let snapFactsView: ScopedConversationReply["facts"] | undefined;
      let plainMemberProof: ScopedDisclosure | undefined;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        exposeFacts: true,
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "direct") return { kind: "direct", text: "Bonjour." };
          if (turn.text === "facts") return tool("status", { title: "Compile" });
          return { kind: "clarify" };
        },
      });
      await host.handle(
        { binding: b, messageId: "v-1", text: "direct" },
        {
          send: (actual, r, _s, p) => {
            directProof = p;
            directView = r.direct;
            return matchesScopedDisclosure(p, actual, true, undefined, undefined, undefined, r.direct);
          },
        },
      );
      await host.handle(
        { binding: b, messageId: "v-2", text: "facts" },
        {
          send: (actual, r, _s, p) => {
            snapFactsProof = p;
            snapFactsView = r.facts;
            return matchesScopedDisclosure(p, actual, true, scope, r.facts);
          },
        },
      );
      await host.handle(
        { binding: b, messageId: "v-3", text: "clarify" },
        {
          send: (actual, _r, _s, p) => {
            plainMemberProof = p;
            return matchesScopedDisclosure(p, actual, true);
          },
        },
      );
      const plainFactHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: false,
        exposeFacts: false,
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => (turn.outcomes.length ? { kind: "finish" } : tool("status", { title: "Compile" })),
      });
      await plainFactHost.handle(
        { binding: b, messageId: "v-4", text: "facts" },
        {
          send: (actual, _r, _s, p) => {
            snapProof = p;
            return matchesScopedDisclosure(p, actual, true, scope);
          },
        },
      );

      // Valid baseline
      expect(matchesScopedDisclosure(directProof!, b, true, undefined, undefined, undefined, directView)).toBe(true);
      // Missing 7th arg
      expect(matchesScopedDisclosure(directProof!, b, true)).toBe(false);
      // Wrong auth / binding / facts passed
      expect(matchesScopedDisclosure(directProof!, b, false, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure(directProof!, { ...b, actorId: "other" }, true, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure(directProof!, b, true, undefined, snapFactsView, undefined, directView)).toBe(false);
      // Tampered direct views
      const badDirects: unknown[] = [
        { notice: "custom", body: "Bonjour." },
        { notice: "general_explanation_no_lookup", body: "Bonsoir." },
        { notice: "general_explanation_no_lookup", body: "Bonjour.", extra: true },
        { notice: "general_explanation_no_lookup", body: " Bonjour. " },
        { notice: "general_explanation_no_lookup", body: "" },
        { notice: "general_explanation_no_lookup", body: "a".repeat(2049) },
        { notice: "general_explanation_no_lookup", body: "bad\u0007text" },
        "not-an-object",
      ];
      for (const bad of badDirects) {
        expect(matchesScopedDisclosure(directProof!, b, true, undefined, undefined, undefined, bad as ScopedDirectView)).toBe(false);
      }
      // Tampered proofs
      expect(matchesScopedDisclosure({ ...directProof!, directHash: "0".repeat(64) } as ScopedDisclosure, b, true, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure({ ...directProof!, directHash: "not-hex" } as ScopedDisclosure, b, true, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure({ ...directProof!, extra: 1 } as unknown as ScopedDisclosure, b, true, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure({ kind: "membership", bindingHash: directProof!.bindingHash }, b, true, undefined, undefined, undefined, directView)).toBe(false);
      // Cross-proof rejection
      expect(matchesScopedDisclosure(plainMemberProof!, b, true, undefined, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure(snapProof!, b, true, scope, undefined, undefined, directView)).toBe(false);
      expect(matchesScopedDisclosure(snapFactsProof!, b, true, scope, snapFactsView, undefined, directView)).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("composes exposeDirect, exposeFacts, and topicRetention on one host with strict 7-arg matchesScopedDisclosure", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const allowedCatalog = ["topic:trees", "topic:rivers"] as const;
      const scope = visible(alpha, beta);
      const b = { actorId: "actor:triple", conversationId: "room:triple" };
      let topicAuth = true;
      let reads = 0;
      let lastReply: ScopedConversationReply | undefined;
      let lastProof: ScopedDisclosure | undefined;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        exposeFacts: true,
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => topicAuth,
          policyGeneration: 1,
          maxTurns: 4,
          ttlMs: 60_000,
        },
        authorize: () => true,
        readScope: () => {
          reads++;
          return scope;
        },
        propose: (turn) => {
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "trees") return { kind: "direct", text: "Trees absorb CO2.", topic: "topic:trees" };
          if (turn.text === "more") return { kind: "direct", text: `Follow ${turn.topic ?? "none"}` };
          if (turn.text === "clear") return { kind: "direct", text: "Cleared.", topic: null };
          if (turn.text === "status") return tool("status", { title: "Compile" });
          return { kind: "clarify" };
        },
      });
      const send = (actual: ConversationBinding, reply: ScopedConversationReply, _s: AbortSignal, proof: ScopedDisclosure) => {
        lastReply = reply;
        lastProof = proof;
        const live = journal.readLiveTopicState(actual);
        return matchesScopedDisclosure(
          proof,
          actual,
          true,
          scope,
          reply.facts,
          {
            authorizedTopics: allowedCatalog,
            policyGeneration: 1,
            nowMs: live.nowMs,
            currentTopic: live.retained,
          },
          reply.direct,
        );
      };

      // 1. Direct turn proposing topic -> membership_topic with directHash, zero goal reads
      expect((await host.handle({ binding: b, messageId: "t-1", text: "trees" }, { send })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("membership_topic");
      expect("directHash" in lastProof!).toBe(true);
      expect(lastReply?.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Trees absorb CO2." });
      expect(reads).toBe(0);
      const live1 = journal.readLiveTopicState(b);
      const validTopicCheck1 = { authorizedTopics: allowedCatalog, policyGeneration: 1, nowMs: live1.nowMs, currentTopic: live1.retained };
      expect(matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, undefined, lastReply!.direct)).toBe(false);
      expect(matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, validTopicCheck1, undefined)).toBe(false);
      expect(
        matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, validTopicCheck1, {
          notice: "general_explanation_no_lookup",
          body: "Tampered",
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          lastProof!,
          b,
          true,
          undefined,
          undefined,
          { ...validTopicCheck1, authorizedTopics: [] },
          lastReply!.direct,
        ),
      ).toBe(false);
      expect(matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, validTopicCheck1, lastReply!.direct)).toBe(true);

      // 2. Follow-up direct turn using retained topic -> membership_topic with source AND directHash, zero goal reads
      expect((await host.handle({ binding: b, messageId: "t-2", text: "more" }, { send })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("membership_topic");
      expect("source" in lastProof! && "directHash" in lastProof!).toBe(true);
      expect(lastReply?.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Follow topic:trees" });
      expect(reads).toBe(0);
      const live2 = journal.readLiveTopicState(b);
      const validTopicCheck2 = { authorizedTopics: allowedCatalog, policyGeneration: 1, nowMs: live2.nowMs, currentTopic: live2.retained };
      expect(matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, validTopicCheck2, undefined)).toBe(false);
      expect(
        matchesScopedDisclosure(
          lastProof!,
          b,
          true,
          undefined,
          undefined,
          { ...validTopicCheck2, nowMs: live2.retained!.expiresAt },
          lastReply!.direct,
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          lastProof!,
          b,
          true,
          undefined,
          undefined,
          { ...validTopicCheck2, currentTopic: null },
          lastReply!.direct,
        ),
      ).toBe(false);
      expect(matchesScopedDisclosure(lastProof!, b, true, undefined, undefined, validTopicCheck2, lastReply!.direct)).toBe(true);

      // 3. Direct turn clearing topic when no retained topic is exposed -> membership with directHash
      const bClear = { actorId: "actor:triple", conversationId: "room:clear" };
      expect((await host.handle({ binding: bClear, messageId: "t-3", text: "clear" }, { send })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("membership");
      expect("directHash" in lastProof!).toBe(true);
      expect(lastReply?.direct).toEqual({ notice: "general_explanation_no_lookup", body: "Cleared." });
      expect(matchesScopedDisclosure(lastProof!, bClear, true, undefined, undefined, undefined, lastReply!.direct)).toBe(true);
      expect(matchesScopedDisclosure(lastProof!, bClear, true)).toBe(false);
      expect(reads).toBe(0);

      // 4. Fact turn on same host -> snapshot_facts without reply.direct or directHash
      expect((await host.handle({ binding: b, messageId: "t-4", text: "status" }, { send })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("snapshot_facts");
      expect(lastReply?.facts).toBeDefined();
      expect(lastReply?.direct).toBeUndefined();
      expect("directHash" in lastProof!).toBe(false);
      expect(
        matchesScopedDisclosure(lastProof!, b, true, scope, lastReply!.facts, undefined, {
          notice: "general_explanation_no_lookup",
          body: "Forged",
        }),
      ).toBe(false);
      expect(matchesScopedDisclosure(lastProof!, b, true, scope, lastReply!.facts)).toBe(true);
      expect(reads).toBe(2);

      // 5. membership_topic without directHash rejects a supplied direct arg
      const noDirectTopicHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: false,
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => topicAuth,
          policyGeneration: 1,
        },
        authorize: () => true,
        readScope: () => scope,
        propose: () => ({ kind: "direct", text: "Rivers flow.", topic: "topic:rivers" }),
      });
      const bPlainTopic = { actorId: "actor:triple", conversationId: "room:plaintopic" };
      expect((await noDirectTopicHost.handle({ binding: bPlainTopic, messageId: "t-5", text: "rivers" }, { send })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("membership_topic");
      expect("directHash" in lastProof!).toBe(false);
      const livePlain = journal.readLiveTopicState(bPlainTopic);
      expect(
        matchesScopedDisclosure(
          lastProof!,
          bPlainTopic,
          true,
          undefined,
          undefined,
          { authorizedTopics: allowedCatalog, policyGeneration: 1, nowMs: livePlain.nowMs, currentTopic: livePlain.retained },
          { notice: "general_explanation_no_lookup", body: "Rivers flow." },
        ),
      ).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("keeps reasoning disabled by default and validates reasoning configuration", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const invalidConfigs: unknown[] = [
        null,
        "yes",
        { enabled: "true" },
        { enabled: true },
        { enabled: true, capabilities: [] },
        { enabled: true, capabilities: ["unknown"] },
        { enabled: true, capabilities: ["list_goals", "list_goals"] },
        { enabled: true, capabilities: ["goal_detail"] },
        { enabled: true, capabilities: ["list_goals"], maxReads: 0 },
        { enabled: true, capabilities: ["list_goals"], maxReads: 6 },
      ];
      for (const bad of invalidConfigs) {
        expect(
          () =>
            new ScopedConversationHost({
              journal,
              allowedTools: ["status"],
              reasoning: bad as ScopedConversationOptions["reasoning"],
              authorize: () => true,
              readScope: () => visible(alpha),
              propose: () => ({ kind: "clarify" }),
            }),
        ).toThrow(RangeError);
      }
      expect(
        () =>
          new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            maxModelTurns: 5,
            authorize: () => true,
            readScope: () => visible(alpha),
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);
      expect(
        () =>
          new ScopedConversationHost({
            journal,
            allowedTools: ["status"],
            reasoning: { enabled: false, capabilities: ["list_goals"] },
            maxModelTurns: 5,
            authorize: () => true,
            readScope: () => visible(alpha),
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);

      // Default host omits capabilities/observations and rejects read/synthesize proposals
      let sawCapabilities = false;
      let sawObservations = false;
      const defaultHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => {
          throw new Error("readScope must not be called");
        },
        propose: (turn) => {
          sawCapabilities = "capabilities" in turn;
          sawObservations = "observations" in turn;
          return turn.text === "r"
            ? { kind: "read", capability: "list_goals" }
            : { kind: "synthesize", evidence: [], needsClarification: true };
        },
      });
      const b = { actorId: "actor:def-r", conversationId: "room:def-r" };
      expect((await defaultHost.handle({ binding: b, messageId: "dr-1", text: "r" }, { send: () => true })).status).toBe("model_error");
      expect((await defaultHost.handle({ binding: b, messageId: "dr-2", text: "s" }, { send: () => true })).status).toBe("model_error");
      expect(sawCapabilities).toBe(false);
      expect(sawObservations).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("supports adaptive opt-in reasoning over authorized goal sets with opaque refs and explicit partial coverage", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const secretDepId = "goal-secret-dep-1";
      const secretInputId = "goal-secret-input-2";
      const runReasoningScenario = async (goalDepPhase: ConversationGoal["phase"], goalDepBlocker: ConversationGoal["blocker"], scopeComplete: boolean, detailComplete: boolean) => {
        const g1: ConversationGoal = { id: secretDepId, title: "Migrate Schema", phase: goalDepPhase, blocker: goalDepBlocker };
        const g2: ConversationGoal = { id: secretInputId, title: "Draft Spec", phase: "waiting_input", blocker: "input" };
        const scope: ConversationScope = { status: "visible", complete: scopeComplete, goals: [g1, g2] };
        const detailsMap = new Map<string, Extract<ScopedGoalDetail, { status: "visible" }>>([
          [
            secretDepId,
            {
              status: "visible",
              goalId: secretDepId,
              complete: detailComplete,
              facts: [{ key: "stage", value: goalDepPhase === "completed" ? "done" : "blocked_on_upstream" }],
            },
          ],
          [
            secretInputId,
            {
              status: "visible",
              goalId: secretInputId,
              complete: detailComplete,
              facts: [{ key: "missing", value: "owner_confirmation" }],
            },
          ],
        ]);
        const inspectedGoalIds: string[] = [];
        const observedTraces: Array<readonly ScopedReasoningObservation[]> = [];
        let lastReply: ScopedConversationReply | undefined;
        let lastProof: ScopedDisclosure | undefined;

        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status", "blocker", "risk"],
          maxModelTurns: 5,
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_status", "goal_blocker", "goal_risk", "goal_detail"],
            maxReads: 4,
            readDetail: (_b, goalId) => {
              inspectedGoalIds.push(goalId);
              return detailsMap.get(goalId) ?? { status: "not_found" };
            },
          },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            observedTraces.push(obs);
            expect(Object.isFrozen(turn.capabilities)).toBe(true);
            expect(Object.isFrozen(obs)).toBe(true);
            expect(JSON.stringify(obs)).not.toContain(secretDepId);
            expect(JSON.stringify(obs)).not.toContain(secretInputId);

            if (obs.length === 0) {
              return { kind: "read", capability: "list_goals" };
            }
            const listObs = obs[0];
            if (listObs.capability !== "list_goals") return { kind: "clarify" };
            if (obs.length === 1) {
              // Adaptive branch: inspect the completed goal if any, otherwise inspect the waiting_input goal
              const completed = listObs.items.find((i) => i.phase === "completed");
              const waiting = listObs.items.find((i) => i.phase === "waiting_input");
              const chosen = completed ?? waiting ?? listObs.items[0];
              return { kind: "read", capability: "goal_detail", target: { ref: chosen.goalRef } };
            }
            if (obs.length === 2 && turn.text === "compare with blocker and risk") {
              const other = listObs.items.find((i) => i.title === "Draft Spec")!;
              return { kind: "read", capability: "goal_blocker", target: { ref: other.goalRef } };
            }
            const detailObs = obs[1];
            const firstCompleted = listObs.items.find((i) => i.phase === "completed");
            const inputItem = listObs.items.find((i) => i.phase === "waiting_input")!;
            const depItem = listObs.items.find((i) => i.title === "Migrate Schema")!;
            if (detailObs.capability === "goal_detail" && detailObs.outcome === "found") {
              const evidence = [
                {
                  goalRef: depItem.goalRef,
                  observationRefs: firstCompleted ? [listObs.ref, detailObs.ref] : [listObs.ref],
                  classification: firstCompleted ? ("completed" as const) : ("blocked" as const),
                },
                {
                  goalRef: inputItem.goalRef,
                  observationRefs: firstCompleted ? [listObs.ref] : [listObs.ref, detailObs.ref],
                  classification: "needs_input" as const,
                },
              ];
              return {
                kind: "synthesize",
                evidence,
                suggestions: [
                  {
                    goalRef: (firstCompleted ?? inputItem).goalRef,
                    text: firstCompleted ? "Confirm follow-on verification." : "Provide the requested input to unblock progress.",
                  },
                ],
              };
            }
            return { kind: "clarify" };
          },
        });

        const b = {
          actorId: "actor:reason",
          conversationId: `room:${goalDepPhase}:${scopeComplete}:${detailComplete}`,
        };
        const result = await host.handle(
          { binding: b, messageId: "m-1", text: "which work could move forward and why?" },
          {
            send: (actual, reply, _signal, proof) => {
              lastReply = reply;
              lastProof = proof;
              const freshDetails =
                proof.kind === "snapshot_synthesis" && proof.detailGoalRefs
                  ? proof.detailGoalRefs.map((ref) => {
                      const resolved = resolveScopedGoalRef(actual, scope, ref)!;
                      return detailsMap.get(resolved.id)!;
                    })
                  : undefined;
              return matchesScopedDisclosure(proof, actual, true, scope, undefined, undefined, undefined, {
                synthesis: reply.synthesis!,
                ...(freshDetails ? { details: freshDetails } : {}),
              });
            },
          },
        );
        return { result, reply: lastReply!, proof: lastProof!, inspectedGoalIds, observedTraces, scope, detailsMap, b };
      };

      // Session A: g1 waiting on dependency -> inspects g2 (waiting_input)
      const sessionA = await runReasoningScenario("queued", "dependency", true, true);
      expect(sessionA.result).toMatchObject({ status: "delivered", code: "synthesis" });
      expect(sessionA.inspectedGoalIds).toEqual([secretInputId, secretInputId, secretInputId]); // initial + pre-proposal recheck + readiness recheck
      expect(sessionA.reply.text).not.toContain(secretDepId);
      expect(sessionA.reply.text).not.toContain(secretInputId);
      expect(sessionA.reply.synthesis?.complete).toBe(true);
      expect(sessionA.reply.synthesis?.coverage).toBe("full");
      expect(sessionA.reply.synthesis?.suggestionsNotice).toBe("provider_suggestion_unverified");
      expect(sessionA.reply.text).toContain("Provider suggestions (unverified model commentary; no action taken or authorized):");
      expect(sessionA.reply.text).toContain("Provide the requested input");
      expect(sessionA.proof.kind).toBe("snapshot_synthesis");

      // Session B: identical question & titles, g1 completed -> adaptive next read switches to g1!
      const sessionB = await runReasoningScenario("completed", "none", true, true);
      expect(sessionB.result).toMatchObject({ status: "delivered", code: "synthesis" });
      expect(sessionB.inspectedGoalIds).toEqual([secretDepId, secretDepId, secretDepId]);
      expect(sessionB.reply.text).toContain("[completed]");
      expect(sessionB.reply.text).toContain("Confirm follow-on verification.");

      // Session C: partial scope + partial detail coverage surfaced explicitly
      const sessionC = await runReasoningScenario("queued", "dependency", false, false);
      expect(sessionC.result).toMatchObject({ status: "delivered", code: "synthesis" });
      expect(sessionC.reply.synthesis?.complete).toBe(false);
      expect(sessionC.reply.synthesis?.coverage).toBe("partial");
      expect(sessionC.reply.synthesis?.scopeComplete).toBe(false);
      expect(sessionC.reply.text).toContain("Partial result:");
      expect(sessionC.reply.text).toContain("details (partial):");
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("preserves zero goal reads on general questions, scoped follow-up semantics, clarification, and failure isolation", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      let scopeReads = 0;
      let detailReads = 0;
      let failScope = false;
      const scope = visible(alpha, beta);
      const dupScope = visible(alpha, { ...beta, title: "COMPILE" });
      let currentScope = scope;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        reasoning: {
          enabled: true,
          capabilities: ["list_goals", "goal_status", "goal_blocker", "goal_risk", "goal_detail"],
          readDetail: (_b, goalId) => {
            detailReads++;
            return { status: "visible", goalId, complete: true, facts: [{ key: "phase_note", value: "active" }] };
          },
        },
        authorize: () => true,
        readScope: () => {
          scopeReads++;
          if (failScope) throw new Error("private backend error");
          return currentScope;
        },
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (turn.text === "general") return { kind: "direct", text: "A goal tracks desired state." };
          if (turn.text === "one") {
            if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
            const found = obs[0];
            if (found.capability === "goal_status" && found.outcome === "found") {
              return {
                kind: "synthesize",
                evidence: [{ goalRef: found.goal.goalRef, observationRefs: [found.ref], classification: "in_progress" }],
              };
            }
            return { kind: "clarify" };
          }
          if (turn.text === "selected") {
            if (obs.length === 0) return { kind: "read", capability: "goal_blocker", target: { selected: true } };
            const found = obs[0];
            if (found.capability === "goal_blocker" && found.outcome === "found") {
              return {
                kind: "synthesize",
                evidence: [{ goalRef: found.goal.goalRef, observationRefs: [found.ref] }],
              };
            }
            return { kind: "synthesize", evidence: [], needsClarification: true };
          }
          if (turn.text === "both") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return {
                kind: "synthesize",
                evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })),
              };
            }
          }
          if (turn.text === "dup") {
            if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
            return { kind: "synthesize", evidence: [], needsClarification: true };
          }
          return { kind: "clarify" };
        },
      });
      const send: ScopedConversationTransport["send"] = (actual, reply, _s, proof) => {
        if (proof.kind === "snapshot_synthesis") {
          return matchesScopedDisclosure(proof, actual, true, currentScope, undefined, undefined, undefined, {
            synthesis: reply.synthesis!,
          });
        }
        return matchesScopedDisclosure(proof, actual, true, currentScope, reply.facts, undefined, reply.direct);
      };

      const b = { actorId: "actor:iso", conversationId: "room:iso" };
      // 1. General question -> zero goal reads
      expect((await host.handle({ binding: b, messageId: "i-1", text: "general" }, { send })).status).toBe("delivered");
      expect(scopeReads).toBe(0);
      expect(detailReads).toBe(0);

      // 2. Failing read does NOT disable next general question
      failScope = true;
      expect((await host.handle({ binding: b, messageId: "i-2", text: "one" }, { send })).status).toBe("tool_error");
      failScope = false;
      expect((await host.handle({ binding: b, messageId: "i-3", text: "general" }, { send })).status).toBe("delivered");

      // 3. Single-goal confirmed synthesis sets scoped selection (uncertain does NOT)
      expect((await host.handle({ binding: b, messageId: "i-4", text: "one" }, { send: () => false })).status).toBe("uncertain");
      let seenReply: ScopedConversationReply | undefined;
      await host.handle(
        { binding: b, messageId: "i-5", text: "selected" },
        {
          send: (a, r, s, p) => {
            seenReply = r;
            return send(a, r, s, p);
          },
        },
      );
      expect(seenReply?.synthesis?.evidence).toHaveLength(0);

      expect((await host.handle({ binding: b, messageId: "i-6", text: "one" }, { send })).status).toBe("delivered");
      // Same binding resolves selection
      await host.handle(
        { binding: b, messageId: "i-7", text: "selected" },
        {
          send: (a, r, s, p) => {
            seenReply = r;
            return send(a, r, s, p);
          },
        },
      );
      expect(seenReply?.synthesis?.evidence[0]?.title).toBe("Compile");

      // Different actor or conversation does NOT cross selection
      for (const other of [
        { actorId: "actor:other", conversationId: b.conversationId },
        { actorId: b.actorId, conversationId: "room:other" },
      ]) {
        await host.handle(
          { binding: other, messageId: "i-other", text: "selected" },
          {
            send: (a, r, s, p) => {
              seenReply = r;
              return send(a, r, s, p);
            },
          },
        );
        expect(seenReply?.synthesis?.evidence).toHaveLength(0);
      }

      // 4. Multi-goal synthesis clears single-goal selection
      expect((await host.handle({ binding: b, messageId: "i-8", text: "both" }, { send })).status).toBe("delivered");
      await host.handle(
        { binding: b, messageId: "i-9", text: "selected" },
        {
          send: (a, r, s, p) => {
            seenReply = r;
            return send(a, r, s, p);
          },
        },
      );
      expect(seenReply?.synthesis?.evidence).toHaveLength(0);

      // 5. Ambiguous duplicate title yields needsClarification synthesis
      currentScope = dupScope;
      await host.handle(
        { binding: b, messageId: "i-10", text: "dup" },
        {
          send: (a, r, s, p) => {
            seenReply = r;
            return send(a, r, s, p);
          },
        },
      );
      expect(seenReply?.synthesis?.needsClarification).toBe(true);
      expect(seenReply?.synthesis?.evidence).toHaveLength(0);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("rejects stale refs, untrusted detail content, contradictory claims, mixed tools, and budget overruns", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:sec", conversationId: "room:sec" };
      const scope = visible(alpha, beta);
      const validRef = `g_${"a".repeat(16)}`;
      let detailBehavior: () => unknown = () => ({ status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "ok", value: "yes" }] });
      let currentScope = scope;

      const makeHost = (proposeFn: ScopedConversationOptions["propose"], maxReads = 2, maxModelTurns = 4) =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          maxModelTurns,
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_status", "goal_detail"],
            maxReads,
            readDetail: () => detailBehavior() as ScopedGoalDetail,
          },
          authorize: () => true,
          readScope: () => currentScope,
          propose: proposeFn,
        });

      // Untrusted readDetail payloads fail closed as tool_error
      const badDetails: unknown[] = [
        { status: "visible", goalId: beta.id, complete: true, facts: [] },
        { status: "visible", goalId: alpha.id, complete: true, facts: [], secret: "token" },
        { status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "BAD", value: "x" }] },
        { status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "ok", value: "line1\nline2" }] },
        { status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "ok", value: "a".repeat(121) }] },
        { status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "dup", value: "1" }, { key: "dup", value: "2" }] },
        { status: "visible", goalId: alpha.id, complete: true, facts: Array.from({ length: 9 }, (_, i) => ({ key: `k${i}`, value: "v" })) },
      ];
      for (const [idx, bad] of badDetails.entries()) {
        detailBehavior = () => bad;
        const h = makeHost(() => ({ kind: "read", capability: "goal_detail", target: { title: "Compile" } }));
        expect((await h.handle({ binding: b, messageId: `bd-${idx}`, text: "x" }, { send: () => true })).status).toBe("tool_error");
      }

      // readDetail denied -> denied
      detailBehavior = () => ({ status: "denied" });
      expect(
        (await makeHost(() => ({ kind: "read", capability: "goal_detail", target: { title: "Compile" } })).handle(
          { binding: b, messageId: "dd-1", text: "x" },
          { send: () => true },
        )).status,
      ).toBe("denied");

      // Scope mutation at readiness -> stale (send not called)
      let sent = 0;
      const scopeChangeHost = makeHost((turn) => {
        const obs = turn.observations ?? [];
        if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
        const f = obs[0];
        if (f.capability === "goal_status" && f.outcome === "found") {
          return { kind: "synthesize", evidence: [{ goalRef: f.goal.goalRef, observationRefs: [f.ref] }] };
        }
        return { kind: "clarify" };
      });
      expect(
        (await scopeChangeHost.handle(
          { binding: b, messageId: "sc-1", text: "x" },
          {
            ready: () => {
              currentScope = visible({ ...alpha, phase: "failed" }, beta);
              return true;
            },
            send: () => {
              sent++;
              return true;
            },
          },
        )).status,
      ).toBe("stale");
      expect(sent).toBe(0);
      currentScope = scope;

      // Detail mutation at readiness -> stale
      let detailCalls = 0;
      detailBehavior = () => {
        detailCalls++;
        return { status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "step", value: detailCalls === 1 ? "one" : "two" }] };
      };
      const detailChangeHost = makeHost((turn) => {
        const obs = turn.observations ?? [];
        if (obs.length === 0) return { kind: "read", capability: "goal_detail", target: { title: "Compile" } };
        const f = obs[0];
        if (f.capability === "goal_detail" && f.outcome === "found") {
          return { kind: "synthesize", evidence: [{ goalRef: f.goal.goalRef, observationRefs: [f.ref] }] };
        }
        return { kind: "clarify" };
      });
      expect((await detailChangeHost.handle({ binding: b, messageId: "dc-1", text: "x" }, { send: () => true })).status).toBe("stale");

      // Unobserved goalRef in read or synthesize -> stale
      expect(
        (await makeHost(() => ({ kind: "read", capability: "goal_status", target: { ref: validRef } })).handle(
          { binding: b, messageId: "sr-1", text: "x" },
          { send: () => true },
        )).status,
      ).toBe("stale");
      expect(
        (await makeHost((turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          return { kind: "synthesize", evidence: [{ goalRef: validRef, observationRefs: [obs[0].ref] }] };
        }).handle({ binding: b, messageId: "sr-2", text: "x" }, { send: () => true })).status,
      ).toBe("stale");

      // Contradictory classification -> model_error
      expect(
        (await makeHost((turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
          const f = obs[0];
          if (f.capability === "goal_status" && f.outcome === "found") {
            return {
              kind: "synthesize",
              evidence: [{ goalRef: f.goal.goalRef, observationRefs: [f.ref], classification: "blocked" }],
            };
          }
          return { kind: "clarify" };
        }).handle({ binding: b, messageId: "cc-1", text: "x" }, { send: () => true })).status,
      ).toBe("model_error");

      // detail_observed without goal_detail -> model_error
      expect(
        (await makeHost((turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
          const f = obs[0];
          if (f.capability === "goal_status" && f.outcome === "found") {
            return {
              kind: "synthesize",
              evidence: [{ goalRef: f.goal.goalRef, observationRefs: [f.ref], classification: "detail_observed" }],
            };
          }
          return { kind: "clarify" };
        }).handle({ binding: b, messageId: "cc-2", text: "x" }, { send: () => true })).status,
      ).toBe("model_error");

      // Direct prose after read -> model_error
      expect(
        (await makeHost((turn) =>
          (turn.observations ?? []).length ? { kind: "direct", text: "unsafe prose" } : { kind: "read", capability: "list_goals" },
        ).handle({ binding: b, messageId: "dp-1", text: "x" }, { send: () => true })).status,
      ).toBe("model_error");

      // Mixing classic tool and reasoning read -> model_error
      expect(
        (await makeHost((turn) =>
          (turn.observations ?? []).length ? tool("status", { title: "Compile" }) : { kind: "read", capability: "list_goals" },
        ).handle({ binding: b, messageId: "mix-1", text: "x" }, { send: () => true })).status,
      ).toBe("model_error");

      // Exceeding maxReads -> budget
      expect(
        (await makeHost(() => ({ kind: "read", capability: "list_goals" }), 1, 4).handle(
          { binding: b, messageId: "bg-1", text: "x" },
          { send: () => true },
        )).status,
      ).toBe("budget");

      // Duplicate & conflict idempotency on reasoning turn
      detailBehavior = () => ({ status: "visible", goalId: alpha.id, complete: true, facts: [] });
      const okHost = makeHost((turn) => {
        const obs = turn.observations ?? [];
        if (obs.length === 0) return { kind: "read", capability: "list_goals" };
        const l = obs[0];
        if (l.capability === "list_goals") {
          return { kind: "synthesize", evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref] }] };
        }
        return { kind: "clarify" };
      });
      expect((await okHost.handle({ binding: b, messageId: "idem-r", text: "same" }, { send: () => true })).status).toBe("delivered");
      expect((await okHost.handle({ binding: b, messageId: "idem-r", text: "same" }, { send: () => true })).status).toBe("duplicate");
      expect((await okHost.handle({ binding: b, messageId: "idem-r", text: "diff" }, { send: () => true })).status).toBe("conflict");
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces strict 8-arg matchesScopedDisclosure and resolveScopedGoalRef on snapshot_synthesis proofs", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:proof", conversationId: "room:proof" };
      const scope = visible(alpha, beta);
      const alphaDetail: Extract<ScopedGoalDetail, { status: "visible" }> = {
        status: "visible",
        goalId: alpha.id,
        complete: true,
        facts: [{ key: "stage", value: "running" }],
      };
      let synProof: ScopedDisclosure | undefined;
      let synView: ScopedConversationReply["synthesis"] | undefined;
      let plainMemberProof: ScopedDisclosure | undefined;
      let snapProof: ScopedDisclosure | undefined;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: {
          enabled: true,
          capabilities: ["list_goals", "goal_detail"],
          readDetail: () => alphaDetail,
        },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (turn.text === "clarify") return { kind: "clarify" };
          if (turn.text === "classic") return turn.outcomes.length ? { kind: "finish" } : tool("status", { title: "Compile" });
          if (obs.length === 0) return { kind: "read", capability: "goal_detail", target: { title: "Compile" } };
          const d = obs[0];
          if (d.capability === "goal_detail" && d.outcome === "found") {
            return {
              kind: "synthesize",
              evidence: [{ goalRef: d.goal.goalRef, observationRefs: [d.ref], classification: "detail_observed" }],
              suggestions: [{ goalRef: d.goal.goalRef, text: "Check next step." }],
            };
          }
          return { kind: "clarify" };
        },
      });
      await host.handle(
        { binding: b, messageId: "p-1", text: "syn" },
        {
          send: (actual, r, _s, p) => {
            synProof = p;
            synView = r.synthesis;
            return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
              synthesis: r.synthesis!,
              details: [alphaDetail],
            });
          },
        },
      );
      await host.handle(
        { binding: b, messageId: "p-2", text: "clarify" },
        {
          send: (_a, _r, _s, p) => {
            plainMemberProof = p;
            return true;
          },
        },
      );
      await host.handle(
        { binding: b, messageId: "p-3", text: "classic" },
        {
          send: (_a, _r, _s, p) => {
            snapProof = p;
            return true;
          },
        },
      );

      const goodCheck = { synthesis: synView!, details: [alphaDetail] };
      // Valid baseline
      expect(matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, goodCheck)).toBe(true);
      // resolveScopedGoalRef resolves valid ref and rejects stale/cross-binding/denied
      const ref = synView!.evidence[0].goalRef;
      expect(resolveScopedGoalRef(b, scope, ref)).toEqual(alpha);
      expect(resolveScopedGoalRef({ ...b, actorId: "other" }, scope, ref)).toBeUndefined();
      expect(resolveScopedGoalRef(b, visible(beta), ref)).toBeUndefined();
      expect(resolveScopedGoalRef(b, { status: "denied" }, ref)).toBeUndefined();
      expect(resolveScopedGoalRef(b, scope, "bad-ref")).toBeUndefined();

      // Missing synthesisCheck or missing details
      expect(matchesScopedDisclosure(synProof!, b, true, scope)).toBe(false);
      expect(matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, { synthesis: synView! })).toBe(false);
      // Tampered details
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, {
          synthesis: synView!,
          details: [{ ...alphaDetail, facts: [{ key: "stage", value: "tampered" }] }],
        }),
      ).toBe(false);
      // Tampered synthesis fields
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, {
          synthesis: { ...synView!, suggestions: [{ goalRef: ref, text: "Tampered." }] },
          details: [alphaDetail],
        }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, {
          synthesis: { ...synView!, complete: true, coverage: "full" },
          details: [alphaDetail],
        }),
      ).toBe(false);
      // Cross-proof rejections
      expect(matchesScopedDisclosure(plainMemberProof!, b, true, scope, undefined, undefined, undefined, goodCheck)).toBe(false);
      expect(matchesScopedDisclosure(snapProof!, b, true, scope, undefined, undefined, undefined, goodCheck)).toBe(false);
      expect(
        matchesScopedDisclosure(
          synProof!,
          b,
          true,
          scope,
          { complete: true, snapshotHash: synView!.snapshotHash, observations: [{ tool: "status", outcome: "not_found", complete: true }] },
          undefined,
          undefined,
          goodCheck,
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          synProof!,
          b,
          true,
          scope,
          undefined,
          undefined,
          { notice: "general_explanation_no_lookup", body: "x" },
          goodCheck,
        ),
      ).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces strict can_progress vs non_terminal and clears selection on needsClarification: true", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:cls", conversationId: "room:cls" };
      const runWithGoal = async (
        mid: string,
        goal: ConversationGoal,
        classification: "can_progress" | "non_terminal" | "needs_approval",
        needsClarification = false,
      ) => {
        const scope = visible(goal);
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: { enabled: true, capabilities: ["list_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return {
                kind: "synthesize",
                evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref], classification }],
                needsClarification,
              };
            }
            return { kind: "clarify" };
          },
        });
        return await host.handle(
          { binding: b, messageId: mid, text: "check" },
          {
            send: (actual, r, _s, p) =>
              p.kind === "snapshot_synthesis"
                ? matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, { synthesis: r.synthesis! })
                : matchesScopedDisclosure(p, actual, true, scope),
          },
        );
      };

      // Reject can_progress on pending/blocked/unknown/terminal states
      expect((await runWithGoal("cp-1", { id: "g1", title: "Approve", phase: "waiting_approval", blocker: "approval" }, "can_progress")).status).toBe("model_error");
      expect((await runWithGoal("cp-2", { id: "g2", title: "Input", phase: "waiting_input", blocker: "input" }, "can_progress")).status).toBe("model_error");
      expect((await runWithGoal("cp-3", { id: "g3", title: "Dep", phase: "queued", blocker: "dependency" }, "can_progress")).status).toBe("model_error");
      expect((await runWithGoal("cp-4", { id: "g4", title: "Unk", phase: "running", blocker: "unknown" }, "can_progress")).status).toBe("model_error");
      expect((await runWithGoal("cp-5", { id: "g5", title: "Done", phase: "completed", blocker: "none" }, "can_progress")).status).toBe("model_error");
      // Accept can_progress on active/queued with no blocker
      expect((await runWithGoal("cp-6", { id: "g6", title: "Go", phase: "queued", blocker: "none" }, "can_progress")).status).toBe("delivered");
      expect((await runWithGoal("cp-7", { id: "g7", title: "Run", phase: "running", blocker: "none" }, "can_progress")).status).toBe("delivered");
      // non_terminal accepts waiting_approval and rejects completed
      expect((await runWithGoal("nt-1", { id: "g8", title: "Wait", phase: "waiting_approval", blocker: "approval" }, "non_terminal")).status).toBe("delivered");
      expect((await runWithGoal("nt-2", { id: "g9", title: "Done", phase: "completed", blocker: "none" }, "non_terminal")).status).toBe("model_error");

      // Selection semantics: normal single-goal synthesis selects; needsClarification: true clears!
      const seenHasSelection: boolean[] = [];
      const scopeSel = visible({ id: "gs1", title: "Approve", phase: "waiting_approval", blocker: "approval" });
      const selHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scopeSel,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) seenHasSelection.push(turn.hasSelection);
          if (turn.text === "normal") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return { kind: "synthesize", evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref], classification: "needs_approval" }] };
            }
          }
          if (turn.text === "clarify-syn") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return {
                kind: "synthesize",
                evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref], classification: "needs_approval" }],
                needsClarification: true,
              };
            }
          }
          return { kind: "direct", text: "general" };
        },
      });
      const selBinding = { actorId: "actor:cls-sel", conversationId: "room:cls-sel" };
      expect((await selHost.handle({ binding: selBinding, messageId: "s1", text: "normal" }, { send: () => true })).status).toBe("delivered");
      expect((await selHost.handle({ binding: selBinding, messageId: "s2", text: "clarify-syn" }, { send: () => true })).status).toBe("delivered");
      expect((await selHost.handle({ binding: selBinding, messageId: "s3", text: "general" }, { send: () => true })).status).toBe("delivered");
      expect(seenHasSelection).toEqual([false, true, false]);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("rechecks membership, snapshot, and details before every observation-bearing proposal", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const scope = visible(alpha, beta);
      // 1. readScope revokes membership while returning previously visible goals -> denied; step 1 propose never called
      {
        let authorized = true;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: { enabled: true, capabilities: ["list_goals"] },
          authorize: () => authorized,
          readScope: () => {
            authorized = false;
            return scope;
          },
          propose: () => {
            proposeCalls++;
            return { kind: "read", capability: "list_goals" };
          },
        });
        expect((await host.handle({ binding: { actorId: "actor:r1", conversationId: "room:r1" }, messageId: "1", text: "list" }, { send: () => true })).status).toBe("denied");
        expect(proposeCalls).toBe(1);
      }

      // 2. readScope removes visible goal for subsequent reads while returning prior snapshot -> stale; step 1 propose never called
      {
        let readCount = 0;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: { enabled: true, capabilities: ["list_goals"] },
          authorize: () => true,
          readScope: () => {
            readCount++;
            return readCount === 1 ? scope : visible(beta);
          },
          propose: () => {
            proposeCalls++;
            return { kind: "read", capability: "list_goals" };
          },
        });
        expect((await host.handle({ binding: { actorId: "actor:r2", conversationId: "room:r2" }, messageId: "1", text: "list" }, { send: () => true })).status).toBe("stale");
        expect(proposeCalls).toBe(1);
      }

      // 3. readDetail revokes membership while returning prior detail -> denied; step 2 propose never called
      {
        let authorized = true;
        let proposeCalls = 0;
        let scopeReads = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_detail"],
            readDetail: (_b, goalId) => {
              authorized = false;
              return { status: "visible", goalId, complete: true, facts: [{ key: "stage", value: "ok" }] };
            },
          },
          authorize: () => authorized,
          readScope: () => {
            scopeReads++;
            return scope;
          },
          propose: (turn) => {
            proposeCalls++;
            if (turn.text === "general") return { kind: "direct", text: "General answer." };
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return { kind: "read", capability: "goal_detail", target: { ref: l.items[0].goalRef } };
            }
            return { kind: "clarify" };
          },
        });
        const b = { actorId: "actor:r3", conversationId: "room:r3" };
        // General question still performs zero goal reads
        expect((await host.handle({ binding: b, messageId: "g", text: "general" }, { send: () => true })).status).toBe("delivered");
        expect(scopeReads).toBe(0);
        // Revocation during readDetail stops before step 2 proposal
        authorized = true;
        proposeCalls = 0;
        expect((await host.handle({ binding: b, messageId: "d", text: "detail" }, { send: () => true })).status).toBe("denied");
        expect(proposeCalls).toBe(2);
      }

      // 4. Scope removal during fresh readDetail callback (while returning unchanged detail & authorized=true)
      // must return stale with NO observation-bearing proposal after the callback.
      {
        let currentScope = scope;
        let detailCalls = 0;
        let proposeCalls = 0;
        let sawDetailObs = false;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_detail"],
            readDetail: (_b, goalId) => {
              detailCalls++;
              if (detailCalls === 2) {
                currentScope = visible(beta); // removes alpha during fresh detail callback!
              }
              return { status: "visible", goalId, complete: true, facts: [{ key: "stage", value: "unchanged" }] };
            },
          },
          authorize: () => true,
          readScope: () => currentScope,
          propose: (turn) => {
            proposeCalls++;
            const obs = turn.observations ?? [];
            if (obs.some((o) => o.capability === "goal_detail")) sawDetailObs = true;
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (l.capability === "list_goals") {
              return { kind: "read", capability: "goal_detail", target: { ref: l.items[0].goalRef } };
            }
            return { kind: "clarify" };
          },
        });
        expect(
          (await host.handle({ binding: { actorId: "actor:r4", conversationId: "room:r4" }, messageId: "1", text: "detail" }, { send: () => true }))
            .status,
        ).toBe("stale");
        expect(detailCalls).toBe(2);
        expect(proposeCalls).toBe(2);
        expect(sawDetailObs).toBe(false);
      }

      // 5. Scope removal during async authorizeTopic callback (while returning true)
      // must return stale with NO observation-bearing proposal after the callback.
      {
        const allowedCatalog = ["topic:trees"] as const;
        const b5 = { actorId: "actor:r5", conversationId: "room:r5" };
        let currentScope = scope;
        let topicChecks = 0;
        let dropOnFreshTopic = false;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          topicRetention: {
            enabled: true,
            allowedTopics: allowedCatalog,
            authorizeTopic: async () => {
              topicChecks++;
              if (dropOnFreshTopic && topicChecks === 3) {
                currentScope = visible(beta); // removes alpha during post-scope topic recheck!
              }
              return true;
            },
            policyGeneration: 1,
            ttlMs: 60_000,
          },
          reasoning: { enabled: true, capabilities: ["list_goals"] },
          authorize: () => true,
          readScope: () => currentScope,
          propose: (turn) => {
            proposeCalls++;
            if (turn.text === "seed") return { kind: "direct", text: "Trees.", topic: "topic:trees" };
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            return { kind: "clarify" };
          },
        });
        expect((await host.handle({ binding: b5, messageId: "seed", text: "seed" }, { send: () => true })).status).toBe("delivered");
        topicChecks = 0;
        dropOnFreshTopic = true;
        proposeCalls = 0;
        expect((await host.handle({ binding: b5, messageId: "list", text: "list" }, { send: () => true })).status).toBe("stale");
        expect(proposeCalls).toBe(1);
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("emits and validates only capability-observed fields in synthesis evidence", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:cap", conversationId: "room:cap" };
      const statusGoal: ConversationGoal = { id: "sg1", title: "Build", phase: "queued", blocker: "approval" };
      const blockerGoal: ConversationGoal = { id: "bg1", title: "Deploy", phase: "waiting_approval", blocker: "none" };

      // Status-only host: blocker is unobserved -> emitted evidence omits blocker; claiming needs_approval/blocked/can_progress fails
      const makeStatusHost = (classification: "in_progress" | "non_terminal" | "needs_approval" | "blocked" | "can_progress") =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: { enabled: true, capabilities: ["goal_status"] },
          authorize: () => true,
          readScope: () => visible(statusGoal),
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Build" } };
            const s = obs[0];
            if (s.capability === "goal_status" && s.outcome === "found") {
              return { kind: "synthesize", evidence: [{ goalRef: s.goal.goalRef, observationRefs: [s.ref], classification }] };
            }
            return { kind: "clarify" };
          },
        });
      for (const bad of ["needs_approval", "blocked", "can_progress"] as const) {
        expect((await makeStatusHost(bad).handle({ binding: b, messageId: `st-bad-${bad}`, text: "x" }, { send: () => true })).status).toBe("model_error");
      }
      let statusReply: ScopedConversationReply | undefined;
      let statusProof: ScopedDisclosure | undefined;
      expect(
        (
          await makeStatusHost("non_terminal").handle(
            { binding: b, messageId: "st-ok", text: "x" },
            {
              send: (actual, r, _s, p) => {
                statusReply = r;
                statusProof = p;
                return matchesScopedDisclosure(p, actual, true, visible(statusGoal), undefined, undefined, undefined, { synthesis: r.synthesis! });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(statusReply?.synthesis?.evidence[0]?.phase).toBe("queued");
      expect("blocker" in statusReply!.synthesis!.evidence[0]).toBe(false);
      expect(statusReply?.text).not.toContain("Approval needed");
      // Injecting unobserved blocker into matchesScopedDisclosure fails closed
      expect(
        matchesScopedDisclosure(statusProof!, b, true, visible(statusGoal), undefined, undefined, undefined, {
          synthesis: {
            ...statusReply!.synthesis!,
            evidence: [{ ...statusReply!.synthesis!.evidence[0], blocker: "approval" }],
          },
        }),
      ).toBe(false);

      // Blocker-only host: phase is unobserved -> emitted evidence omits phase; claiming needs_approval/in_progress/non_terminal fails
      const makeBlockerHost = (classification: "needs_approval" | "in_progress" | "non_terminal" | undefined) =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["blocker"],
          reasoning: { enabled: true, capabilities: ["goal_blocker"] },
          authorize: () => true,
          readScope: () => visible(blockerGoal),
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "goal_blocker", target: { title: "Deploy" } };
            const s = obs[0];
            if (s.capability === "goal_blocker" && s.outcome === "found") {
              return {
                kind: "synthesize",
                evidence: [
                  {
                    goalRef: s.goal.goalRef,
                    observationRefs: [s.ref],
                    ...(classification ? { classification } : {}),
                  },
                ],
              };
            }
            return { kind: "clarify" };
          },
        });
      for (const bad of ["needs_approval", "in_progress", "non_terminal"] as const) {
        expect((await makeBlockerHost(bad).handle({ binding: b, messageId: `bl-bad-${bad}`, text: "x" }, { send: () => true })).status).toBe("model_error");
      }
      let blockerReply: ScopedConversationReply | undefined;
      let blockerProof: ScopedDisclosure | undefined;
      expect(
        (
          await makeBlockerHost(undefined).handle(
            { binding: b, messageId: "bl-ok", text: "x" },
            {
              send: (actual, r, _s, p) => {
                blockerReply = r;
                blockerProof = p;
                return matchesScopedDisclosure(p, actual, true, visible(blockerGoal), undefined, undefined, undefined, { synthesis: r.synthesis! });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(blockerReply?.synthesis?.evidence[0]?.blocker).toBe("none");
      expect("phase" in blockerReply!.synthesis!.evidence[0]).toBe(false);
      expect(blockerReply?.text).not.toContain("Waiting for approval");
      expect(
        matchesScopedDisclosure(blockerProof!, b, true, visible(blockerGoal), undefined, undefined, undefined, {
          synthesis: {
            ...blockerReply!.synthesis!,
            evidence: [{ ...blockerReply!.synthesis!.evidence[0], phase: "waiting_approval" }],
          },
        }),
      ).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("tracks negative not_found detail outcomes and distinguishes full, filtered, and partial coverage", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const b = { actorId: "actor:neg", conversationId: "room:neg" };
      const scopeOne = visible(alpha);
      const scopeTwo = visible(alpha, beta);

      // 1. not_found detail outcome is proof-bound, sets partial coverage, and fails stale if detail becomes visible
      let detailVisible = false;
      let negReply: ScopedConversationReply | undefined;
      let negProof: ScopedDisclosure | undefined;
      const negHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: {
          enabled: true,
          capabilities: ["goal_detail"],
          readDetail: (_b, goalId) =>
            detailVisible
              ? { status: "visible", goalId, complete: true, facts: [{ key: "stage", value: "now_visible" }] }
              : { status: "not_found" },
        },
        authorize: () => true,
        readScope: () => scopeOne,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "goal_detail", target: { title: "Compile" } };
          return { kind: "synthesize", evidence: [], needsClarification: true };
        },
      });
      expect(
        (
          await negHost.handle(
            { binding: b, messageId: "neg-1", text: "x" },
            {
              send: (actual, r, _s, p) => {
                negReply = r;
                negProof = p;
                return matchesScopedDisclosure(p, actual, true, scopeOne, undefined, undefined, undefined, {
                  synthesis: r.synthesis!,
                  details: [{ status: "not_found", goalId: alpha.id }],
                });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(negReply?.synthesis?.coverage).toBe("partial");
      expect(negReply?.synthesis?.complete).toBe(false);
      expect(negProof?.kind === "snapshot_synthesis" && negProof.detailGoalRefs?.length === 1).toBe(true);
      // If detail flips not_found -> visible at egress, matchesScopedDisclosure fails closed
      expect(
        matchesScopedDisclosure(negProof!, b, true, scopeOne, undefined, undefined, undefined, {
          synthesis: negReply!.synthesis!,
          details: [{ status: "visible", goalId: alpha.id, complete: true, facts: [{ key: "stage", value: "now_visible" }] }],
        }),
      ).toBe(false);

      // Flipping not_found -> visible before readiness fails stale with zero sends
      let detailCalls = 0;
      let sent = 0;
      const flipHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: {
          enabled: true,
          capabilities: ["goal_detail"],
          readDetail: (_b, goalId) => {
            detailCalls++;
            return detailCalls === 1
              ? { status: "not_found" }
              : { status: "visible", goalId, complete: true, facts: [{ key: "stage", value: "appeared" }] };
          },
        },
        authorize: () => true,
        readScope: () => scopeOne,
        propose: (turn) =>
          (turn.observations ?? []).length === 0
            ? { kind: "read", capability: "goal_detail", target: { title: "Compile" } }
            : { kind: "synthesize", evidence: [], needsClarification: true },
      });
      expect(
        (
          await flipHost.handle(
            { binding: b, messageId: "neg-2", text: "x" },
            {
              send: () => {
                sent++;
                return true;
              },
            },
          )
        ).status,
      ).toBe("stale");
      expect(sent).toBe(0);

      // 2. Filtered-only list_goals matching all visible goals sets coverage: "filtered", complete: false
      const filterHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scopeOne,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals", filter: { onlyBlocked: false } };
          const l = obs[0];
          if (l.capability === "list_goals") {
            return { kind: "synthesize", evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })) };
          }
          return { kind: "clarify" };
        },
      });
      let filterReply: ScopedConversationReply | undefined;
      expect(
        (
          await filterHost.handle(
            { binding: b, messageId: "flt-1", text: "x" },
            {
              send: (actual, r, _s, p) => {
                filterReply = r;
                return matchesScopedDisclosure(p, actual, true, scopeOne, undefined, undefined, undefined, { synthesis: r.synthesis! });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(filterReply?.synthesis?.scopeComplete).toBe(true);
      expect(filterReply?.synthesis?.coverage).toBe("filtered");
      expect(filterReply?.synthesis?.complete).toBe(false);
      expect(filterReply?.text).toContain("Filtered result:");

      // 3. Subset evidence (1 of 2 visible goals) sets coverage: "partial", complete: false
      const subsetHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scopeTwo,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          const l = obs[0];
          if (l.capability === "list_goals") {
            return { kind: "synthesize", evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref] }] };
          }
          return { kind: "clarify" };
        },
      });
      let subsetReply: ScopedConversationReply | undefined;
      expect(
        (
          await subsetHost.handle(
            { binding: b, messageId: "sub-1", text: "x" },
            {
              send: (actual, r, _s, p) => {
                subsetReply = r;
                return matchesScopedDisclosure(p, actual, true, scopeTwo, undefined, undefined, undefined, { synthesis: r.synthesis! });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(subsetReply?.synthesis?.scopeComplete).toBe(true);
      expect(subsetReply?.synthesis?.coverage).toBe("partial");
      expect(subsetReply?.synthesis?.complete).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("binds retained topic source/generation and live authorization into snapshot_synthesis proofs", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const allowedCatalog = ["topic:trees", "topic:rivers"] as const;
      const scope = visible(alpha);
      const b = { actorId: "actor:tr", conversationId: "room:tr" };
      let topicAuth = true;
      let reads = 0;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => topicAuth,
          policyGeneration: 1,
          maxTurns: 4,
          ttlMs: 60_000,
        },
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => {
          reads++;
          return scope;
        },
        propose: (turn) => {
          if (turn.text === "trees") return { kind: "direct", text: "About trees.", topic: "topic:trees" };
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          const l = obs[0];
          if (l.capability === "list_goals") {
            return {
              kind: "synthesize",
              evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })),
              suggestions: [{ goalRef: l.items[0].goalRef, text: `Relate to ${turn.topic ?? "none"}.` }],
            };
          }
          return { kind: "clarify" };
        },
      });

      // Turn 1: retains topic:trees with zero goal reads
      expect((await host.handle({ binding: b, messageId: "tr-1", text: "trees" }, { send: () => true })).status).toBe("delivered");
      expect(reads).toBe(0);

      // Turn 2: reasoning synthesis exposes topic:trees on step 0 and binds it into snapshot_synthesis proof
      let synProof: ScopedDisclosure | undefined;
      let synReply: ScopedConversationReply | undefined;
      const liveBefore = journal.readLiveTopicState(b);
      expect(
        (
          await host.handle(
            { binding: b, messageId: "tr-2", text: "reason" },
            {
              send: (actual, r, _s, p) => {
                synProof = p;
                synReply = r;
                const live = journal.readLiveTopicState(actual);
                return matchesScopedDisclosure(
                  p,
                  actual,
                  true,
                  scope,
                  undefined,
                  { authorizedTopics: allowedCatalog, policyGeneration: 1, nowMs: live.nowMs, currentTopic: live.retained },
                  undefined,
                  { synthesis: r.synthesis! },
                );
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(synProof?.kind).toBe("snapshot_synthesis");
      expect(synProof?.kind === "snapshot_synthesis" && synProof.topicPolicyGeneration === 1 && synProof.topicSource?.topic === "topic:trees").toBe(true);
      expect(synReply?.synthesis?.topicDependency).toEqual({
        policyGeneration: 1,
        topic: "topic:trees",
        sequence: liveBefore.retained!.sequence,
        expiresAt: liveBefore.retained!.expiresAt,
      });

      const goodTopicCheck = {
        authorizedTopics: allowedCatalog,
        policyGeneration: 1,
        nowMs: liveBefore.nowMs,
        currentTopic: liveBefore.retained,
      };
      // Missing, revoked, wrong generation, expired, or cleared topicCheck fails closed
      expect(matchesScopedDisclosure(synProof!, b, true, scope, undefined, undefined, undefined, { synthesis: synReply!.synthesis! })).toBe(false);
      // Stripping both topicPolicyGeneration and topicSource from a copied proof (with original synthesis/hash) fails closed
      const strippedProof = { ...(synProof as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>) };
      delete (strippedProof as { topicPolicyGeneration?: number }).topicPolicyGeneration;
      delete (strippedProof as { topicSource?: unknown }).topicSource;
      expect(matchesScopedDisclosure(strippedProof, b, true, scope, undefined, undefined, undefined, { synthesis: synReply!.synthesis! })).toBe(false);
      expect(matchesScopedDisclosure(strippedProof, b, true, scope, undefined, goodTopicCheck, undefined, { synthesis: synReply!.synthesis! })).toBe(false);
      // Also stripping topicDependency from synthesis fails hash commitment check
      const strippedView = { ...synReply!.synthesis! };
      delete (strippedView as { topicDependency?: unknown }).topicDependency;
      expect(matchesScopedDisclosure(strippedProof, b, true, scope, undefined, undefined, undefined, { synthesis: strippedView })).toBe(false);
      // Substituting topic / generation / sequence / expiresAt in proof or topicDependency fails closed
      const proofObj = synProof as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
      expect(
        matchesScopedDisclosure(
          { ...proofObj, topicSource: { ...proofObj.topicSource!, topic: "topic:rivers" } },
          b,
          true,
          scope,
          undefined,
          goodTopicCheck,
          undefined,
          { synthesis: synReply!.synthesis! },
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          proofObj,
          b,
          true,
          scope,
          undefined,
          goodTopicCheck,
          undefined,
          {
            synthesis: {
              ...synReply!.synthesis!,
              topicDependency: { ...synReply!.synthesis!.topicDependency!, policyGeneration: 2 },
            },
          },
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          proofObj,
          b,
          true,
          scope,
          undefined,
          goodTopicCheck,
          undefined,
          {
            synthesis: {
              ...synReply!.synthesis!,
              topicDependency: { ...synReply!.synthesis!.topicDependency!, sequence: proofObj.topicSource!.sequence + 1 },
            },
          },
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          proofObj,
          b,
          true,
          scope,
          undefined,
          goodTopicCheck,
          undefined,
          {
            synthesis: {
              ...synReply!.synthesis!,
              topicDependency: { ...synReply!.synthesis!.topicDependency!, expiresAt: proofObj.topicSource!.expiresAt + 1000 },
            },
          },
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, { ...goodTopicCheck, authorizedTopics: [] }, undefined, { synthesis: synReply!.synthesis! }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, { ...goodTopicCheck, policyGeneration: 2 }, undefined, { synthesis: synReply!.synthesis! }),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(
          synProof!,
          b,
          true,
          scope,
          undefined,
          { ...goodTopicCheck, nowMs: liveBefore.retained!.expiresAt },
          undefined,
          { synthesis: synReply!.synthesis! },
        ),
      ).toBe(false);
      expect(
        matchesScopedDisclosure(synProof!, b, true, scope, undefined, { ...goodTopicCheck, currentTopic: null }, undefined, { synthesis: synReply!.synthesis! }),
      ).toBe(false);
      expect(matchesScopedDisclosure(synProof!, b, true, scope, undefined, goodTopicCheck, undefined, { synthesis: synReply!.synthesis! })).toBe(true);

      // Reset + re-select same topic ID invalidates the original proof's topicSource/topicDependency
      const resetHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        topicRetention: {
          enabled: true,
          allowedTopics: allowedCatalog,
          authorizeTopic: () => true,
          policyGeneration: 1,
          maxTurns: 4,
          ttlMs: 60_000,
        },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) =>
          turn.text === "clear" ? { kind: "direct", text: "Cleared.", topic: null } : { kind: "direct", text: "Trees again.", topic: "topic:trees" },
      });
      expect((await resetHost.handle({ binding: b, messageId: "tr-clear", text: "clear" }, { send: () => true })).status).toBe("delivered");
      expect((await resetHost.handle({ binding: b, messageId: "tr-reseed", text: "reseed" }, { send: () => true })).status).toBe("delivered");
      const liveAfterReselect = journal.readLiveTopicState(b);
      expect(liveAfterReselect.retained?.topic).toBe("topic:trees");
      expect(liveAfterReselect.retained?.sequence).not.toBe(liveBefore.retained!.sequence);
      expect(
        matchesScopedDisclosure(
          synProof!,
          b,
          true,
          scope,
          undefined,
          { authorizedTopics: allowedCatalog, policyGeneration: 1, nowMs: liveAfterReselect.nowMs, currentTopic: liveAfterReselect.retained },
          undefined,
          { synthesis: synReply!.synthesis! },
        ),
      ).toBe(false);

      // Revoking topic at readiness returns denied with zero sends
      let sent = 0;
      expect(
        (
          await host.handle(
            { binding: b, messageId: "tr-3", text: "reason" },
            {
              ready: () => {
                topicAuth = false;
                return true;
              },
              send: () => {
                sent++;
                return true;
              },
            },
          )
        ).status,
      ).toBe("denied");
      expect(sent).toBe(0);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("validates requireResolvedSelection option and preserves default continuity when omitted or false", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      for (const bad of ["true", 1, null, {}]) {
        expect(
          () =>
            new ScopedConversationHost({
              journal,
              allowedTools: ["status"],
              requireResolvedSelection: bad as unknown as boolean,
              authorize: () => true,
              readScope: () => visible(alpha, beta),
              propose: () => ({ kind: "clarify" }),
            }),
        ).toThrow(RangeError);
      }
      expect(
        () =>
          new ScopedConversationHost({
            journal: {
              claimWithSelection: (s, k, f, o) => journal.claimWithSelection(s, k, f, o),
              remember: (s, seq, ids) => journal.remember(s, seq, ids),
            },
            allowedTools: ["status"],
            requireResolvedSelection: true,
            authorize: () => true,
            readScope: () => visible(alpha, beta),
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);

      for (const mode of ["omitted", "false"] as const) {
        const b = { actorId: "actor:def-rs", conversationId: `room:${mode}` };
        const seenTurns: Array<{ hasSelection: boolean; hasFlag: boolean }> = [];
        const scope = visible(alpha, beta);
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          ...(mode === "false" ? { requireResolvedSelection: false } : {}),
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (turn.outcomes.length) return { kind: "finish" };
            seenTurns.push({ hasSelection: turn.hasSelection, hasFlag: "selectionClarificationRequired" in turn });
            if (turn.text === "select-a") return tool("status", { title: "Compile" });
            if (turn.text === "fail") throw new Error("proposal failure");
            return tool("status", { selected: true });
          },
        });
        expect((await host.handle({ binding: b, messageId: "1", text: "select-a" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "2", text: "fail" }, { send: () => true })).status).toBe("model_error");
        let lastText = "";
        expect(
          (
            await host.handle(
              { binding: b, messageId: "3", text: "follow" },
              {
                send: (_a, r) => {
                  lastText = r.text;
                  return true;
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(seenTurns[2]).toEqual({ hasSelection: true, hasFlag: false });
        expect(lastText).toContain('Visible goal "Compile"');
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("suppresses implicit selection reuse after proposal failure, scope failure, or uncertain delivery across restarts (#146)", async () => {
    const scenarios = ["none", "direct", "read_only", "model_error", "tool_error", "uncertain"] as const;
    for (const scenario of scenarios) {
      const tmp = createTempDbPath();
      let journal = new SqliteConversationJournal(tmp.dbPath);
      try {
        const b = { actorId: "actor:146", conversationId: `room:${scenario}` };
        const scope = visible(alpha, beta);
        let failRead = false;
        let seenFollow: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            exposeFacts: true,
            requireResolvedSelection: true,
            authorize: () => true,
            readScope: () => {
              if (failRead) throw new Error("private read error");
              return scope;
            },
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "direct") return { kind: "direct", text: "A general explanation." };
              if (turn.text === "refuse") return { kind: "read_only" };
              if (turn.text === "fail-model") throw new Error("private model error");
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              if (turn.text === "follow") {
                seenFollow = {
                  hasSelection: turn.hasSelection,
                  ...(turn.selectionClarificationRequired !== undefined
                    ? { selectionClarificationRequired: turn.selectionClarificationRequired }
                    : {}),
                };
                // Even if an adversarial provider ignores the flag and tries selected:true,
                // it MUST NOT resolve to A after an unresolved turn.
                return tool("status", { selected: true });
              }
              return { kind: "clarify" };
            },
          });

        const send = (actual: ConversationBinding, reply: ScopedConversationReply, _s: AbortSignal, proof: ScopedDisclosure) =>
          matchesScopedDisclosure(proof, actual, true, scope, reply.facts);

        // 1. Confirm A
        expect((await makeHost(journal).handle({ binding: b, messageId: "m1", text: "select-a" }, { send })).status).toBe("delivered");

        // Reopen journal to verify restart durability
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath);

        // 2. Intervening turn
        if (scenario === "direct") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2", text: "direct" }, { send })).status).toBe("delivered");
        } else if (scenario === "read_only") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2", text: "refuse" }, { send })).status).toBe("delivered");
        } else if (scenario === "model_error") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2", text: "fail-model" }, { send })).status).toBe("model_error");
        } else if (scenario === "tool_error") {
          failRead = true;
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2", text: "select-b" }, { send })).status).toBe("tool_error");
          failRead = false;
        } else if (scenario === "uncertain") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2", text: "select-b" }, { send: () => false })).status).toBe("uncertain");
        }

        // Reopen again before follow-up
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath);

        // A clean direct reply AFTER an unresolved turn must NOT erase the unresolved gap
        if (scenario === "model_error" || scenario === "tool_error" || scenario === "uncertain") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "m2b", text: "direct" }, { send })).status).toBe("delivered");
        }

        // 3. Ambiguous implicit follow-up
        let followReply: ScopedConversationReply | undefined;
        const followRes = await makeHost(journal).handle(
          { binding: b, messageId: "m3", text: "follow" },
          {
            send: (actual, r, s, p) => {
              followReply = r;
              return send(actual, r, s, p);
            },
          },
        );
        expect(followRes.status).toBe("delivered");

        if (scenario === "none" || scenario === "direct" || scenario === "read_only") {
          expect(seenFollow).toEqual({ hasSelection: true });
          expect(followReply?.text).toContain('Visible goal "Compile"');
        } else {
          expect(seenFollow).toEqual({ hasSelection: false, selectionClarificationRequired: true });
          expect(followReply?.text).not.toContain("Compile");
          expect(followReply?.text).not.toContain("Test");
          expect(followReply?.facts?.observations[0]?.outcome).toBe("not_found");
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("supports clarify/explicit recovery, duplicate/out-of-order safety, scope isolation, no body persistence, and DB migration", async () => {
    const tmp = createTempDbPath();
    // Create a legacy DB schema without the resolved column first
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const rawInit = new Sqlite(tmp.dbPath);
    rawInit.exec(`
      CREATE TABLE conversation_claims (
        sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
        message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL
      );
      CREATE TABLE conversation_replies (
        reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
        expires_at INTEGER NOT NULL, ids TEXT NOT NULL
      );
    `);
    const farFuture = Date.now() + 600_000;
    const legScope = "a".repeat(64);
    const legKey1 = "1".repeat(64);
    const legKey2 = "2".repeat(64);
    const legFp = "f".repeat(64);
    const legHash = "b".repeat(64);
    rawInit.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at) VALUES(?,?,?,?)").run(legScope, legKey1, legFp, farFuture);
    rawInit.prepare("INSERT INTO conversation_replies(reply_key,scope,sequence,expires_at,ids) VALUES(?,?,?,?,?)").run(legKey1, legScope, 1, farFuture, JSON.stringify([legHash]));
    rawInit.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at) VALUES(?,?,?,?)").run(legScope, legKey2, legFp, farFuture);
    rawInit.close();

    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      // Migration backfilled seq=1 as resolved=1 and kept unconfirmed seq=2 as resolved=0
      const migratedClaim = journal.claimWithSelection(legScope, "3".repeat(64), legFp, { requireResolvedSelection: true });
      expect(migratedClaim).toMatchObject({ status: "claimed", selection: [], selectionClarificationRequired: true });

      const scope = visible(alpha, beta);
      const b1 = { actorId: "actor:m", conversationId: "room:1" };
      const bOtherActor = { actorId: "actor:other", conversationId: "room:1" };
      const bOtherRoom = { actorId: "actor:m", conversationId: "room:2" };
      let lastTurn: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
      let lastReply: ScopedConversationReply | undefined;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        requireResolvedSelection: true,
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          if (turn.outcomes.length) return { kind: "finish" };
          lastTurn = {
            hasSelection: turn.hasSelection,
            ...(turn.selectionClarificationRequired !== undefined
              ? { selectionClarificationRequired: turn.selectionClarificationRequired }
              : {}),
          };
          if (turn.text === "select-a") return tool("status", { title: "Compile" });
          if (turn.text === "select-b") return tool("status", { title: "Test" });
          if (turn.text === "fail") throw new Error("boom");
          if (turn.text === "direct") return { kind: "direct", text: "secret-body-never-persisted" };
          if (turn.text === "clarify") return { kind: "clarify" };
          return tool("status", { selected: true });
        },
      });
      const send = (_a: ConversationBinding, r: ScopedConversationReply) => {
        lastReply = r;
        return true;
      };

      // Confirm A on b1
      expect((await host.handle({ binding: b1, messageId: "a", text: "select-a" }, { send })).status).toBe("delivered");

      // Failures in other actor/conversation scopes cannot affect b1
      expect((await host.handle({ binding: bOtherActor, messageId: "f1", text: "fail" }, { send })).status).toBe("model_error");
      expect((await host.handle({ binding: bOtherRoom, messageId: "f2", text: "fail" }, { send })).status).toBe("model_error");
      expect((await host.handle({ binding: b1, messageId: "check1", text: "follow" }, { send })).status).toBe("delivered");
      expect(lastTurn).toEqual({ hasSelection: true });
      expect(lastReply?.text).toContain("Compile");

      // Failure on b1 + duplicate/conflict replay cannot promote or clear
      expect((await host.handle({ binding: b1, messageId: "u1", text: "fail" }, { send })).status).toBe("model_error");
      expect((await host.handle({ binding: b1, messageId: "u1", text: "fail" }, { send })).status).toBe("duplicate");
      expect((await host.handle({ binding: b1, messageId: "u1", text: "diff" }, { send })).status).toBe("conflict");

      // Confirmed clarify clears ambiguity
      expect((await host.handle({ binding: b1, messageId: "c1", text: "clarify" }, { send })).status).toBe("delivered");
      expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
      expect((await host.handle({ binding: b1, messageId: "after-c", text: "direct" }, { send })).status).toBe("delivered");
      expect(lastTurn).toEqual({ hasSelection: false });

      // Explicit title B recovers and restores clean continuity
      expect((await host.handle({ binding: b1, messageId: "b", text: "select-b" }, { send })).status).toBe("delivered");
      expect((await host.handle({ binding: b1, messageId: "follow-b", text: "follow" }, { send })).status).toBe("delivered");
      expect(lastTurn).toEqual({ hasSelection: true });
      expect(lastReply?.text).toContain("Test");

      // Delayed out-of-order direct completion does NOT overwrite newer confirmed selection B
      let enterDirect!: () => void;
      let releaseDirect!: () => void;
      const directEntered = new Promise<void>((r) => (enterDirect = r));
      const directDeferred = new Promise<void>((r) => (releaseDirect = r));
      const slowDirect = host.handle(
        { binding: b1, messageId: "slow-d", text: "direct" },
        {
          send: async () => {
            enterDirect();
            await directDeferred;
            return true;
          },
        },
      );
      await directEntered;
      expect((await host.handle({ binding: b1, messageId: "new-a", text: "select-a" }, { send })).status).toBe("delivered");
      releaseDirect();
      expect((await slowDirect).status).toBe("delivered");
      expect((await host.handle({ binding: b1, messageId: "after-slow", text: "follow" }, { send })).status).toBe("delivered");
      expect(lastTurn).toEqual({ hasSelection: true });
      expect(lastReply?.text).toContain("Compile");

      // No raw message text stored in SQLite
      const checkDb = new Sqlite(tmp.dbPath, { readonly: true });
      try {
        const claimsDump = JSON.stringify(checkDb.prepare("SELECT * FROM conversation_claims").all());
        const repliesDump = JSON.stringify(checkDb.prepare("SELECT * FROM conversation_replies").all());
        expect(claimsDump).not.toContain("secret-body-never-persisted");
        expect(repliesDump).not.toContain("secret-body-never-persisted");
        expect(claimsDump).not.toContain("select-a");
      } finally {
        checkDb.close();
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("fences older live selections across shorter-TTL restarts for uncertain turns, clarify, and newer selections (#146)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const countFences = (dbPath: string): number => {
      const db = new Sqlite(dbPath, { readonly: true });
      try {
        return (db.prepare("SELECT count(*) as n FROM conversation_selection_fence").get() as { n: number }).n;
      } finally {
        db.close();
      }
    };

    for (const mode of ["uncertain_b", "confirmed_clarify", "confirmed_b"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 1_766_600_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "actor:ttl", conversationId: `room:${mode}` };
        const scope = visible(alpha, beta);
        let authorized = true;
        let lastTurn: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
        let lastReply: ScopedConversationReply | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            exposeFacts: true,
            requireResolvedSelection: true,
            authorize: () => authorized,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              lastTurn = {
                hasSelection: turn.hasSelection,
                ...(turn.selectionClarificationRequired !== undefined
                  ? { selectionClarificationRequired: turn.selectionClarificationRequired }
                  : {}),
              };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              if (turn.text === "clarify") return { kind: "clarify" };
              return tool("status", { selected: true });
            },
          });
        const send = (actual: ConversationBinding, reply: ScopedConversationReply, _s: AbortSignal, proof: ScopedDisclosure) => {
          lastReply = reply;
          return matchesScopedDisclosure(proof, actual, authorized, scope, reply.facts);
        };

        // 1. Confirm A at t=0 under 180s retention
        expect((await makeHost(journal).handle({ binding: b, messageId: "a", text: "select-a" }, { send })).status).toBe("delivered");

        // Pre-claim denial and invalid input create no durable fence and leave A selectable
        authorized = false;
        expect((await makeHost(journal).handle({ binding: b, messageId: "denied", text: "select-b" }, { send })).status).toBe("denied");
        authorized = true;
        expect((await makeHost(journal).handle({ binding: b, messageId: "invalid", text: "   " }, { send })).status).toBe("invalid");
        expect(countFences(tmp.dbPath)).toBe(0);
        expect((await makeHost(journal).handle({ binding: b, messageId: "still-a", text: "follow" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: true });
        expect(lastReply?.text).toContain('Visible goal "Compile"');

        // 2. Reopen at t=1s with shorter 30s retention and run intervening turn
        journal.close();
        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        if (mode === "uncertain_b") {
          expect(
            (await makeHost(journal).handle({ binding: b, messageId: "b", text: "select-b" }, { send: () => false })).status,
          ).toBe("uncertain");
        } else if (mode === "confirmed_clarify") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "b", text: "clarify" }, { send })).status).toBe("delivered");
        } else {
          expect((await makeHost(journal).handle({ binding: b, messageId: "b", text: "select-b" }, { send })).status).toBe("delivered");
          expect(lastReply?.text).toContain('Visible goal "Test"');
        }

        // 3. Reopen at t=32s under 30s retention while A is still live (180s > 32s):
        // A MUST NOT resurrect via selected:true
        journal.close();
        nowMs += 31_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        lastReply = undefined;
        expect((await makeHost(journal).handle({ binding: b, messageId: "after-ttl", text: "follow" }, { send })).status).toBe("delivered");
        if (mode === "uncertain_b") {
          expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
        } else {
          expect(lastTurn).toEqual({ hasSelection: false });
        }
        expect(lastReply?.text).not.toContain("Compile");
        expect(lastReply?.text).not.toContain("Test");
        expect(lastReply?.facts?.observations[0]?.outcome).toBe("not_found");
        expect(countFences(tmp.dbPath)).toBe(1);

        // 4. After A itself expires (> 180s), fence is garbage-collected (never retained indefinitely)
        nowMs += 150_000;
        expect((await makeHost(journal).handle({ binding: b, messageId: "after-gc", text: "follow" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: false });
        expect(countFences(tmp.dbPath)).toBe(0);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("fences delayed-ACK pending claims across concurrent mixed-TTL journals, survives smaller capacity, and stays opt-in (#146)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const countFences = (dbPath: string): number => {
      const db = new Sqlite(dbPath, { readonly: true });
      try {
        return (db.prepare("SELECT count(*) as n FROM conversation_selection_fence").get() as { n: number }).n;
      } finally {
        db.close();
      }
    };
    const scope = visible(alpha, beta);

    // 1. Concurrent mixed-TTL journals: delayed-ACK long-TTL A pending while short-TTL B runs first
    for (const mode of ["confirmed_b", "confirmed_clarify", "unresolved_b"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 1_766_700_000_000;
      const longJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      const shortJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
      try {
        const b = { actorId: "actor:mixed", conversationId: `room:${mode}` };
        let lastTurn: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
        let lastReply: ScopedConversationReply | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            exposeFacts: true,
            requireResolvedSelection: true,
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              lastTurn = {
                hasSelection: turn.hasSelection,
                ...(turn.selectionClarificationRequired !== undefined
                  ? { selectionClarificationRequired: turn.selectionClarificationRequired }
                  : {}),
              };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              if (turn.text === "clarify") return { kind: "clarify" };
              return tool("status", { selected: true });
            },
          });
        const send = (actual: ConversationBinding, reply: ScopedConversationReply, _s: AbortSignal, proof: ScopedDisclosure) => {
          lastReply = reply;
          return matchesScopedDisclosure(proof, actual, true, scope, reply.facts);
        };

        // Start long-TTL A (180s) and pause inside transport.send before ACK reaches remember()
        let enteredA!: () => void;
        let releaseA!: () => void;
        const aEntered = new Promise<void>((r) => { enteredA = r; });
        const aGate = new Promise<void>((r) => { releaseA = r; });
        const pendingA = makeHost(longJournal).handle(
          { binding: b, messageId: "a", text: "select-a" },
          {
            send: async (actual, reply, _s, proof) => {
              enteredA();
              await aGate;
              return matchesScopedDisclosure(proof, actual, true, scope, reply.facts);
            },
          },
        );
        await aEntered;

        // At t=1s, run short-TTL B (30s) on the concurrent journal BEFORE A ACKs
        nowMs += 1_000;
        if (mode === "confirmed_b") {
          expect((await makeHost(shortJournal).handle({ binding: b, messageId: "b", text: "select-b" }, { send })).status).toBe("delivered");
          expect(countFences(tmp.dbPath)).toBe(1);
          // A ACKs at t=2s (inserts older seq=1 reply after B's fence)
          nowMs += 1_000;
          releaseA();
          expect((await pendingA).status).toBe("delivered");
          // Advance past B's 30s TTL (t=32s) while A (180s) is still live
          nowMs += 30_000;
        } else if (mode === "confirmed_clarify") {
          expect((await makeHost(shortJournal).handle({ binding: b, messageId: "b", text: "clarify" }, { send })).status).toBe("delivered");
          expect(countFences(tmp.dbPath)).toBe(1);
          nowMs += 1_000;
          releaseA();
          expect((await pendingA).status).toBe("delivered");
          nowMs += 30_000;
        } else {
          // Unresolved B fails at t=1s, then expires/purges at t=32s BEFORE A ACKs at t=33s!
          expect((await makeHost(shortJournal).handle({ binding: b, messageId: "b", text: "select-b" }, { send: () => false })).status).toBe("uncertain");
          nowMs += 31_000;
          // Trigger purgeExpired on an unrelated scope so B is deleted BEFORE A ACKs
          expect(
            (await makeHost(shortJournal).handle({ binding: { actorId: "actor:gc", conversationId: "room:gc" }, messageId: "gc", text: "clarify" }, { send }))
              .status,
          ).toBe("delivered");
          expect(countFences(tmp.dbPath)).toBe(1);
          nowMs += 1_000;
          releaseA();
          expect((await pendingA).status).toBe("delivered");
          nowMs += 1_000;
        }

        // Next turn MUST NOT resurrect A
        lastReply = undefined;
        expect((await makeHost(shortJournal).handle({ binding: b, messageId: "follow", text: "follow" }, { send })).status).toBe("delivered");
        if (mode === "unresolved_b") {
          expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
        } else {
          expect(lastTurn).toEqual({ hasSelection: false });
        }
        expect(lastReply?.text).not.toContain("Compile");
        expect(lastReply?.text).not.toContain("Test");
        expect(lastReply?.facts?.observations[0]?.outcome).toBe("not_found");
        expect(countFences(tmp.dbPath)).toBe(1);

        // After A expires (> 180s), fence is garbage-collected
        nowMs += 155_000;
        expect((await makeHost(shortJournal).handle({ binding: b, messageId: "after-gc", text: "follow" }, { send })).status).toBe("delivered");
        expect(countFences(tmp.dbPath)).toBe(0);
      } finally {
        longJournal.close();
        shortJournal.close();
        tmp.cleanup();
      }
    }

    // 2. Reopening with smaller capacity (capacity: 1) must NOT silently drop required fences
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_710_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, capacity: 10, now: () => nowMs });
      try {
        const b1 = { actorId: "actor:cap", conversationId: "room:1" };
        const b2 = { actorId: "actor:cap", conversationId: "room:2" };
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            requireResolvedSelection: true,
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              return tool("status", { selected: true });
            },
          });
        expect((await makeHost(journal).handle({ binding: b1, messageId: "a1", text: "select-a" }, { send: () => true })).status).toBe("delivered");
        expect((await makeHost(journal).handle({ binding: b2, messageId: "a2", text: "select-a" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, capacity: 1, now: () => nowMs });
        const s1 = "1".repeat(64);
        const k1 = "a".repeat(64);
        const s2 = "2".repeat(64);
        const k2 = "b".repeat(64);
        const fp = "f".repeat(64);
        const g1 = "c".repeat(64);
        const g2 = "d".repeat(64);
        // Simulate 2 scopes exceeding capacity: 1 using direct journal calls on the reopened DB
        const raw = new Sqlite(tmp.dbPath);
        const oldExp = nowMs + 179_000;
        const shortExp = nowMs + 30_000;
        const oldCount = (raw.prepare("SELECT max(sequence) as m FROM conversation_claims").get() as { m: number }).m;
        const scopeRows = raw.prepare("SELECT DISTINCT scope FROM conversation_claims ORDER BY sequence ASC").all() as Array<{ scope: string }>;
        raw.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at,claimed_at,claim_turn,resolved,selection_fenced) VALUES(?,?,?,?,?,0,0,1)")
          .run(scopeRows[0].scope, k1, fp, shortExp, nowMs);
        raw.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at,claimed_at,claim_turn,resolved,selection_fenced) VALUES(?,?,?,?,?,0,0,1)")
          .run(scopeRows[1].scope, k2, fp, shortExp, nowMs);
        expect(oldExp).toBeGreaterThan(shortExp);
        raw.close();

        // Advance past shortExp while both long-TTL replies stay live -> purge creates 2 fences (> capacity 1)
        nowMs += 31_000;
        journal.resolveClaim(s1, 1); // triggers purgeExpired even though capacity is 1
        expect(countFences(tmp.dbPath)).toBe(2);
        const dbCheck = new Sqlite(tmp.dbPath, { readonly: true });
        try {
          const rows = dbCheck.prepare("SELECT unresolved_sequence FROM conversation_selection_fence ORDER BY unresolved_sequence ASC").all() as Array<{ unresolved_sequence: number }>;
          expect(rows.map((r) => r.unresolved_sequence)).toEqual([oldCount + 1, oldCount + 2]);
          expect(g1).not.toBe(g2);
        } finally {
          dbCheck.close();
        }
        // After both long-TTL replies expire (> 180s), both fences are GC'd to 0
        nowMs += 155_000;
        journal.resolveClaim(s1, 1);
        expect(countFences(tmp.dbPath)).toBe(0);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 3. Default (requireResolvedSelection omitted & false) mixed-TTL control: zero fences, legacy behavior preserved
    for (const mode of ["omitted", "false"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 1_766_720_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "actor:legacy-ttl", conversationId: `room:${mode}` };
        let lastTurn: { hasSelection: boolean; hasFlag: boolean } | undefined;
        let lastReply: ScopedConversationReply | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            ...(mode === "false" ? { requireResolvedSelection: false } : {}),
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              lastTurn = { hasSelection: turn.hasSelection, hasFlag: "selectionClarificationRequired" in turn };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              if (turn.text === "clarify") return { kind: "clarify" };
              return tool("status", { selected: true });
            },
          });
        const send = (_a: ConversationBinding, r: ScopedConversationReply) => {
          lastReply = r;
          return true;
        };
        expect((await makeHost(journal).handle({ binding: b, messageId: "a", text: "select-a" }, { send })).status).toBe("delivered");
        journal.close();
        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        expect((await makeHost(journal).handle({ binding: b, messageId: "b", text: "select-b" }, { send })).status).toBe("delivered");
        expect((await makeHost(journal).handle({ binding: b, messageId: "c", text: "clarify" }, { send })).status).toBe("delivered");
        expect((await makeHost(journal).handle({ binding: b, messageId: "u", text: "select-b" }, { send: () => false })).status).toBe("uncertain");
        expect(countFences(tmp.dbPath)).toBe(0);
        nowMs += 31_000;
        expect((await makeHost(journal).handle({ binding: b, messageId: "follow", text: "follow" }, { send })).status).toBe("delivered");
        expect(countFences(tmp.dbPath)).toBe(0);
        expect(lastTurn).toEqual({ hasSelection: true, hasFlag: false });
        expect(lastReply?.text).toContain('Visible goal "Compile"');
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 4. Quote-only ReadOnlyConversationHost mixed-TTL control: untouched and zero fence rows
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_730_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "actor:ro", conversationId: "room:ro" };
        const makeRo = (j: SqliteConversationJournal) =>
          new ReadOnlyConversationHost({
            journal: j,
            readScope: () => scope,
            propose: () => ({ kind: "overview" }),
          });
        expect((await makeRo(journal).handle({ binding: b, messageId: "ro-1", text: "list" }, { send: () => true })).status).toBe("delivered");
        journal.close();
        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        expect((await makeRo(journal).handle({ binding: b, messageId: "ro-2", text: "list" }, { send: () => true })).status).toBe("delivered");
        expect(countFences(tmp.dbPath)).toBe(0);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("handles mixed-mode adoption, single-timestamp expiry boundaries, and combined reasoning + requireResolvedSelection (#146)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const countFences = (dbPath: string): number => {
      const db = new Sqlite(dbPath, { readonly: true });
      try {
        return (db.prepare("SELECT count(*) as n FROM conversation_selection_fence").get() as { n: number }).n;
      } finally {
        db.close();
      }
    };
    const scope = visible(alpha, beta);

    // 1. Mixed-mode adoption: default A (180s) -> default unresolved B (30s) -> opt-in C (direct before B expires)
    // -> B expires/purges -> opt-in D MUST still suppress A (and GC after >180s)
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_800_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "actor:adopt", conversationId: "room:adopt" };
        let lastTurn: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
        let lastReply: ScopedConversationReply | undefined;
        const makeHost = (j: SqliteConversationJournal, optIn: boolean) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            ...(optIn ? { requireResolvedSelection: true } : {}),
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              lastTurn = {
                hasSelection: turn.hasSelection,
                ...(turn.selectionClarificationRequired !== undefined
                  ? { selectionClarificationRequired: turn.selectionClarificationRequired }
                  : {}),
              };
              if (turn.text === "select-a") return tool("status", { title: "Compile" });
              if (turn.text === "select-b") return tool("status", { title: "Test" });
              if (turn.text === "direct") return { kind: "direct", text: "General note." };
              return tool("status", { selected: true });
            },
          });
        const send = (_a: ConversationBinding, r: ScopedConversationReply) => {
          lastReply = r;
          return true;
        };

        // Default long-TTL A confirmed
        expect((await makeHost(journal, false).handle({ binding: b, messageId: "a", text: "select-a" }, { send })).status).toBe("delivered");
        journal.close();

        // Default short-TTL unresolved B
        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        expect((await makeHost(journal, false).handle({ binding: b, messageId: "b", text: "select-b" }, { send: () => false })).status).toBe("uncertain");
        expect(countFences(tmp.dbPath)).toBe(0);

        // Opt-in C arrives BEFORE B expires and delivers a clean direct reply -> marks B selection_fenced=1
        // without eagerly writing a fence row while B is still live.
        nowMs += 1_000;
        expect((await makeHost(journal, true).handle({ binding: b, messageId: "c", text: "direct" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
        expect(countFences(tmp.dbPath)).toBe(0);

        // Advance past B's 30s expiry (t=33s) and restart -> B is purged, fence persists
        journal.close();
        nowMs += 31_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        // Default control on the same DB still ignores fence if not opted in (no crash, preserves legacy semantics)
        // and triggers purgeExpired which converts expired selection_fenced=1 B into conversation_selection_fence.
        expect((await makeHost(journal, false).handle({ binding: b, messageId: "def-check", text: "direct" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: true });
        expect(countFences(tmp.dbPath)).toBe(1);
        // Opt-in D still suppresses A and does not return Compile
        expect((await makeHost(journal, true).handle({ binding: b, messageId: "d", text: "follow" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
        expect(lastReply?.text).not.toContain("Compile");
        expect(countFences(tmp.dbPath)).toBe(1);

        // After A expires (>180s), fence GCs to 0
        nowMs += 155_000;
        expect((await makeHost(journal, true).handle({ binding: b, messageId: "gc", text: "follow" }, { send })).status).toBe("delivered");
        expect(countFences(tmp.dbPath)).toBe(0);

        // Quick sub-check: if an in-flight B resolves cleanly via resolveClaim after opt-in C saw it
        // unresolved, no false fence is left behind and D cleanly sees A.
        const sClean = "c".repeat(64);
        const fpClean = "f".repeat(64);
        const aClean = journal.claimWithSelection(sClean, "1".repeat(64), fpClean, { requireResolvedSelection: true });
        if (aClean.status !== "claimed") throw new Error("expected claimed");
        journal.remember(sClean, aClean.sequence, ["d".repeat(64)]);
        const bClean = journal.claimWithSelection(sClean, "2".repeat(64), fpClean, { requireResolvedSelection: true });
        if (bClean.status !== "claimed") throw new Error("expected claimed");
        const cClean = journal.claimWithSelection(sClean, "3".repeat(64), fpClean, { requireResolvedSelection: true });
        expect(cClean).toMatchObject({ status: "claimed", selection: [], selectionClarificationRequired: true });
        expect(countFences(tmp.dbPath)).toBe(0);
        journal.resolveClaim(sClean, bClean.sequence);
        journal.resolveClaim(sClean, cClean.sequence);
        const dClean = journal.claimWithSelection(sClean, "4".repeat(64), fpClean, { requireResolvedSelection: true });
        expect(dClean).toMatchObject({ status: "claimed", selection: ["d".repeat(64)] });
        expect(countFences(tmp.dbPath)).toBe(0);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 2. Single-timestamp boundary: clock advancing between internal reads cannot skip purge fencing
    {
      const tmp = createTempDbPath();
      let nowMs = 1_766_810_000_000;
      let tickOnRead = false;
      const clock = () => {
        const val = nowMs;
        if (tickOnRead) nowMs += 5_000; // jump past B's expiry if clock were read twice inside claimWithSelection!
        return val;
      };
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: clock });
      try {
        const s = "a".repeat(64);
        const fp = "f".repeat(64);
        const aClaim = journal.claimWithSelection(s, "1".repeat(64), fp, { requireResolvedSelection: true });
        expect(aClaim.status).toBe("claimed");
        if (aClaim.status !== "claimed") throw new Error("expected claimed");
        journal.remember(s, aClaim.sequence, ["b".repeat(64)]);
        journal.close();

        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: clock });
        const bClaim = journal.claimWithSelection(s, "2".repeat(64), fp, { requireResolvedSelection: true });
        expect(bClaim.status).toBe("claimed");
        // Put clock 1ms before B expires (B expires at start + 31_000) and enable +5s jump on every clock call
        nowMs += 29_999;
        tickOnRead = true;
        const cClaim = journal.claimWithSelection(s, "3".repeat(64), fp, { requireResolvedSelection: true });
        tickOnRead = false;
        expect(cClaim).toMatchObject({ status: "claimed", selection: [], selectionClarificationRequired: true });
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 3. Combined reasoning + requireResolvedSelection:
    // confirmed A; uncertain B; restart; implicit follow-up must clarify; explicit B recovers;
    // clean general turn preserves B; single-goal synthesis with needsClarification:true clears selection.
    {
      const tmp = createTempDbPath();
      let journal = new SqliteConversationJournal(tmp.dbPath);
      try {
        const b = { actorId: "actor:combo", conversationId: "room:combo" };
        let lastTurn: { hasSelection: boolean; selectionClarificationRequired?: boolean } | undefined;
        let lastReply: ScopedConversationReply | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            requireResolvedSelection: true,
            reasoning: { enabled: true, capabilities: ["list_goals", "goal_status"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) {
                lastTurn = {
                  hasSelection: turn.hasSelection,
                  ...(turn.selectionClarificationRequired !== undefined
                    ? { selectionClarificationRequired: turn.selectionClarificationRequired }
                    : {}),
                };
              }
              if (turn.text === "direct") return { kind: "direct", text: "General note." };
              if (turn.text === "syn-a") {
                if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Compile" } };
                const o = obs[0];
                if (o.capability === "goal_status" && o.outcome === "found") {
                  return { kind: "synthesize", evidence: [{ goalRef: o.goal.goalRef, observationRefs: [o.ref] }] };
                }
              }
              if (turn.text === "syn-b") {
                if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Test" } };
                const o = obs[0];
                if (o.capability === "goal_status" && o.outcome === "found") {
                  return { kind: "synthesize", evidence: [{ goalRef: o.goal.goalRef, observationRefs: [o.ref] }] };
                }
              }
              if (turn.text === "syn-b-clarify") {
                if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { title: "Test" } };
                const o = obs[0];
                if (o.capability === "goal_status" && o.outcome === "found") {
                  return {
                    kind: "synthesize",
                    evidence: [{ goalRef: o.goal.goalRef, observationRefs: [o.ref] }],
                    needsClarification: true,
                  };
                }
              }
              if (turn.text === "follow") {
                if (obs.length === 0) return { kind: "read", capability: "goal_status", target: { selected: true } };
                const o = obs[0];
                if (o.capability === "goal_status" && o.outcome === "found") {
                  return { kind: "synthesize", evidence: [{ goalRef: o.goal.goalRef, observationRefs: [o.ref] }] };
                }
                return { kind: "clarify" };
              }
              return { kind: "clarify" };
            },
          });
        const send = (actual: ConversationBinding, r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
          lastReply = r;
          return p.kind === "snapshot_synthesis"
            ? matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, { synthesis: r.synthesis! })
            : matchesScopedDisclosure(p, actual, true, scope);
        };

        // Confirmed single-goal synthesis A
        expect((await makeHost(journal).handle({ binding: b, messageId: "a", text: "syn-a" }, { send })).status).toBe("delivered");
        // Clean general turn preserves A
        expect((await makeHost(journal).handle({ binding: b, messageId: "d1", text: "direct" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: true });
        // Uncertain B
        expect((await makeHost(journal).handle({ binding: b, messageId: "b-unc", text: "syn-b" }, { send: () => false })).status).toBe("uncertain");
        // Restart
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath);
        // Implicit follow-up must clarify and NOT select A
        expect((await makeHost(journal).handle({ binding: b, messageId: "f1", text: "follow" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: false, selectionClarificationRequired: true });
        expect(lastReply?.code).toBe("clarify");
        // Explicit B recovers selection
        expect((await makeHost(journal).handle({ binding: b, messageId: "b-ok", text: "syn-b" }, { send })).status).toBe("delivered");
        // Clean general turn preserves B
        expect((await makeHost(journal).handle({ binding: b, messageId: "d2", text: "direct" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: true });
        // Single-goal synthesis with needsClarification: true does NOT select
        expect((await makeHost(journal).handle({ binding: b, messageId: "b-cl", text: "syn-b-clarify" }, { send })).status).toBe("delivered");
        expect((await makeHost(journal).handle({ binding: b, messageId: "d3", text: "direct" }, { send })).status).toBe("delivered");
        expect(lastTurn).toEqual({ hasSelection: false });
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 4. Mixed-mode pending A + default unresolved B + opt-in C (no confirmed reply yet)
    // + late ACK A + B/C both expire before D: D must NOT return [A], while clean B resolution
    // must leave no false lasting fence and allow D to return [A].
    for (const resolveB of [false, true] as const) {
      const tmp = createTempDbPath();
      let nowMs = 1_766_820_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const s = "d".repeat(64);
        const fp = "f".repeat(64);
        const aId = "e".repeat(64);

        // Default 180s: claim A and leave it pending (no reply yet)
        const aClaim = journal.claimWithSelection(s, "1".repeat(64), fp);
        expect(aClaim.status).toBe("claimed");
        if (aClaim.status !== "claimed") throw new Error("expected claimed");
        journal.close();

        // +1s with 30s retention: default claim B, leave unresolved initially
        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        const bClaim = journal.claimWithSelection(s, "2".repeat(64), fp);
        expect(bClaim.status).toBe("claimed");
        if (bClaim.status !== "claimed") throw new Error("expected claimed");

        // +2s: opt-in claim C sees no confirmed selection yet; confirm clean general reply via resolveClaim(C)
        nowMs += 1_000;
        const cClaim = journal.claimWithSelection(s, "3".repeat(64), fp, { requireResolvedSelection: true });
        expect(cClaim).toMatchObject({ status: "claimed", selection: [] });
        if (cClaim.status !== "claimed") throw new Error("expected claimed");
        journal.resolveClaim(s, cClaim.sequence);

        if (resolveB) {
          journal.resolveClaim(s, bClaim.sequence);
        }

        // Late ACK A while A/B/C are all still live
        journal.remember(s, aClaim.sequence, [aId]);
        journal.close();

        // +33s: both B (expires +31s) and C (expires +32s) expired while A (+180s) is still live
        nowMs += 31_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 30_000, now: () => nowMs });
        const dClaim = journal.claimWithSelection(s, "4".repeat(64), fp, { requireResolvedSelection: true });
        if (resolveB) {
          expect(dClaim).toMatchObject({ status: "claimed", selection: [aId] });
          expect(countFences(tmp.dbPath)).toBe(0);
        } else {
          expect(dClaim).toMatchObject({ status: "claimed", selection: [], selectionClarificationRequired: true });
          expect(countFences(tmp.dbPath)).toBe(1);
          // After A itself expires (>180s), fence GCs to 0
          nowMs += 155_000;
          journal.claimWithSelection(s, "5".repeat(64), fp, { requireResolvedSelection: true });
          expect(countFences(tmp.dbPath)).toBe(0);
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("supports opt-in bounded goal_facts_batch with per-goal attribution and distinct factCoverage (#147)", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const fiveGoals: ConversationGoal[] = [1, 2, 3, 4, 5].map((i) => ({
        id: `batch-g-${i}`,
        title: `Task ${i}`,
        phase: "waiting_input",
        blocker: "input",
      }));
      const scope = visible(...fiveGoals);
      const makeDetails = (fifthRole: "other" | "self", extraKey = "internal_note") =>
        Object.fromEntries(
          fiveGoals.map((g, idx) => [
            g.id,
            {
              status: "visible" as const,
              goalId: g.id,
              complete: true,
              facts: [
                { key: "viewer_role", value: idx === 4 ? fifthRole : "other" },
                { key: extraKey, value: "do-not-expose" },
              ],
            },
          ]),
        );

      // 1. Constructor validation & disabled default behavior
      for (const bad of [
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: ["viewer_role"] }, // missing readDetail
        { enabled: true, capabilities: ["goal_facts_batch"], readDetail: () => ({ status: "not_found" }) }, // missing allowedFactKeys
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: [], readDetail: () => ({ status: "not_found" }) },
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: ["BAD-KEY"], readDetail: () => ({ status: "not_found" }) },
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: ["a", "a"], readDetail: () => ({ status: "not_found" }) },
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: ["a"], maxBatchGoals: 0, readDetail: () => ({ status: "not_found" }) },
        { enabled: true, capabilities: ["goal_facts_batch"], allowedFactKeys: ["a"], maxBatchGoals: 21, readDetail: () => ({ status: "not_found" }) },
      ]) {
        expect(
          () =>
            new ScopedConversationHost({
              journal,
              allowedTools: ["status"],
              reasoning: bad as unknown as ScopedConversationOptions["reasoning"],
              authorize: () => true,
              readScope: () => scope,
              propose: () => ({ kind: "clarify" }),
            }),
        ).toThrow(RangeError);
      }

      // Host without goal_facts_batch omits allowedFactKeys/maxBatchGoals and rejects batch proposals
      let sawBatchMeta = false;
      const noBatchHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          sawBatchMeta = "allowedFactKeys" in turn || "maxBatchGoals" in turn;
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          const l = obs[0];
          if (l.capability === "list_goals") {
            return {
              kind: "read",
              capability: "goal_facts_batch",
              goalRefs: [l.items[0].goalRef],
              keys: ["viewer_role"],
            };
          }
          return { kind: "clarify" };
        },
      });
      expect(
        (await noBatchHost.handle({ binding: { actorId: "actor:nb", conversationId: "room:nb" }, messageId: "1", text: "x" }, { send: () => true }))
          .status,
      ).toBe("model_error");
      expect(sawBatchMeta).toBe(false);

      // 2. Exact Issue #147 5-goal reproduction: changing 5th viewer_role changes observation & comparison,
      // strips unrequested keys, and reports full factCoverage; zero-match case also succeeds with full coverage.
      const runFiveGoal = async (mid: string, fifthRole: "other" | "self", zeroMatchWhenEmpty = false) => {
        const details = makeDetails(fifthRole);
        let scopeReads = 0;
        let detailReads = 0;
        let batchObs: Extract<ScopedReasoningObservation, { capability: "goal_facts_batch" }> | undefined;
        let lastReply: ScopedConversationReply | undefined;
        let lastProof: ScopedDisclosure | undefined;
        const b = { actorId: "actor:b147", conversationId: `room:${mid}` };
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 5,
            readDetail: (_b, gid) => {
              detailReads++;
              return details[gid] ?? { status: "not_found" };
            },
          },
          authorize: () => true,
          readScope: () => {
            scopeReads++;
            return scope;
          },
          propose: (turn) => {
            if (turn.text === "general") return { kind: "direct", text: "General explanation." };
            const obs = turn.observations ?? [];
            if (obs.length === 0) {
              expect(turn.allowedFactKeys).toEqual(["viewer_role"]);
              expect(turn.maxBatchGoals).toBe(5);
              return { kind: "read", capability: "list_goals" };
            }
            const list = obs[0];
            if (obs.length === 1 && list.capability === "list_goals") {
              return {
                kind: "read",
                capability: "goal_facts_batch",
                goalRefs: list.items.map((i) => i.goalRef),
                keys: ["viewer_role"],
              };
            }
            const batch = obs[1];
            if (list.capability === "list_goals" && batch.capability === "goal_facts_batch") {
              batchObs = batch;
              const matches = batch.items.filter(
                (i) => i.outcome === "found" && i.facts.some((f) => f.key === "viewer_role" && f.value === "self"),
              );
              if (zeroMatchWhenEmpty && matches.length === 0) {
                return { kind: "synthesize", evidence: [] };
              }
              return {
                kind: "synthesize",
                evidence: list.items.map((g) => ({
                  goalRef: g.goalRef,
                  observationRefs: [list.ref, batch.ref],
                  classification: "needs_input",
                })),
              };
            }
            return { kind: "clarify" };
          },
        });
        const send = (actual: ConversationBinding, r: ScopedConversationReply, _s: AbortSignal, p: ScopedDisclosure) => {
          lastReply = r;
          lastProof = p;
          if (p.kind === "snapshot_synthesis") {
            const freshDetails = (p.detailGoalRefs ?? []).map((ref) => details[resolveScopedGoalRef(actual, scope, ref)!.id]);
            return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
              synthesis: r.synthesis!,
              details: freshDetails,
            });
          }
          return matchesScopedDisclosure(p, actual, true);
        };
        const res = await host.handle({ binding: b, messageId: mid, text: zeroMatchWhenEmpty ? "match" : mid }, { send });
        const mainReply = lastReply!;
        const mainProof = lastProof!;
        const scopeReadsBeforeGeneral = scopeReads;
        const detailReadsBeforeGeneral = detailReads;
        const generalRes = await host.handle({ binding: b, messageId: `${mid}-gen`, text: "general" }, { send });
        expect(scopeReads).toBe(scopeReadsBeforeGeneral);
        expect(detailReads).toBe(detailReadsBeforeGeneral);
        return { res, generalRes, batchObs: batchObs!, reply: mainReply, proof: mainProof, details, b, scopeReads, detailReads };
      };

      const runOther = await runFiveGoal("other5", "other");
      const runSelf = await runFiveGoal("self5", "self");
      const runZero = await runFiveGoal("zero5", "other", true);
      expect(runOther.res.status).toBe("delivered");
      expect(runSelf.res.status).toBe("delivered");
      expect(runZero.res.status).toBe("delivered");
      expect(runOther.batchObs.items.filter((i) => i.outcome === "found" && i.facts.some((f) => f.value === "self")).length).toBe(0);
      expect(runSelf.batchObs.items.filter((i) => i.outcome === "found" && i.facts.some((f) => f.value === "self")).length).toBe(1);
      expect(runSelf.batchObs.batchComplete).toBe(true);
      expect(runSelf.batchObs.coveredCount).toBe(5);
      expect(runSelf.reply.synthesis?.factCoverage).toMatchObject({
        keys: ["viewer_role"],
        inspectedGoals: 5,
        completeGoals: 5,
        totalVisible: 5,
        complete: true,
      });
      expect(runSelf.reply.synthesis?.factCoverage?.goals.length).toBe(5);
      expect(runSelf.reply.synthesis?.factCoverage?.goals.every((g) => g.outcome === "complete")).toBe(true);
      expect(runSelf.reply.synthesis?.coverage).toBe("full");
      expect(runSelf.reply.synthesis?.complete).toBe(true);
      expect(runZero.reply.synthesis?.evidence).toEqual([]);
      expect(runZero.reply.synthesis?.factCoverage?.complete).toBe(true);
      expect(runZero.reply.text).toContain("No goal evidence cited");
      expect(runZero.reply.text).not.toContain("No matching visible goal evidence");
      expect(runZero.reply.text).toContain("observed fact coverage: complete, 5/5 visible goals complete for viewer_role");
      // Unrequested internal_note is stripped from both provider observations and reply evidence/text
      expect(JSON.stringify(runSelf.batchObs)).not.toContain("do-not-expose");
      expect(JSON.stringify(runSelf.reply.synthesis)).not.toContain("do-not-expose");
      expect(runSelf.reply.text).not.toContain("do-not-expose");
      // Ordinary chat performs zero reads
      expect(runSelf.generalRes.status).toBe("delivered");

      // 3. Insufficient bounds (maxBatchGoals: 3, maxReads: 2): distinguishes partial factCoverage from full 0-match
      {
        const details = makeDetails("self");
        let partialReply: ScopedConversationReply | undefined;
        let partialProof: ScopedDisclosure | undefined;
        const b = { actorId: "actor:p147", conversationId: "room:partial" };
        const partialHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 3,
            maxReads: 2,
            readDetail: (_b, gid) => details[gid] ?? { status: "not_found" },
          },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const list = obs[0];
            if (obs.length === 1 && list.capability === "list_goals") {
              if (turn.text === "over-budget") {
                return { kind: "read", capability: "goal_facts_batch", goalRefs: list.items.map((i) => i.goalRef), keys: ["viewer_role"] };
              }
              return {
                kind: "read",
                capability: "goal_facts_batch",
                goalRefs: list.items.slice(0, 3).map((i) => i.goalRef),
                keys: ["viewer_role"],
              };
            }
            return { kind: "synthesize", evidence: [] };
          },
        });
        expect((await partialHost.handle({ binding: b, messageId: "ob", text: "over-budget" }, { send: () => true })).status).toBe("budget");
        expect(
          (
            await partialHost.handle(
              { binding: b, messageId: "pt", text: "partial" },
              {
                send: (actual, r, _s, p) => {
                  partialReply = r;
                  partialProof = p;
                  const freshDetails = p.kind === "snapshot_synthesis"
                    ? (p.detailGoalRefs ?? []).map((ref) => details[resolveScopedGoalRef(actual, scope, ref)!.id])
                    : undefined;
                  return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                    synthesis: r.synthesis!,
                    details: freshDetails,
                  });
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(partialReply?.synthesis?.scopeComplete).toBe(true);
        expect(partialReply?.synthesis?.factCoverage).toMatchObject({
          keys: ["viewer_role"],
          inspectedGoals: 3,
          completeGoals: 3,
          totalVisible: 5,
          complete: false,
        });
        expect(partialReply?.synthesis?.factCoverage?.goals.length).toBe(3);
        expect(partialReply?.synthesis?.coverage).toBe("partial");
        expect(partialReply?.synthesis?.complete).toBe(false);
        expect(partialReply?.text).toContain("requested fact coverage is partial (3/5 visible goals complete for viewer_role)");
        expect(partialProof?.kind).toBe("snapshot_synthesis");
      }

      // 4. Multi-batch reads combine to complete 5/5 factCoverage
      {
        const details = makeDetails("self");
        let multiReply: ScopedConversationReply | undefined;
        const multiHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 3,
            maxReads: 3,
            readDetail: (_b, gid) => details[gid] ?? { status: "not_found" },
          },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const list = obs[0];
            if (obs.length === 1 && list.capability === "list_goals") {
              return { kind: "read", capability: "goal_facts_batch", goalRefs: list.items.slice(0, 3).map((i) => i.goalRef), keys: ["viewer_role"] };
            }
            if (obs.length === 2 && list.capability === "list_goals") {
              return { kind: "read", capability: "goal_facts_batch", goalRefs: list.items.slice(3, 5).map((i) => i.goalRef), keys: ["viewer_role"] };
            }
            if (list.capability === "list_goals") {
              const b1 = obs[1];
              const b2 = obs[2];
              return {
                kind: "synthesize",
                evidence: list.items.map((g, idx) => ({
                  goalRef: g.goalRef,
                  observationRefs: [list.ref, idx < 3 ? b1.ref : b2.ref],
                })),
              };
            }
            return { kind: "clarify" };
          },
        });
        expect(
          (
            await multiHost.handle(
              { binding: { actorId: "actor:m147", conversationId: "room:multi" }, messageId: "m1", text: "multi" },
              {
                send: (actual, r, _s, p) => {
                  multiReply = r;
                  const freshDetails = p.kind === "snapshot_synthesis"
                    ? (p.detailGoalRefs ?? []).map((ref) => details[resolveScopedGoalRef(actual, scope, ref)!.id])
                    : undefined;
                  return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                    synthesis: r.synthesis!,
                    details: freshDetails,
                  });
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(multiReply?.synthesis?.factCoverage).toMatchObject({
          keys: ["viewer_role"],
          inspectedGoals: 5,
          completeGoals: 5,
          totalVisible: 5,
          complete: true,
        });
        expect(multiReply?.synthesis?.factCoverage?.goals.length).toBe(5);
        expect(multiReply?.synthesis?.coverage).toBe("full");
      }

      // 5. Proof integrity fail-closed checks on factCoverage & projected detailFacts
      {
        const p = runSelf.proof as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
        const freshDetails = p.detailGoalRefs!.map((ref) => runSelf.details[resolveScopedGoalRef(runSelf.b, scope, ref)!.id]);
        expect(matchesScopedDisclosure(p, runSelf.b, true, scope, undefined, undefined, undefined, { synthesis: runSelf.reply.synthesis!, details: freshDetails })).toBe(true);
        // Strip factCoverage
        const stripped = { ...runSelf.reply.synthesis! };
        delete (stripped as { factCoverage?: unknown }).factCoverage;
        expect(matchesScopedDisclosure(p, runSelf.b, true, scope, undefined, undefined, undefined, { synthesis: stripped, details: freshDetails })).toBe(false);
        // Alter factCoverage
        expect(
          matchesScopedDisclosure(p, runSelf.b, true, scope, undefined, undefined, undefined, {
            synthesis: { ...runSelf.reply.synthesis!, factCoverage: { ...runSelf.reply.synthesis!.factCoverage!, completeGoals: 4, complete: false }, coverage: "partial", complete: false },
            details: freshDetails,
          }),
        ).toBe(false);
        // Missing details
        expect(matchesScopedDisclosure(p, runSelf.b, true, scope, undefined, undefined, undefined, { synthesis: runSelf.reply.synthesis! })).toBe(false);
        // Altered detail fact value
        const tamperedDetails = freshDetails.map((d, idx) =>
          idx === 0 ? { ...d, facts: [{ key: "viewer_role", value: "forged" }] } : d,
        );
        expect(matchesScopedDisclosure(p, runSelf.b, true, scope, undefined, undefined, undefined, { synthesis: runSelf.reply.synthesis!, details: tamperedDetails })).toBe(false);
      }

      // 6. Security/freshness fail-closed: not_found, partial detail, denied, mismatched goalId, disallowed key, unobserved ref, mutation during recheck
      const makeEdgeHost = (
        readDetail: NonNullable<ScopedConversationOptions["reasoning"]>["readDetail"],
        propose: ScopedConversationOptions["propose"],
        readScope: ScopedConversationOptions["readScope"] = () => scope,
      ) =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role", "stage"],
            maxBatchGoals: 5,
            readDetail,
          },
          authorize: () => true,
          readScope,
          propose,
        });

      const bEdge = { actorId: "actor:edge147", conversationId: "room:edge" };
      // not_found item cannot be cited as found evidence and forces partial factCoverage
      let nfReply: ScopedConversationReply | undefined;
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => (gid === fiveGoals[0].id ? { status: "not_found" } : { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const list = obs[0];
              if (obs.length === 1 && list.capability === "list_goals") {
                return { kind: "read", capability: "goal_facts_batch", goalRefs: list.items.map((i) => i.goalRef), keys: ["viewer_role", "stage"] };
              }
              const batch = obs[1];
              if (turn.text === "cite-nf" && batch.capability === "goal_facts_batch") {
                const nfRef = batch.items.find((i) => i.outcome === "not_found")!.goalRef;
                return { kind: "synthesize", evidence: [{ goalRef: nfRef, observationRefs: [batch.ref] }] };
              }
              return { kind: "synthesize", evidence: [] };
            },
          ).handle(
            { binding: bEdge, messageId: "nf-ok", text: "ok" },
            {
              send: (actual, r, _s, p) => {
                nfReply = r;
                const fresh = p.kind === "snapshot_synthesis"
                  ? (p.detailGoalRefs ?? []).map((ref) => {
                      const g = resolveScopedGoalRef(actual, scope, ref)!;
                      return g.id === fiveGoals[0].id
                        ? ({ status: "not_found" as const, goalId: g.id })
                        : ({ status: "visible" as const, goalId: g.id, complete: true, facts: [{ key: "viewer_role", value: "other" }] });
                    })
                  : undefined;
                return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, { synthesis: r.synthesis!, details: fresh });
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(nfReply?.synthesis?.factCoverage).toMatchObject({
        keys: ["stage", "viewer_role"],
        inspectedGoals: 5,
        completeGoals: 0,
        totalVisible: 5,
        complete: false,
      });
      expect(nfReply?.synthesis?.factCoverage?.goals.filter((g) => g.outcome === "not_found").length).toBe(1);
      expect(nfReply?.synthesis?.factCoverage?.goals.filter((g) => g.outcome === "missing_keys").length).toBe(4);
      expect(nfReply?.synthesis?.coverage).toBe("partial");
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => (gid === fiveGoals[0].id ? { status: "not_found" } : { status: "visible", goalId: gid, complete: true, facts: [] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const list = obs[0];
              if (obs.length === 1 && list.capability === "list_goals") {
                return { kind: "read", capability: "goal_facts_batch", goalRefs: list.items.map((i) => i.goalRef), keys: ["viewer_role"] };
              }
              const batch = obs[1];
              if (batch.capability === "goal_facts_batch") {
                const nfRef = batch.items.find((i) => i.outcome === "not_found")!.goalRef;
                return { kind: "synthesize", evidence: [{ goalRef: nfRef, observationRefs: [batch.ref] }] };
              }
              return { kind: "clarify" };
            },
          ).handle({ binding: bEdge, messageId: "nf-bad", text: "cite-nf" }, { send: () => true })
        ).status,
      ).toBe("model_error");

      // Revoked item -> denied; mismatched goalId -> tool_error; disallowed key -> model_error; unobserved ref -> stale
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => (gid === fiveGoals[2].id ? { status: "denied" } : { status: "visible", goalId: gid, complete: true, facts: [] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0];
              return l.capability === "list_goals"
                ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
                : { kind: "clarify" };
            },
          ).handle({ binding: bEdge, messageId: "e-den", text: "x" }, { send: () => true })
        ).status,
      ).toBe("denied");
      expect(
        (
          await makeEdgeHost(
            () => ({ status: "visible", goalId: "wrong-id", complete: true, facts: [] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0];
              return l.capability === "list_goals"
                ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
                : { kind: "clarify" };
            },
          ).handle({ binding: bEdge, messageId: "e-mis", text: "x" }, { send: () => true })
        ).status,
      ).toBe("tool_error");
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => ({ status: "visible", goalId: gid, complete: true, facts: [] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0];
              return l.capability === "list_goals"
                ? { kind: "read", capability: "goal_facts_batch", goalRefs: [l.items[0].goalRef], keys: ["internal_note"] }
                : { kind: "clarify" };
            },
          ).handle({ binding: bEdge, messageId: "e-key", text: "x" }, { send: () => true })
        ).status,
      ).toBe("model_error");
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => ({ status: "visible", goalId: gid, complete: true, facts: [] }),
            (turn) => {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              return { kind: "read", capability: "goal_facts_batch", goalRefs: ["g_0000000000000000"], keys: ["viewer_role"] };
            },
          ).handle({ binding: bEdge, messageId: "e-ref", text: "x" }, { send: () => true })
        ).status,
      ).toBe("stale");

      // Scope removal during fresh batch detail callback -> stale, stops before touching subsequent goals,
      // zero observation-bearing proposal after callback
      let mutScope = scope;
      let calls = 0;
      let proposeCount = 0;
      expect(
        (
          await makeEdgeHost(
            (_b, gid) => {
              calls++;
              if (calls === 6) mutScope = visible(...fiveGoals.slice(0, 4));
              return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
            },
            (turn) => {
              proposeCount++;
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0];
              if (obs.length === 1 && l.capability === "list_goals") {
                return { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] };
              }
              return { kind: "clarify" };
            },
            () => mutScope,
          ).handle({ binding: bEdge, messageId: "e-stale", text: "x" }, { send: () => true })
        ).status,
      ).toBe("stale");
      expect(proposeCount).toBe(2);
      expect(calls).toBe(6); // stopped immediately after first fresh recheck callback removed a goal

      // 7. Requested key absent on complete:true detail is NOT covered (missing_keys), proof revalidates per-goal presence,
      // all-self empty citation uses honest "No goal evidence cited" wording, and async revocation stops at goal 1.
      {
        const bAdv = { actorId: "actor:adv147", conversationId: "room:adv" };
        // 7a. 4 other + 1 visible complete:true facts:[] -> coveredCount=4, batchComplete=false, missing_keys
        const missingDetails = Object.fromEntries(
          fiveGoals.map((g, idx) => [
            g.id,
            {
              status: "visible" as const,
              goalId: g.id,
              complete: true,
              facts: idx === 4 ? [] : [{ key: "viewer_role", value: "other" }],
            },
          ]),
        );
        let missBatchObs: Extract<ScopedReasoningObservation, { capability: "goal_facts_batch" }> | undefined;
        let missReply: ScopedConversationReply | undefined;
        let missProof: ScopedDisclosure | undefined;
        const missHost = makeEdgeHost(
          (_b, gid) => missingDetails[gid],
          (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (obs.length === 1 && l.capability === "list_goals") {
              return { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] };
            }
            missBatchObs = obs[1] as Extract<ScopedReasoningObservation, { capability: "goal_facts_batch" }>;
            return { kind: "synthesize", evidence: [] };
          },
        );
        expect(
          (
            await missHost.handle(
              { binding: bAdv, messageId: "miss-1", text: "x" },
              {
                send: (actual, r, _s, p) => {
                  missReply = r;
                  missProof = p;
                  const fresh = p.kind === "snapshot_synthesis"
                    ? (p.detailGoalRefs ?? []).map((ref) => missingDetails[resolveScopedGoalRef(actual, scope, ref)!.id])
                    : undefined;
                  return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                    synthesis: r.synthesis!,
                    details: fresh,
                  });
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(missBatchObs?.coveredCount).toBe(4);
        expect(missBatchObs?.batchComplete).toBe(false);
        expect(missReply?.synthesis?.factCoverage?.completeGoals).toBe(4);
        expect(missReply?.synthesis?.factCoverage?.complete).toBe(false);
        expect(missReply?.synthesis?.coverage).toBe("partial");
        expect(missReply?.synthesis?.factCoverage?.goals.filter((g) => g.outcome === "missing_keys")).toEqual([
          { goalRef: expect.stringMatching(/^g_[a-f0-9]{16}$/), outcome: "missing_keys", missingKeys: ["viewer_role"] },
        ]);
        expect(missReply?.text).toContain("1 missing requested keys");
        expect(missReply?.text).toContain("No goal evidence cited");
        expect(missReply?.text).not.toContain("No matching visible goal evidence");
        // Forging missing_keys -> complete fails matchesScopedDisclosure
        const forgedCoverage = {
          ...missReply!.synthesis!.factCoverage!,
          completeGoals: 5,
          complete: true,
          goals: missReply!.synthesis!.factCoverage!.goals.map((g) => ({ goalRef: g.goalRef, outcome: "complete" as const })),
        };
        const mp = missProof as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
        const missFresh = mp.detailGoalRefs!.map((ref) => missingDetails[resolveScopedGoalRef(bAdv, scope, ref)!.id]);
        expect(
          matchesScopedDisclosure(mp, bAdv, true, scope, undefined, undefined, undefined, {
            synthesis: { ...missReply!.synthesis!, factCoverage: forgedCoverage, coverage: "full", complete: true },
            details: missFresh,
          }),
        ).toBe(false);

        // 7b. All-self empty citation uses honest "No goal evidence cited" wording (never claims zero matches)
        const allSelfDetails = Object.fromEntries(
          fiveGoals.map((g) => [
            g.id,
            { status: "visible" as const, goalId: g.id, complete: true, facts: [{ key: "viewer_role", value: "self" }] },
          ]),
        );
        let allSelfReply: ScopedConversationReply | undefined;
        expect(
          (
            await makeEdgeHost(
              (_b, gid) => allSelfDetails[gid],
              (turn) => {
                const obs = turn.observations ?? [];
                if (obs.length === 0) return { kind: "read", capability: "list_goals" };
                const l = obs[0];
                if (obs.length === 1 && l.capability === "list_goals") {
                  return { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] };
                }
                return { kind: "synthesize", evidence: [] };
              },
            ).handle(
              { binding: bAdv, messageId: "all-self", text: "x" },
              {
                send: (actual, r, _s, p) => {
                  allSelfReply = r;
                  const fresh = p.kind === "snapshot_synthesis"
                    ? (p.detailGoalRefs ?? []).map((ref) => allSelfDetails[resolveScopedGoalRef(actual, scope, ref)!.id])
                    : undefined;
                  return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                    synthesis: r.synthesis!,
                    details: fresh,
                  });
                },
              },
            )
          ).status,
        ).toBe("delivered");
        expect(allSelfReply?.text).toContain("No goal evidence cited");
        expect(allSelfReply?.text).not.toContain("No matching visible goal evidence");

        // 7c. Async revocation during first batch detail callback stops immediately (detailReads === 1, NOT 5)
        let authorized = true;
        let revokedReads = 0;
        const revokeHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 5,
            readDetail: (_b, gid) => {
              revokedReads++;
              authorized = false;
              return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
            },
          },
          authorize: () => authorized,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            return l.capability === "list_goals"
              ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
              : { kind: "clarify" };
          },
        });
        expect((await revokeHost.handle({ binding: bAdv, messageId: "rev-batch", text: "x" }, { send: () => true })).status).toBe("denied");
        expect(revokedReads).toBe(1);

        // 7d. Provider removes first requested goal from readScope while membership stays true -> stale, 0 detail reads
        let driftScope = scope;
        let driftDetailReads = 0;
        const driftHost = makeEdgeHost(
          (_b, gid) => {
            driftDetailReads++;
            return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
          },
          (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            if (obs.length === 1 && l.capability === "list_goals") {
              driftScope = visible(...fiveGoals.slice(1));
              return { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] };
            }
            return { kind: "clarify" };
          },
          () => driftScope,
        );
        expect((await driftHost.handle({ binding: bAdv, messageId: "drift-first", text: "x" }, { send: () => true })).status).toBe("stale");
        expect(driftDetailReads).toBe(0);

        // 7e. readScope revokes membership while returning unchanged snapshot before 2nd batch item -> denied, 1 detail read (not 2)
        let batchAuth = true;
        let batchDetailReads = 0;
        const batchScopeRevokeHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 5,
            readDetail: (_b, gid) => {
              batchDetailReads++;
              return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
            },
          },
          authorize: () => batchAuth,
          readScope: () => {
            if (batchDetailReads === 1) batchAuth = false;
            return scope;
          },
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            return l.capability === "list_goals"
              ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
              : { kind: "clarify" };
          },
        });
        expect((await batchScopeRevokeHost.handle({ binding: bAdv, messageId: "rev-batch-scope", text: "x" }, { send: () => true })).status).toBe("denied");
        expect(batchDetailReads).toBe(1);

        // 7f. readScope revokes membership while returning unchanged snapshot during first refresh read (i=0) -> denied, 5 detail reads (not 6)
        let refAuthFirst = true;
        let refDetailReadsFirst = 0;
        const refFirstRevokeHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 5,
            readDetail: (_b, gid) => {
              refDetailReadsFirst++;
              return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
            },
          },
          authorize: () => refAuthFirst,
          readScope: () => {
            if (refDetailReadsFirst === 5) refAuthFirst = false;
            return scope;
          },
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            return l.capability === "list_goals"
              ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
              : { kind: "clarify" };
          },
        });
        expect((await refFirstRevokeHost.handle({ binding: bAdv, messageId: "rev-refresh-first", text: "x" }, { send: () => true })).status).toBe("denied");
        expect(refDetailReadsFirst).toBe(5);

        // 7g. readScope revokes membership while returning unchanged snapshot during second refresh read (i=1) -> denied, 6 detail reads (not 7)
        let refAuthSecond = true;
        let refDetailReadsSecond = 0;
        const refSecondRevokeHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxBatchGoals: 5,
            readDetail: (_b, gid) => {
              refDetailReadsSecond++;
              return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "other" }] };
            },
          },
          authorize: () => refAuthSecond,
          readScope: () => {
            if (refDetailReadsSecond === 6) refAuthSecond = false;
            return scope;
          },
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0];
            return l.capability === "list_goals"
              ? { kind: "read", capability: "goal_facts_batch", goalRefs: l.items.map((i) => i.goalRef), keys: ["viewer_role"] }
              : { kind: "clarify" };
          },
        });
        expect((await refSecondRevokeHost.handle({ binding: bAdv, messageId: "rev-refresh-second", text: "x" }, { send: () => true })).status).toBe("denied");
        expect(refDetailReadsSecond).toBe(6);
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("exposes opt-in immutable reasoningBudget with validation and unchanged default shapes (#159)", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      // Invalid exposeBudget values fail closed for both enabled: true and enabled: false
      for (const enabled of [true, false]) {
        for (const bad of ["true", 1, null, {}]) {
          expect(
            () =>
              new ScopedConversationHost({
                journal,
                allowedTools: [],
                reasoning: {
                  enabled,
                  ...(enabled ? { capabilities: ["list_goals"] as const } : {}),
                  exposeBudget: bad as unknown as boolean,
                },
                authorize: () => true,
                readScope: () => visible(alpha),
                propose: () => ({ kind: "clarify" }),
              }),
          ).toThrow(RangeError);
        }
      }

      // Disabled reasoning ignores exposeBudget: true and omits reasoningBudget
      let disabledTurnKeys: string[] = [];
      const disabledHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        reasoning: { enabled: false, exposeBudget: true },
        authorize: () => true,
        readScope: () => visible(alpha),
        propose: (turn) => {
          disabledTurnKeys = Object.keys(turn).sort();
          return { kind: "clarify" };
        },
      });
      expect(
        (await disabledHost.handle({ binding: { actorId: "a:159-dis", conversationId: "r:159-dis" }, messageId: "d1", text: "hi" }, { send: () => true })).status,
      ).toBe("delivered");
      expect(disabledTurnKeys).not.toContain("reasoningBudget");

      // Default (omitted) and explicit exposeBudget: false omit reasoningBudget and keep exact prior turn keys
      for (const mode of ["omitted", "false"] as const) {
        const seenKeys: string[][] = [];
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: {
            enabled: true,
            capabilities: ["list_goals"],
            ...(mode === "false" ? { exposeBudget: false } : {}),
          },
          authorize: () => true,
          readScope: () => visible(alpha),
          propose: (turn) => {
            seenKeys.push(Object.keys(turn).sort());
            return turn.observations?.length ? { kind: "clarify" } : { kind: "read", capability: "list_goals" };
          },
        });
        expect(
          (await host.handle({ binding: { actorId: `a:159-${mode}`, conversationId: `r:159-${mode}` }, messageId: "m1", text: "hi" }, { send: () => true })).status,
        ).toBe("delivered");
        expect(seenKeys).toEqual([
          ["allowedTools", "capabilities", "hasSelection", "observations", "outcomes", "text"],
          ["allowedTools", "capabilities", "hasSelection", "observations", "outcomes", "text"],
        ]);
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("distinguishes the three minimal reproduction second callbacks and honors canRead: false (#159)", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const scope = visible(alpha);
      const cases = [
        { name: "reads-exhausted", maxReads: 1, maxModelTurns: 4, expectedOutcome: "budget" as const },
        { name: "both-available", maxReads: 3, maxModelTurns: 4, expectedOutcome: "delivered" as const },
        { name: "last-model-round", maxReads: 3, maxModelTurns: 2, expectedOutcome: "budget" as const },
      ];

      // Without exposeBudget: three independent fixtures with identical binding/input produce identical second callbacks
      const hiddenSecondTurns: ScopedModelTurn[] = [];
      for (const c of cases) {
        const caseTmp = createTempDbPath();
        const caseJournal = new SqliteConversationJournal(caseTmp.dbPath);
        try {
          let calls = 0;
          const host = new ScopedConversationHost({
            journal: caseJournal,
            allowedTools: [],
            maxModelTurns: c.maxModelTurns,
            reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: c.maxReads },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              calls++;
              if (calls === 2) hiddenSecondTurns.push(turn);
              return calls <= 2 ? { kind: "read", capability: "list_goals" } : { kind: "clarify" };
            },
          });
          const res = await host.handle(
            { binding: { actorId: "a:159-hidden", conversationId: "r:159-hidden" }, messageId: "m1", text: "status" },
            { send: () => true },
          );
          expect(res.status).toBe(c.expectedOutcome);
        } finally {
          caseJournal.close();
          caseTmp.cleanup();
        }
      }
      expect(hiddenSecondTurns[0]).toEqual(hiddenSecondTurns[1]);
      expect(hiddenSecondTurns[1]).toEqual(hiddenSecondTurns[2]);

      // With exposeBudget: true: all three second callbacks are distinct and exact
      const exposedBudgets: ScopedReasoningBudget[] = [];
      for (const c of cases) {
        let calls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          maxModelTurns: c.maxModelTurns,
          reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: c.maxReads, exposeBudget: true },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            calls++;
            if (calls === 2) {
              expect(turn.reasoningBudget).toBeDefined();
              expect(Object.isFrozen(turn.reasoningBudget)).toBe(true);
              exposedBudgets.push(turn.reasoningBudget!);
            }
            // Ignore the signal to confirm host enforcement stays unchanged
            return calls <= 2 ? { kind: "read", capability: "list_goals" } : { kind: "clarify" };
          },
        });
        const res = await host.handle(
          { binding: { actorId: `a:159-e-${c.name}`, conversationId: `r:159-e-${c.name}` }, messageId: "m1", text: "status" },
          { send: () => true },
        );
        expect(res.status).toBe(c.expectedOutcome);
      }
      expect(exposedBudgets).toEqual([
        {
          maxReads: 1,
          readsUsed: 1,
          remainingReads: 0,
          maxModelTurns: 4,
          modelTurnsUsed: 1,
          remainingModelTurns: 3,
          remainingModelTurnsAfterCurrent: 2,
          canRead: false,
        },
        {
          maxReads: 3,
          readsUsed: 1,
          remainingReads: 2,
          maxModelTurns: 4,
          modelTurnsUsed: 1,
          remainingModelTurns: 3,
          remainingModelTurnsAfterCurrent: 2,
          canRead: true,
        },
        {
          maxReads: 3,
          readsUsed: 1,
          remainingReads: 2,
          maxModelTurns: 2,
          modelTurnsUsed: 1,
          remainingModelTurns: 1,
          remainingModelTurnsAfterCurrent: 0,
          canRead: false,
        },
      ]);

      // Exact primitive keys with no sensitive task/user/credential fields
      for (const b of exposedBudgets) {
        expect(Object.keys(b).sort()).toEqual([
          "canRead",
          "maxModelTurns",
          "maxReads",
          "modelTurnsUsed",
          "readsUsed",
          "remainingModelTurns",
          "remainingModelTurnsAfterCurrent",
          "remainingReads",
        ]);
      }

      // Honoring canRead: false lets provider return a grounded answer without an extra read call
      for (const c of [cases[0], cases[2]]) {
        let scopeReads = 0;
        let reply: ScopedConversationReply | undefined;
        let proof: ScopedDisclosure | undefined;
        const b = { actorId: `a:159-g-${c.name}`, conversationId: `r:159-g-${c.name}` };
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          maxModelTurns: c.maxModelTurns,
          reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: c.maxReads, exposeBudget: true },
          authorize: () => true,
          readScope: () => {
            scopeReads++;
            return scope;
          },
          propose: (turn) => {
            if (turn.reasoningBudget!.canRead) {
              return { kind: "read", capability: "list_goals" };
            }
            const obs = turn.observations?.[0];
            if (obs?.capability === "list_goals" && obs.items.length === 1) {
              return {
                kind: "synthesize",
                evidence: [{ goalRef: obs.items[0].goalRef, observationRefs: [obs.ref], classification: "in_progress" }],
              };
            }
            return { kind: "clarify" };
          },
        });
        const res = await host.handle(
          { binding: b, messageId: "m1", text: "status" },
          {
            send: (actual, r, _s, p) => {
              reply = r;
              proof = p;
              return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, { synthesis: r.synthesis! });
            },
          },
        );
        expect(res).toMatchObject({ status: "delivered", code: "synthesis" });
        expect(reply?.synthesis?.complete).toBe(true);
        expect(proof?.kind).toBe("snapshot_synthesis");
        expect(scopeReads).toBe(3); // initial + pre-callback freshness + egress freshness; zero extra reads
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("tracks first/last rounds, non-default limits, batch reads, isolation, immutability, hybrid tools, and enforcement (#159)", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const gamma: ConversationGoal = { id: "c", title: "Deploy", phase: "queued", blocker: "none" };
      const scope = visible(alpha, beta, gamma);

      // 1. Default limits (3/4), single-round (maxModelTurns: 1), and non-default (5/6, 2/5)
      const configs = [
        { maxReads: undefined, maxModelTurns: undefined, effReads: 3, effTurns: 4 },
        { maxReads: 3, maxModelTurns: 1, effReads: 3, effTurns: 1 },
        { maxReads: 5, maxModelTurns: 6, effReads: 5, effTurns: 6 },
        { maxReads: 2, maxModelTurns: 5, effReads: 2, effTurns: 5 },
      ];
      for (const cfg of configs) {
        const snapshots: ScopedReasoningBudget[] = [];
        let scopeReads = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          ...(cfg.maxModelTurns !== undefined ? { maxModelTurns: cfg.maxModelTurns } : {}),
          reasoning: {
            enabled: true,
            capabilities: ["list_goals"],
            ...(cfg.maxReads !== undefined ? { maxReads: cfg.maxReads } : {}),
            exposeBudget: true,
          },
          authorize: () => true,
          readScope: () => {
            scopeReads++;
            return scope;
          },
          propose: (turn) => {
            snapshots.push(turn.reasoningBudget!);
            return turn.reasoningBudget!.canRead ? { kind: "read", capability: "list_goals" } : { kind: "clarify" };
          },
        });
        const res = await host.handle(
          { binding: { actorId: `a:159-l-${cfg.effReads}-${cfg.effTurns}`, conversationId: "r:159-l" }, messageId: "m1", text: "go" },
          { send: () => true },
        );
        expect(res).toMatchObject({ status: "delivered", code: "clarify" });
        const expectedRounds = Math.min(cfg.effReads + 1, cfg.effTurns);
        expect(snapshots).toHaveLength(expectedRounds);
        for (let i = 0; i < expectedRounds; i++) {
          expect(snapshots[i]).toEqual({
            maxReads: cfg.effReads,
            readsUsed: i,
            remainingReads: cfg.effReads - i,
            maxModelTurns: cfg.effTurns,
            modelTurnsUsed: i,
            remainingModelTurns: cfg.effTurns - i,
            remainingModelTurnsAfterCurrent: cfg.effTurns - i - 1,
            canRead: cfg.effReads - i > 0 && cfg.effTurns - i - 1 > 0,
          });
        }
        expect(snapshots[expectedRounds - 1].canRead).toBe(false);
        if (cfg.effTurns === 1) expect(scopeReads).toBe(0);
      }

      // 2. Ignoring canRead: false on maxModelTurns: 1 stops before calling readScope
      let singleScopeReads = 0;
      const singleTurnHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        maxModelTurns: 1,
        reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: 3, exposeBudget: true },
        authorize: () => true,
        readScope: () => {
          singleScopeReads++;
          return scope;
        },
        propose: () => ({ kind: "read", capability: "list_goals" }),
      });
      expect(
        (await singleTurnHost.handle({ binding: { actorId: "a:159-single", conversationId: "r:159-single" }, messageId: "m1", text: "go" }, { send: () => true })).status,
      ).toBe("budget");
      expect(singleScopeReads).toBe(0);

      // 3. Multi-goal goal_facts_batch counts once; ignoring canRead: false stops before readDetail
      const batchBudgets: ScopedReasoningBudget[] = [];
      let batchDetailCalls = 0;
      let batchReply: ScopedConversationReply | undefined;
      const batchDetails = scope.goals.map((g) => ({
        status: "visible" as const,
        goalId: g.id,
        complete: true,
        facts: [{ key: "viewer_role", value: "member" }],
      }));
      const batchHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        maxModelTurns: 4,
        reasoning: {
          enabled: true,
          capabilities: ["list_goals", "goal_facts_batch"],
          allowedFactKeys: ["viewer_role"],
          maxReads: 2,
          exposeBudget: true,
          readDetail: (_b, gid) => {
            batchDetailCalls++;
            return { status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "member" }] };
          },
        },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          batchBudgets.push(turn.reasoningBudget!);
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          if (obs.length === 1 && obs[0].capability === "list_goals") {
            return {
              kind: "read",
              capability: "goal_facts_batch",
              goalRefs: obs[0].items.map((i) => i.goalRef),
              keys: ["viewer_role"],
            };
          }
          expect(turn.reasoningBudget!.canRead).toBe(false);
          const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
          return {
            kind: "synthesize",
            evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref, obs[1].ref] })),
          };
        },
      });
      const batchRes = await batchHost.handle(
        { binding: { actorId: "a:159-batch", conversationId: "r:159-batch" }, messageId: "b1", text: "facts" },
        {
          send: (actual, r, _s, p) => {
            batchReply = r;
            return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
              synthesis: r.synthesis!,
              details: batchDetails,
            });
          },
        },
      );
      expect(batchRes).toMatchObject({ status: "delivered", code: "synthesis" });
      expect(batchReply?.synthesis?.factCoverage?.complete).toBe(true);
      expect(batchBudgets[2]).toEqual({
        maxReads: 2,
        readsUsed: 2,
        remainingReads: 0,
        maxModelTurns: 4,
        modelTurnsUsed: 2,
        remainingModelTurns: 2,
        remainingModelTurnsAfterCurrent: 1,
        canRead: false,
      });
      expect(batchDetailCalls).toBe(9); // 3 goals on batch read + 3 pre-callback freshness + 3 egress freshness

      // Ignoring canRead: false stops BEFORE calling readDetail on both maxReads=1/4 and maxReads=3/2
      for (const pair of [
        { maxReads: 1, maxModelTurns: 4 },
        { maxReads: 3, maxModelTurns: 2 },
      ]) {
        let detailCalls = 0;
        const guardHost = new ScopedConversationHost({
          journal,
          allowedTools: [],
          maxModelTurns: pair.maxModelTurns,
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "goal_detail"],
            maxReads: pair.maxReads,
            exposeBudget: true,
            readDetail: (_b, gid) => {
              detailCalls++;
              return { status: "visible", goalId: gid, complete: true, facts: [] };
            },
          },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return { kind: "read", capability: "goal_detail", target: { ref: l.items[0].goalRef } };
          },
        });
        expect(
          (
            await guardHost.handle(
              { binding: { actorId: `a:159-gd-${pair.maxReads}-${pair.maxModelTurns}`, conversationId: "r:159-gd" }, messageId: "m1", text: "go" },
              { send: () => true },
            )
          ).status,
        ).toBe("budget");
        expect(detailCalls).toBe(0);
      }

      // 4. Mutation attempt throws TypeError and cannot affect host enforcement
      let mutationThrew = false;
      const mutateHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        maxModelTurns: 4,
        reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: 1, exposeBudget: true },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          if (turn.observations?.length === 1) {
            try {
              (turn.reasoningBudget as { canRead: boolean; remainingReads: number }).canRead = true;
            } catch (err) {
              mutationThrew = err instanceof TypeError;
            }
          }
          return { kind: "read", capability: "list_goals" };
        },
      });
      expect(
        (await mutateHost.handle({ binding: { actorId: "a:159-mut", conversationId: "r:159-mut" }, messageId: "m1", text: "go" }, { send: () => true })).status,
      ).toBe("budget");
      expect(mutationThrew).toBe(true);

      // 5. Independent concurrent conversations on one host maintain isolated budgets
      const convReads = new Map<string, ScopedReasoningBudget[]>();
      let releaseFirst!: () => void;
      const gate = new Promise<void>((resolve) => {
        releaseFirst = resolve;
      });
      let firstEntered = false;
      const sharedHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        maxModelTurns: 4,
        reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: 2, exposeBudget: true },
        authorize: () => true,
        readScope: () => scope,
        propose: async (turn) => {
          const list = convReads.get(turn.text) ?? [];
          list.push(turn.reasoningBudget!);
          convReads.set(turn.text, list);
          if (turn.text === "conv-1" && list.length === 1) {
            firstEntered = true;
            await gate;
            return { kind: "read", capability: "list_goals" };
          }
          return turn.reasoningBudget!.canRead ? { kind: "read", capability: "list_goals" } : { kind: "clarify" };
        },
      });
      const p1 = sharedHost.handle({ binding: { actorId: "a:159-c1", conversationId: "r:159-c1" }, messageId: "m1", text: "conv-1" }, { send: () => true });
      while (!firstEntered) await new Promise((r) => setTimeout(r, 1));
      const p2 = sharedHost.handle({ binding: { actorId: "a:159-c2", conversationId: "r:159-c2" }, messageId: "m1", text: "conv-2" }, { send: () => true });
      const r2 = await p2;
      releaseFirst();
      const r1 = await p1;
      expect(r1).toMatchObject({ status: "delivered", code: "clarify" });
      expect(r2).toMatchObject({ status: "delivered", code: "clarify" });
      expect(convReads.get("conv-1")!.map((b) => b.readsUsed)).toEqual([0, 1, 2]);
      expect(convReads.get("conv-2")!.map((b) => b.readsUsed)).toEqual([0, 1, 2]);
      expect(convReads.get("conv-1")!.map((b) => b.remainingReads)).toEqual([2, 1, 0]);
      expect(convReads.get("conv-2")!.map((b) => b.remainingReads)).toEqual([2, 1, 0]);

      // 6. Hybrid host: after a legacy tool call, reasoningBudget.canRead becomes false
      let hybridRound2Budget: ScopedReasoningBudget | undefined;
      const hybridHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        maxModelTurns: 4,
        reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: 3, exposeBudget: true },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          if (turn.outcomes.length === 0) return tool("status", { title: "Compile" });
          hybridRound2Budget = turn.reasoningBudget;
          return { kind: "finish" };
        },
      });
      expect(
        (await hybridHost.handle({ binding: { actorId: "a:159-hyb", conversationId: "r:159-hyb" }, messageId: "m1", text: "status" }, { send: () => true })).status,
      ).toBe("delivered");
      expect(hybridRound2Budget?.remainingReads).toBe(3);
      expect(hybridRound2Budget?.remainingModelTurnsAfterCurrent).toBe(2);
      expect(hybridRound2Budget?.canRead).toBe(false);

      // 7. Authorization revocation still fails closed with 0 sends when exposeBudget is true
      let revAuth = true;
      let revSends = 0;
      const revHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        maxModelTurns: 4,
        reasoning: { enabled: true, capabilities: ["list_goals"], maxReads: 3, exposeBudget: true },
        authorize: () => revAuth,
        readScope: () => scope,
        propose: (turn) => {
          if (turn.observations?.length === 0) return { kind: "read", capability: "list_goals" };
          revAuth = false;
          return { kind: "clarify" };
        },
      });
      expect(
        (
          await revHost.handle(
            { binding: { actorId: "a:159-rev", conversationId: "r:159-rev" }, messageId: "m1", text: "status" },
            {
              send: () => {
                revSends++;
                return true;
              },
            },
          )
        ).status,
      ).toBe("denied");
      expect(revSends).toBe(0);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("validates maxSelectedGoals and preserves opt-out behavior including shared-journal safety (#162)", async () => {
    const tmp = createTempDbPath();
    const journal = new SqliteConversationJournal(tmp.dbPath);
    try {
      const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
      const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
      const scope = visible(pine, cedar);

      // Invalid maxSelectedGoals throws RangeError for both enabled: true and enabled: false
      for (const enabled of [true, false]) {
        for (const bad of [0, 1, 21, 2.5, "2", null]) {
          expect(
            () =>
              new ScopedConversationHost({
                journal,
                allowedTools: [],
                reasoning: {
                  enabled,
                  ...(enabled ? { capabilities: ["list_goals", "selected_goals"] as const } : {}),
                  maxSelectedGoals: bad as unknown as number,
                },
                authorize: () => true,
                readScope: () => scope,
                propose: () => ({ kind: "clarify" }),
              }),
          ).toThrow(RangeError);
        }
      }

      // Opt-out host omits selected_goals metadata, clears multi-goal synthesis, and rejects selected_goals reads
      const optOutKeys: string[][] = [];
      const optOutHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          optOutKeys.push(Object.keys(turn).sort());
          if (turn.text === "bad-read") return { kind: "read", capability: "selected_goals" };
          if (turn.text === "compare") {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return {
              kind: "synthesize",
              evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })),
            };
          }
          return { kind: "clarify" };
        },
      });
      const bOpt = { actorId: "a:162-opt", conversationId: "r:162-opt" };
      expect((await optOutHost.handle({ binding: bOpt, messageId: "o1", text: "bad-read" }, { send: () => true })).status).toBe("model_error");
      expect((await optOutHost.handle({ binding: bOpt, messageId: "o2", text: "compare" }, { send: () => true })).status).toBe("delivered");
      for (const keys of optOutKeys) {
        expect(keys).not.toContain("hasSelectedGoals");
        expect(keys).not.toContain("selectedGoalCount");
        expect(keys).not.toContain("maxSelectedGoals");
      }

      // selected_goals is safe by construction: reject requireResolvedSelection: false and missing journal hooks
      expect(
        () =>
          new ScopedConversationHost({
            journal,
            allowedTools: [],
            requireResolvedSelection: false,
            reasoning: { enabled: true, capabilities: ["selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);
      expect(
        () =>
          new ScopedConversationHost({
            journal: {
              claimWithSelection: (s, k, f, o) => journal.claimWithSelection(s, k, f, o),
              remember: (s, seq, ids) => journal.remember(s, seq, ids),
              rememberSelectedGoals: (s, seq, ids) => journal.rememberSelectedGoals(s, seq, ids),
              isSelectionSnapshotLive: (s, c, before) => journal.isSelectionSnapshotLive(s, c, before),
            },
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);
      expect(
        () =>
          new ScopedConversationHost({
            journal: {
              claimWithSelection: (s, k, f, o) => journal.claimWithSelection(s, k, f, o),
              remember: (s, seq, ids) => journal.remember(s, seq, ids),
              resolveClaim: (s, seq) => journal.resolveClaim(s, seq),
              isSelectionSnapshotLive: (s, c, before) => journal.isSelectionSnapshotLive(s, c, before),
            },
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);
      expect(
        () =>
          new ScopedConversationHost({
            journal: {
              claimWithSelection: (s, k, f, o) => journal.claimWithSelection(s, k, f, o),
              remember: (s, seq, ids) => journal.remember(s, seq, ids),
              resolveClaim: (s, seq) => journal.resolveClaim(s, seq),
              rememberSelectedGoals: (s, seq, ids) => journal.rememberSelectedGoals(s, seq, ids),
            },
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: () => ({ kind: "clarify" }),
          }),
      ).toThrow(RangeError);

      // Extra keys on selected_goals proposal fail with model_error even when enabled
      const badPropHost = new ScopedConversationHost({
        journal,
        allowedTools: [],
        reasoning: { enabled: true, capabilities: ["selected_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) =>
          turn.text === "extra-target"
            ? { kind: "read", capability: "selected_goals", target: { selected: true } }
            : { kind: "read", capability: "selected_goals", filter: {} },
      });
      const bBad = { actorId: "a:162-bad", conversationId: "r:162-bad" };
      expect((await badPropHost.handle({ binding: bBad, messageId: "bp1", text: "extra-target" }, { send: () => true })).status).toBe("model_error");
      expect((await badPropHost.handle({ binding: bBad, messageId: "bp2", text: "extra-filter" }, { send: () => true })).status).toBe("model_error");

      // Shared journal: Host A (selected_goals enabled) confirms [Pine, Cedar];
      // Host B (opt-out) handles a follow-up cleanly with hasSelection: false (no crash, no older single revival)
      const bMix = { actorId: "a:162-mix", conversationId: "r:162-mix" };
      const hostA = new ScopedConversationHost({
        journal,
        allowedTools: [],
        requireResolvedSelection: true,
        reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (obs.length === 0) return { kind: "read", capability: "list_goals" };
          const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
          if (turn.text === "one") {
            return { kind: "synthesize", evidence: [{ goalRef: l.items[0].goalRef, observationRefs: [l.ref] }] };
          }
          return {
            kind: "synthesize",
            evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })),
          };
        },
      });
      expect((await hostA.handle({ binding: bMix, messageId: "m-one", text: "one" }, { send: () => true })).status).toBe("delivered");
      expect((await hostA.handle({ binding: bMix, messageId: "m-two", text: "two" }, { send: () => true })).status).toBe("delivered");

      let optOutFollow: { hasSelection: boolean; clarification: boolean } | undefined;
      const hostB = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        requireResolvedSelection: true,
        reasoning: { enabled: true, capabilities: ["list_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          optOutFollow = {
            hasSelection: turn.hasSelection,
            clarification: turn.selectionClarificationRequired === true,
          };
          return { kind: "clarify" };
        },
      });
      expect((await hostB.handle({ binding: bMix, messageId: "m-b", text: "follow" }, { send: () => true })).status).toBe("delivered");
      expect(optOutFollow).toEqual({ hasSelection: false, clarification: false });

      // journal.remember and rememberSelectedGoals reject duplicate/invalid multi-goal hashes
      const sHash = "1".repeat(64);
      const claim = journal.claimWithSelection("a".repeat(64), "b".repeat(64), "c".repeat(64), { allowMultiGoalSelection: true });
      expect(claim.status).toBe("claimed");
      if (claim.status === "claimed") {
        expect(() => journal.remember("a".repeat(64), claim.sequence, [sHash, sHash])).toThrow("Invalid conversation selection");
        expect(() => journal.rememberSelectedGoals("a".repeat(64), claim.sequence, [sHash])).toThrow("Invalid conversation selection");
        expect(() => journal.rememberSelectedGoals("a".repeat(64), claim.sequence, [sHash, sHash])).toThrow("Invalid conversation selection");
        const tooMany = Array.from({ length: 21 }, (_, idx) => idx.toString(16).padStart(64, "0"));
        expect(() => journal.rememberSelectedGoals("a".repeat(64), claim.sequence, tooMany)).toThrow("Invalid conversation selection");
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("distinguishes confirmed comparison pairs and opposite orders across restart with fresh facts (#162)", async () => {
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "running", blocker: "none" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
    const birch: ConversationGoal = { id: "birch", title: "Birch", phase: "waiting_input", blocker: "input" };
    const b = { actorId: "actor:162", conversationId: "room:162" };

    const runs: Array<{ name: string; titles: string[] }> = [
      { name: "fresh", titles: [] },
      { name: "control-one", titles: ["Pine"] },
      { name: "pine-cedar", titles: ["Pine", "Cedar"] },
      { name: "cedar-elm", titles: ["Cedar", "Elm"] },
      { name: "cedar-pine", titles: ["Cedar", "Pine"] },
    ];

    for (const run of runs) {
      const tmp = createTempDbPath();
      let journal = new SqliteConversationJournal(tmp.dbPath);
      try {
        let currentScope = visible(pine, cedar, elm);
        let scopeReads = 0;
        let firstTurn: ScopedModelTurn | undefined;
        let resolvedTitles: string[] | undefined;
        let resolvedItems: ReadonlyArray<{ title: string; phase: string; blocker: string }> | undefined;
        let followReply: ScopedConversationReply | undefined;
        let followProof: ScopedDisclosure | undefined;
        let thirdTurn: ScopedModelTurn | undefined;

        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: [],
            requireResolvedSelection: true,
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals", "goal_status", "goal_detail"], readDetail: (_b, gid) => ({ status: "visible", goalId: gid, complete: true, facts: [] }) },
            authorize: () => true,
            readScope: () => {
              scopeReads++;
              return currentScope;
            },
            propose: (turn) => {
              const obs = turn.observations ?? [];
              if (turn.text === "seed") {
                if (obs.length === 0) return { kind: "read", capability: "list_goals" };
                const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
                const evidence = run.titles.map((t) => {
                  const item = l.items.find((i) => i.title === t)!;
                  return { goalRef: item.goalRef, observationRefs: [l.ref] };
                });
                return { kind: "synthesize", evidence };
              }
              if (turn.text === "follow") {
                if (obs.length === 0) {
                  firstTurn = turn;
                  return turn.hasSelectedGoals
                    ? { kind: "read", capability: "selected_goals" }
                    : { kind: "clarify" };
                }
                const sg = obs[0];
                if (sg.capability === "selected_goals" && sg.outcome === "found") {
                  resolvedTitles = sg.items.map((i) => i.title);
                  resolvedItems = sg.items.map((i) => ({ title: i.title, phase: i.phase, blocker: i.blocker }));
                  const cedarItem = sg.items.find((i) => i.title === "Cedar");
                  if (cedarItem) {
                    return {
                      kind: "synthesize",
                      evidence: [{ goalRef: cedarItem.goalRef, observationRefs: [sg.ref], classification: "needs_input" }],
                    };
                  }
                }
                return { kind: "clarify" };
              }
              thirdTurn = turn;
              return { kind: "clarify" };
            },
          });

        if (run.titles.length > 0) {
          expect(
            (await makeHost(journal).handle({ binding: b, messageId: "t1", text: "seed" }, { send: () => true })).status,
          ).toBe("delivered");
        }

        // Reopen journal across restart
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath);

        // Add unrelated visible goal Birch AND mutate Cedar to waiting_input/input
        currentScope = visible(pine, { ...cedar, phase: "waiting_input", blocker: "input" }, elm, birch);
        scopeReads = 0;

        const followRes = await makeHost(journal).handle(
          { binding: b, messageId: "t2", text: "follow" },
          {
            send: (actual, r, _s, p) => {
              followReply = r;
              followProof = p;
              if (r.code === "synthesis") {
                const liveSel = journal.readLiveSelectionState(actual);
                return matchesScopedDisclosure(p, actual, true, currentScope, undefined, undefined, undefined, {
                  synthesis: r.synthesis!,
                  selectionCheck: { nowMs: liveSel.nowMs, currentSelection: liveSel.retained },
                });
              }
              return matchesScopedDisclosure(p, actual, true, currentScope);
            },
          },
        );
        expect(followRes.status).toBe("delivered");

        if (run.name === "fresh") {
          expect(firstTurn).toMatchObject({ hasSelection: false, hasSelectedGoals: false, selectedGoalCount: 0, maxSelectedGoals: 10 });
          expect(scopeReads).toBe(0);
        } else if (run.name === "control-one") {
          expect(firstTurn).toMatchObject({ hasSelection: true, hasSelectedGoals: false, selectedGoalCount: 0, maxSelectedGoals: 10 });
          expect(scopeReads).toBe(0);
        } else {
          // Callback 1 sees zero goal data and keeps hasSelection: false
          expect(firstTurn).toMatchObject({ hasSelection: false, hasSelectedGoals: true, selectedGoalCount: 2, maxSelectedGoals: 10 });
          expect(firstTurn?.observations).toEqual([]);
          expect(resolvedTitles).toEqual(run.titles);
          expect(resolvedTitles).not.toContain("Birch");
          // Cedar reflects fresh mutated facts
          expect(resolvedItems?.find((i) => i.title === "Cedar")).toEqual({
            title: "Cedar",
            phase: "waiting_input",
            blocker: "input",
          });
          expect(followReply?.code).toBe("synthesis");
          expect(followProof?.kind).toBe("snapshot_synthesis");

          // Single-goal synthesis on Turn 2 promotes hasSelection: true, hasSelectedGoals: false
          expect((await makeHost(journal).handle({ binding: b, messageId: "t3", text: "after" }, { send: () => true })).status).toBe("delivered");
          expect(thirdTurn).toMatchObject({ hasSelection: true, hasSelectedGoals: false, selectedGoalCount: 0 });
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("blocks inferred single choice, same-title substitution, missing members, older-set revival, and oversized sets (#162)", async () => {
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };

    // 1. Ambiguous single-target { selected: true }, same-title substitution, and missing member
    {
      const tmp = createTempDbPath();
      const journal = new SqliteConversationJournal(tmp.dbPath);
      try {
        let scope = visible(pine, cedar, elm);
        const b = { actorId: "a:162-sub", conversationId: "r:162-sub" };
        let obsSeen: readonly ScopedReasoningObservation[] = [];
        let legacyOutcome: string | undefined;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals", "goal_status"], maxSelectedGoals: 2 },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            obsSeen = obs;
            if (turn.text === "seed-pair") {
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
              const p = l.items.find((i) => i.title === "Pine")!;
              const c = l.items.find((i) => i.title === "Cedar")!;
              return { kind: "synthesize", evidence: [{ goalRef: p.goalRef, observationRefs: [l.ref] }, { goalRef: c.goalRef, observationRefs: [l.ref] }] };
            }
            if (turn.text === "seed-oversized") {
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
              return { kind: "synthesize", evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })) };
            }
            if (turn.text === "try-single-reasoning") {
              return obs.length === 0 ? { kind: "read", capability: "goal_status", target: { selected: true } } : { kind: "clarify" };
            }
            if (turn.text === "try-single-legacy") {
              if (turn.outcomes.length === 0) return tool("status", { selected: true });
              legacyOutcome = turn.outcomes[0];
              return { kind: "clarify" };
            }
            if (turn.text === "read-group") {
              return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            }
            return { kind: "clarify" };
          },
        });
        expect((await host.handle({ binding: b, messageId: "s1", text: "seed-pair" }, { send: () => true })).status).toBe("delivered");

        // No inferred single choice via reasoning { selected: true } or legacy tool { selected: true }
        expect((await host.handle({ binding: b, messageId: "s2", text: "try-single-reasoning" }, { send: () => true })).status).toBe("delivered");
        expect(obsSeen[0]).toMatchObject({ capability: "goal_status", outcome: "not_found" });
        // Re-seed pair since clarify clears it
        expect((await host.handle({ binding: b, messageId: "s3", text: "seed-pair" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "s4", text: "try-single-legacy" }, { send: () => true })).status).toBe("delivered");
        expect(legacyOutcome).toBe("not_found");

        // Same-title substitution (new goal ID for "Cedar") -> not_found
        expect((await host.handle({ binding: b, messageId: "s5", text: "seed-pair" }, { send: () => true })).status).toBe("delivered");
        scope = visible(pine, { ...cedar, id: "cedar-2" }, elm);
        expect((await host.handle({ binding: b, messageId: "s6", text: "read-group" }, { send: () => true })).status).toBe("delivered");
        expect(obsSeen[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });

        // Missing/removed member -> suppresses entire group (not_found)
        scope = visible(pine, cedar, elm);
        expect((await host.handle({ binding: b, messageId: "s7", text: "seed-pair" }, { send: () => true })).status).toBe("delivered");
        scope = visible(pine, elm);
        expect((await host.handle({ binding: b, messageId: "s8", text: "read-group" }, { send: () => true })).status).toBe("delivered");
        expect(obsSeen[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });

        // Oversized synthesis (3 goals when maxSelectedGoals: 2) clears to []
        scope = visible(pine, cedar, elm);
        expect((await host.handle({ binding: b, messageId: "s9", text: "seed-pair" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "s10", text: "seed-oversized" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "s11", text: "read-group" }, { send: () => true })).status).toBe("delivered");
        expect(obsSeen[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 2. Reopening with smaller maxSelectedGoals suppresses oversized retained set without truncating
    {
      const tmp = createTempDbPath();
      let journal = new SqliteConversationJournal(tmp.dbPath);
      try {
        const scope = visible(pine, cedar, elm);
        const b = { actorId: "a:162-shrink", conversationId: "r:162-shrink" };
        const host3 = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"], maxSelectedGoals: 3 },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return { kind: "synthesize", evidence: l.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [l.ref] })) };
          },
        });
        expect((await host3.handle({ binding: b, messageId: "sk1", text: "seed3" }, { send: () => true })).status).toBe("delivered");
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath);
        let seenTurn: ScopedModelTurn | undefined;
        let seenObs: readonly ScopedReasoningObservation[] = [];
        const host2 = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"], maxSelectedGoals: 2 },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (!seenTurn) seenTurn = turn;
            seenObs = turn.observations ?? [];
            return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          },
        });
        expect((await host2.handle({ binding: b, messageId: "sk2", text: "follow" }, { send: () => true })).status).toBe("delivered");
        expect(seenTurn).toMatchObject({ hasSelection: false, hasSelectedGoals: false, selectedGoalCount: 0, maxSelectedGoals: 2 });
        expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 3. Mixed-TTL older set never resurrects when shorter-TTL newer pair or clarify expires
    for (const superseder of ["pair", "clarify"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 1_000_000;
      const scope = visible(pine, cedar, elm);
      const b = { actorId: "a:162-ttl", conversationId: `r:162-ttl-${superseder}` };
      const longJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      const shortJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
      try {
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: [],
            requireResolvedSelection: true,
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              const obs = turn.observations ?? [];
              if (turn.text === "seed-pc" || turn.text === "seed-ce") {
                if (obs.length === 0) return { kind: "read", capability: "list_goals" };
                const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
                const titles = turn.text === "seed-pc" ? ["Pine", "Cedar"] : ["Cedar", "Elm"];
                return {
                  kind: "synthesize",
                  evidence: titles.map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
                };
              }
              if (turn.text === "clarify") return { kind: "clarify" };
              return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });

        expect((await makeHost(longJournal).handle({ binding: b, messageId: "mt1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        expect(
          (await makeHost(shortJournal).handle({ binding: b, messageId: "mt2", text: superseder === "pair" ? "seed-ce" : "clarify" }, { send: () => true })).status,
        ).toBe("delivered");

        // Advance past 60s short TTL, still before 180s long TTL
        nowMs += 61_000;
        let seenTurn: ScopedModelTurn | undefined;
        let seenObs: readonly ScopedReasoningObservation[] = [];
        const checkHost = new ScopedConversationHost({
          journal: longJournal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (!seenTurn) seenTurn = turn;
            seenObs = turn.observations ?? [];
            return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          },
        });
        expect((await checkHost.handle({ binding: b, messageId: "mt3", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(seenTurn?.hasSelectedGoals).toBe(false);
        expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
      } finally {
        longJournal.close();
        shortJournal.close();
        tmp.cleanup();
      }
    }
  });

  it("handles uncertain, failed, out-of-order, duplicate, TTL, cross-scope, direct, revocation, drift, and budget cases (#162)", async () => {
    const tmp = createTempDbPath();
    let nowMs = 5_000_000;
    let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
    try {
      const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
      const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
      const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
      const baseScope = visible(pine, cedar, elm);

      const makeSeed = (titles: string[]) => (turn: ScopedModelTurn) => {
        const obs = turn.observations ?? [];
        if (obs.length === 0) return { kind: "read", capability: "list_goals" };
        const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
        return {
          kind: "synthesize",
          evidence: titles.map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
        };
      };

      // 1. General discussion (direct) and read_only perform 0 readScope calls and preserve retained group
      {
        const b = { actorId: "a:162-dir", conversationId: "r:162-dir" };
        let reads = 0;
        let lastTurn: ScopedModelTurn | undefined;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => {
            reads++;
            return baseScope;
          },
          propose: (turn) => {
            lastTurn = turn;
            if (turn.text === "seed") return makeSeed(["Pine", "Cedar"])(turn);
            if (turn.text === "direct") return { kind: "direct", text: "General concept." };
            if (turn.text === "refuse") return { kind: "read_only" };
            return { kind: "clarify" };
          },
        });
        expect((await host.handle({ binding: b, messageId: "d1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        reads = 0;
        expect((await host.handle({ binding: b, messageId: "d2", text: "direct" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "d3", text: "refuse" }, { send: () => true })).status).toBe("delivered");
        expect(reads).toBe(0);
        expect((await host.handle({ binding: b, messageId: "d4", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(lastTurn).toMatchObject({ hasSelection: false, hasSelectedGoals: true, selectedGoalCount: 2 });
      }

      // 2. Uncertain delivery and unresolved failures suppress prior retained group across restart
      for (const failure of ["uncertain", "model_error", "tool_error"] as const) {
        const b = { actorId: "a:162-fail", conversationId: `r:162-fail-${failure}` };
        let failScope = false;
        let seenAfter: ScopedModelTurn | undefined;
        const makeHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: [],
            requireResolvedSelection: true,
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => {
              if (failScope) throw new Error("read fail");
              return baseScope;
            },
            propose: (turn) => {
              if (turn.text === "seed") return makeSeed(["Pine", "Cedar"])(turn);
              if (turn.text === "bad-model") throw new Error("boom");
              if (turn.text === "bad-tool") return { kind: "read", capability: "list_goals" };
              if (turn.text === "unc") return makeSeed(["Cedar", "Elm"])(turn);
              seenAfter = turn;
              return { kind: "clarify" };
            },
          });
        expect((await makeHost(journal).handle({ binding: b, messageId: "f1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        if (failure === "uncertain") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "f2", text: "unc" }, { send: () => false })).status).toBe("uncertain");
        } else if (failure === "model_error") {
          expect((await makeHost(journal).handle({ binding: b, messageId: "f2", text: "bad-model" }, { send: () => true })).status).toBe("model_error");
        } else {
          failScope = true;
          expect((await makeHost(journal).handle({ binding: b, messageId: "f2", text: "bad-tool" }, { send: () => true })).status).toBe("tool_error");
          failScope = false;
        }
        journal.close();
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
        expect((await makeHost(journal).handle({ binding: b, messageId: "f3", text: "after" }, { send: () => true })).status).toBe("delivered");
        expect(seenAfter).toMatchObject({ hasSelection: false, hasSelectedGoals: false, selectedGoalCount: 0, selectionClarificationRequired: true });
      }

      // 3. Out-of-order delivery: Turn 1 pauses in send, Turn 2 finishes first, Turn 1 finishes late -> Turn 3 sees Turn 2's pair
      {
        const b = { actorId: "a:162-ooo", conversationId: "r:162-ooo" };
        let releaseFirst!: () => void;
        const firstGate = new Promise<void>((r) => { releaseFirst = r; });
        let firstPaused = false;
        let resolved: string[] = [];
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => baseScope,
          propose: (turn) => {
            if (turn.text === "pc") return makeSeed(["Pine", "Cedar"])(turn);
            if (turn.text === "ce") return makeSeed(["Cedar", "Elm"])(turn);
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
            const sg = obs[0];
            if (sg.capability === "selected_goals" && sg.outcome === "found") {
              resolved = sg.items.map((i) => i.title);
            }
            return { kind: "clarify" };
          },
        });
        const p1 = host.handle(
          { binding: b, messageId: "ooo1", text: "pc" },
          {
            send: async () => {
              firstPaused = true;
              await firstGate;
              return true;
            },
          },
        );
        while (!firstPaused) await new Promise((r) => setTimeout(r, 1));
        expect((await host.handle({ binding: b, messageId: "ooo2", text: "ce" }, { send: () => true })).status).toBe("delivered");
        releaseFirst();
        expect((await p1).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "ooo3", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(resolved).toEqual(["Cedar", "Elm"]);
      }

      // 4. Duplicate, conflict, cross-actor, cross-room, and TTL expiry
      {
        const b = { actorId: "a:162-iso", conversationId: "r:162-iso" };
        let seenTurn: ScopedModelTurn | undefined;
        let seenObs: readonly ScopedReasoningObservation[] = [];
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => baseScope,
          propose: (turn) => {
            if (turn.text === "seed") return makeSeed(["Pine", "Cedar"])(turn);
            if (!seenTurn) seenTurn = turn;
            seenObs = turn.observations ?? [];
            return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          },
        });
        expect((await host.handle({ binding: b, messageId: "iso1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        expect((await host.handle({ binding: b, messageId: "iso1", text: "seed" }, { send: () => true })).status).toBe("duplicate");
        expect((await host.handle({ binding: b, messageId: "iso1", text: "other" }, { send: () => true })).status).toBe("conflict");

        // Cross-actor and cross-room see nothing
        for (const other of [
          { actorId: "a:162-other", conversationId: "r:162-iso" },
          { actorId: "a:162-iso", conversationId: "r:162-other" },
        ]) {
          seenTurn = undefined;
          expect((await host.handle({ binding: other, messageId: "x1", text: "check" }, { send: () => true })).status).toBe("delivered");
          expect(seenTurn?.hasSelectedGoals).toBe(false);
          expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
        }

        // TTL expiry purges retained group
        nowMs += 61_000;
        seenTurn = undefined;
        expect((await host.handle({ binding: b, messageId: "exp1", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(seenTurn?.hasSelectedGoals).toBe(false);
        expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
      }

      // 5. Revocation, snapshot drift, budget enforcement, and composition with goal_facts_batch
      {
        const b = { actorId: "a:162-sec", conversationId: "r:162-sec" };
        let scope = baseScope;
        let auth = true;
        let sends = 0;
        let batchRes: ScopedReasoningObservation | undefined;
        let budgetAfterGroup: ScopedReasoningBudget | undefined;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          maxModelTurns: 4,
          reasoning: {
            enabled: true,
            capabilities: ["list_goals", "selected_goals", "goal_facts_batch"],
            allowedFactKeys: ["viewer_role"],
            maxReads: 2,
            exposeBudget: true,
            readDetail: (_b, gid) => ({ status: "visible", goalId: gid, complete: true, facts: [{ key: "viewer_role", value: "owner" }] }),
          },
          authorize: () => auth,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (turn.text === "seed") return makeSeed(["Pine", "Cedar"])(turn);
            if (turn.text === "revoke") {
              if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
              auth = false;
              return { kind: "clarify" };
            }
            if (turn.text === "drift") {
              if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
              scope = visible({ ...pine, phase: "completed" }, cedar, elm);
              return { kind: "clarify" };
            }
            if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
            if (obs.length === 1 && obs[0].capability === "selected_goals" && obs[0].outcome === "found") {
              budgetAfterGroup = turn.reasoningBudget;
              return {
                kind: "read",
                capability: "goal_facts_batch",
                goalRefs: obs[0].items.map((i) => i.goalRef),
                keys: ["viewer_role"],
              };
            }
            batchRes = obs[1];
            const sg = obs[0] as Extract<ScopedReasoningObservation, { capability: "selected_goals"; outcome: "found" }>;
            return {
              kind: "synthesize",
              evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref, obs[1].ref] })),
            };
          },
        });
        expect((await host.handle({ binding: b, messageId: "sc1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        expect(
          (await host.handle({ binding: b, messageId: "sc2", text: "compose" }, {
            send: (actual, r, _s, p) => {
              sends++;
              const liveSel = journal.readLiveSelectionState(actual);
              return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                synthesis: r.synthesis!,
                details: [
                  { status: "visible", goalId: "pine", complete: true, facts: [{ key: "viewer_role", value: "owner" }] },
                  { status: "visible", goalId: "cedar", complete: true, facts: [{ key: "viewer_role", value: "owner" }] },
                ],
                selectionCheck: { nowMs: liveSel.nowMs, currentSelection: liveSel.retained },
              });
            },
          })).status,
        ).toBe("delivered");
        expect(budgetAfterGroup).toMatchObject({ readsUsed: 1, remainingReads: 1, canRead: true });
        expect(batchRes).toMatchObject({ capability: "goal_facts_batch", requestedCount: 2, coveredCount: 2 });

        sends = 0;
        expect((await host.handle({ binding: b, messageId: "sc3", text: "revoke" }, { send: () => { sends++; return true; } })).status).toBe("denied");
        expect(sends).toBe(0);

        auth = true;
        expect((await host.handle({ binding: b, messageId: "sc4", text: "drift" }, { send: () => { sends++; return true; } })).status).toBe("stale");
        expect(sends).toBe(0);

        // Budget exhaustion stops before readScope
        let budgetReads = 0;
        const singleBudgetHost = new ScopedConversationHost({
          journal,
          allowedTools: [],
          maxModelTurns: 1,
          reasoning: { enabled: true, capabilities: ["selected_goals"], maxReads: 1, exposeBudget: true },
          authorize: () => true,
          readScope: () => {
            budgetReads++;
            return baseScope;
          },
          propose: () => ({ kind: "read", capability: "selected_goals" }),
        });
        expect(
          (await singleBudgetHost.handle({ binding: b, messageId: "sc5", text: "go" }, { send: () => true })).status,
        ).toBe("budget");
        expect(budgetReads).toBe(0);
      }
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces safe-by-construction fencing, mixed-TTL opt-out safety, monotonic expiry, overlap order, and disclosure proof binding (#162)", async () => {
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
    const scope = visible(pine, cedar, elm);

    const seedFromList = (titles: string[]) => (turn: ScopedModelTurn) => {
      const obs = turn.observations ?? [];
      if (obs.length === 0) return { kind: "read" as const, capability: "list_goals" as const };
      const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
      return {
        kind: "synthesize" as const,
        evidence: titles.map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
      };
    };

    const verifyWithJournal = (
      j: SqliteConversationJournal,
      actual: ConversationBinding,
      reply: ScopedConversationReply,
      proof: ScopedDisclosure,
      currentScope: ConversationScope = scope,
    ): boolean => {
      if (proof.kind === "snapshot_synthesis") {
        const hasSel = Object.hasOwn(proof, "selectedGoalsSource");
        const liveSel = hasSel ? j.readLiveSelectionState(actual) : undefined;
        return matchesScopedDisclosure(proof, actual, true, currentScope, undefined, undefined, undefined, {
          synthesis: reply.synthesis!,
          ...(liveSel ? { selectionCheck: { nowMs: liveSel.nowMs, currentSelection: liveSel.retained } } : {}),
        });
      }
      return matchesScopedDisclosure(proof, actual, true, currentScope, reply.facts);
    };

    // Case 1: Documented option shape (requireResolvedSelection omitted) MUST enforce fencing
    {
      const tmp = createTempDbPath();
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
      try {
        const b = { actorId: "a:162-r1", conversationId: "r:162-r1" };
        let followTurn: ScopedModelTurn | undefined;
        let followReply: ScopedConversationReply | undefined;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (turn.text === "seed-pc") return seedFromList(["Pine", "Cedar"])(turn);
            if (turn.text === "unc-ce") return seedFromList(["Cedar", "Elm"])(turn);
            const obs = turn.observations ?? [];
            if (obs.length === 0) {
              followTurn = turn;
              return { kind: "read", capability: "selected_goals" };
            }
            const sg = obs[0];
            if (sg.capability === "selected_goals" && sg.outcome === "found") {
              return {
                kind: "synthesize",
                evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })),
              };
            }
            return { kind: "clarify" };
          },
        });

        expect(
          (await host.handle({ binding: b, messageId: "c1-1", text: "seed-pc" }, {
            send: (actual, r, _s, p) => verifyWithJournal(journal, actual, r, p),
          })).status,
        ).toBe("delivered");
        expect(
          (await host.handle({ binding: b, messageId: "c1-2", text: "unc-ce" }, { send: () => false })).status,
        ).toBe("uncertain");
        expect(
          (await host.handle({ binding: b, messageId: "c1-3", text: "follow" }, {
            send: (actual, r, _s, p) => {
              followReply = r;
              return verifyWithJournal(journal, actual, r, p);
            },
          })).status,
        ).toBe("delivered");
        expect(followTurn).toMatchObject({
          hasSelection: false,
          hasSelectedGoals: false,
          selectedGoalCount: 0,
          selectionClarificationRequired: true,
        });
        expect(followReply?.code).toBe("clarify");
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // Case 2: Mixed-TTL superseding without explicit requireResolvedSelection + shared-journal opt-out transitions
    for (const mode of ["confirmed_pair", "uncertain_pair", "opt_out_single_then_group", "opt_out_group_then_single"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 2_000_000;
      const longJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      const shortJournal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-r2", conversationId: `r:162-r2-${mode}` };
        const makeGroupHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.text === "seed-pc") return seedFromList(["Pine", "Cedar"])(turn);
              if (turn.text === "seed-ce") return seedFromList(["Cedar", "Elm"])(turn);
              const obs = turn.observations ?? [];
              return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });
        const makeOptOutHost = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              if (turn.text === "single-pine") return tool("status", { title: "Pine" });
              if (turn.text === "single-elm") return tool("status", { title: "Elm" });
              if (turn.text === "clarify") return { kind: "clarify" };
              return tool("status", { selected: true });
            },
          });

        if (mode === "confirmed_pair" || mode === "uncertain_pair") {
          expect(
            (await makeGroupHost(longJournal).handle({ binding: b, messageId: "m1", text: "seed-pc" }, {
              send: (actual, r, _s, p) => verifyWithJournal(longJournal, actual, r, p),
            })).status,
          ).toBe("delivered");
          expect(
            (await makeGroupHost(shortJournal).handle({ binding: b, messageId: "m2", text: "seed-ce" }, {
              send: mode === "confirmed_pair" ? (actual, r, _s, p) => verifyWithJournal(shortJournal, actual, r, p) : () => false,
            })).status,
          ).toBe(mode === "confirmed_pair" ? "delivered" : "uncertain");

          nowMs += 61_000;
          let seenTurn: ScopedModelTurn | undefined;
          let seenObs: readonly ScopedReasoningObservation[] = [];
          const checkHost = new ScopedConversationHost({
            journal: longJournal,
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (!seenTurn) seenTurn = turn;
              seenObs = turn.observations ?? [];
              return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });
          expect((await checkHost.handle({ binding: b, messageId: "m3", text: "follow" }, { send: () => true })).status).toBe("delivered");
          expect(seenTurn?.hasSelectedGoals).toBe(false);
          expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
        } else if (mode === "opt_out_single_then_group") {
          expect((await makeOptOutHost(longJournal).handle({ binding: b, messageId: "m1", text: "single-pine" }, { send: () => true })).status).toBe("delivered");
          expect((await makeGroupHost(shortJournal).handle({ binding: b, messageId: "m2", text: "seed-ce" }, { send: () => true })).status).toBe("delivered");
          nowMs += 61_000;
          let optOutReply: ScopedConversationReply | undefined;
          expect(
            (await makeOptOutHost(longJournal).handle({ binding: b, messageId: "m3", text: "follow" }, {
              send: (_a, r) => {
                optOutReply = r;
                return true;
              },
            })).status,
          ).toBe("delivered");
          expect(optOutReply?.text).not.toContain("Pine");
          expect(optOutReply?.text).toContain("couldn't identify");
        } else {
          expect((await makeGroupHost(longJournal).handle({ binding: b, messageId: "m1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
          expect((await makeOptOutHost(shortJournal).handle({ binding: b, messageId: "m2", text: "clarify" }, { send: () => true })).status).toBe("delivered");
          nowMs += 61_000;
          let seenTurn: ScopedModelTurn | undefined;
          let seenObs: readonly ScopedReasoningObservation[] = [];
          const checkHost = new ScopedConversationHost({
            journal: longJournal,
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (!seenTurn) seenTurn = turn;
              seenObs = turn.observations ?? [];
              return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });
          expect((await checkHost.handle({ binding: b, messageId: "m3", text: "follow" }, { send: () => true })).status).toBe("delivered");
          expect(seenTurn?.hasSelectedGoals).toBe(false);
          expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
        }
      } finally {
        longJournal.close();
        shortJournal.close();
        tmp.cleanup();
      }
    }

    // Case 3: Claim at 59s on 60s TTL, first propose() advances clock +2s before selected_goals read -> stale, 0 readScope, rollback-safe
    {
      const tmp = createTempDbPath();
      let nowMs = 3_000_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-r3", conversationId: "r:162-r3" };
        let reads = 0;
        let sends = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => {
            reads++;
            return scope;
          },
          propose: (turn) => {
            if (turn.text === "seed") return seedFromList(["Pine", "Cedar"])(turn);
            if (turn.text === "expire-before-read") {
              nowMs += 2_000;
              return { kind: "read", capability: "selected_goals" };
            }
            const obs = turn.observations ?? [];
            return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          },
        });
        expect((await host.handle({ binding: b, messageId: "e1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        nowMs += 59_000;
        reads = 0;
        sends = 0;
        expect(
          (await host.handle({ binding: b, messageId: "e2", text: "expire-before-read" }, {
            send: () => {
              sends++;
              return true;
            },
          })).status,
        ).toBe("stale");
        expect(reads).toBe(0);
        expect(sends).toBe(0);

        // Wall-clock rollback cannot resurrect observed expiry
        nowMs -= 30_000;
        let afterRollbackTurn: ScopedModelTurn | undefined;
        const rollbackHost = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            afterRollbackTurn = turn;
            return { kind: "clarify" };
          },
        });
        expect((await rollbackHost.handle({ binding: b, messageId: "e3", text: "after" }, { send: () => true })).status).toBe("delivered");
        expect(afterRollbackTurn?.hasSelectedGoals).toBe(false);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // Case 4: Expiry inside observation-bearing callback / ready / send, overlapping turns, delayed ACKs, and disclosure tamper matrix
    for (const expireAt of ["callback", "ready", "send"] as const) {
      const tmp = createTempDbPath();
      let nowMs = 4_000_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-r4-exp", conversationId: `r:162-r4-${expireAt}` };
        let sends = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          requireResolvedSelection: true,
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (turn.text === "seed") return seedFromList(["Pine", "Cedar"])(turn);
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
            const sg = obs[0] as Extract<ScopedReasoningObservation, { capability: "selected_goals"; outcome: "found" }>;
            if (expireAt === "callback") nowMs += 2_000;
            return {
              kind: "synthesize",
              evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })),
            };
          },
        });
        expect((await host.handle({ binding: b, messageId: "x1", text: "seed" }, { send: () => true })).status).toBe("delivered");
        nowMs += 59_000;
        const res = await host.handle(
          { binding: b, messageId: "x2", text: "follow" },
          {
            ready: () => {
              if (expireAt === "ready") nowMs += 2_000;
              return true;
            },
            send: (actual, r, _s, p) => {
              sends++;
              if (expireAt === "send") {
                nowMs += 2_000;
                const ok = verifyWithJournal(journal, actual, r, p);
                expect(ok).toBe(false);
                return ok;
              }
              return verifyWithJournal(journal, actual, r, p);
            },
          },
        );
        if (expireAt === "send") {
          expect(res.status).toBe("uncertain");
          expect(sends).toBe(1);
        } else {
          expect(res.status).toBe("stale");
          expect(sends).toBe(0);
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // Overlapping superseding turn, delayed older ACK, pending earlier claim, and full tamper matrix
    {
      const tmp = createTempDbPath();
      const nowMs = 4_500_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-r4-ov", conversationId: "r:162-r4-ov" };
        let capturedProof: Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }> | undefined;
        let capturedReply: ScopedConversationReply | undefined;
        let pauseFollow!: () => void;
        let resumeFollow!: () => void;
        const followPaused = new Promise<void>((r) => { pauseFollow = r; });
        const followGate = new Promise<void>((r) => { resumeFollow = r; });
        let pausedOnce = false;

        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: async (turn) => {
            if (turn.text === "seed-pc") return seedFromList(["Pine", "Cedar"])(turn);
            if (turn.text === "seed-ce") return seedFromList(["Cedar", "Elm"])(turn);
            if (turn.text === "seed-cp") return seedFromList(["Cedar", "Pine"])(turn);
            if (turn.text === "pause-in-obs") {
              const obs = turn.observations ?? [];
              if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
              if (!pausedOnce) {
                pausedOnce = true;
                pauseFollow();
                await followGate;
              }
              const sg = obs[0] as Extract<ScopedReasoningObservation, { capability: "selected_goals"; outcome: "found" }>;
              return { kind: "synthesize", evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })) };
            }
            const obs = turn.observations ?? [];
            if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
            const sg = obs[0] as Extract<ScopedReasoningObservation, { capability: "selected_goals"; outcome: "found" }>;
            return { kind: "synthesize", evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })) };
          },
        });

        // 1. Overlapping newer [Cedar, Elm] supersedes in-flight [Pine, Cedar] -> fails closed as stale (never substitutes)
        expect((await host.handle({ binding: b, messageId: "ov1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        let ovSends = 0;
        const pausedTurn = host.handle(
          { binding: b, messageId: "ov2", text: "pause-in-obs" },
          { send: () => { ovSends++; return true; } },
        );
        await followPaused;
        expect((await host.handle({ binding: b, messageId: "ov3", text: "seed-ce" }, { send: () => true })).status).toBe("delivered");
        resumeFollow();
        expect((await pausedTurn).status).toBe("stale");
        expect(ovSends).toBe(0);

        // 2. Delayed older ACK (seq 1) does not disrupt newer seq 2, and pending earlier claim suppresses later turn
        const bAck = { actorId: "a:162-ack", conversationId: "r:162-ack" };
        let releaseSlow!: () => void;
        let slowEntered!: () => void;
        const slowStarted = new Promise<void>((r) => { slowEntered = r; });
        const slowGate = new Promise<void>((r) => { releaseSlow = r; });
        const slowTurn = host.handle(
          { binding: bAck, messageId: "ak1", text: "seed-pc" },
          {
            send: async () => {
              slowEntered();
              await slowGate;
              return true;
            },
          },
        );
        await slowStarted;
        expect((await host.handle({ binding: bAck, messageId: "ak2", text: "seed-ce" }, { send: () => true })).status).toBe("delivered");
        // Pause ak3 inside send() while bound to ak2 ([Cedar, Elm]), release older ak1's delayed ACK,
        // then verify ak3's proof against ak2 is STILL valid and ak4 still sees [Cedar, Elm].
        let ackCheckReply: ScopedConversationReply | undefined;
        let ackCheckProof: ScopedDisclosure | undefined;
        let ack3Entered!: () => void;
        let releaseAck3!: () => void;
        const ack3Started = new Promise<void>((r) => { ack3Entered = r; });
        const ack3Gate = new Promise<void>((r) => { releaseAck3 = r; });
        const beforeLateAck = host.handle(
          { binding: bAck, messageId: "ak3", text: "follow" },
          {
            send: async (actual, r, _s, p) => {
              ackCheckReply = r;
              ackCheckProof = p;
              expect(verifyWithJournal(journal, actual, r, p)).toBe(true);
              ack3Entered();
              await ack3Gate;
              return verifyWithJournal(journal, actual, r, p);
            },
          },
        );
        await ack3Started;
        // Late ACK of older ak1 MUST NOT invalidate newer ak2's proof while ak3 is in flight
        releaseSlow();
        expect((await slowTurn).status).toBe("delivered");
        expect(verifyWithJournal(journal, bAck, ackCheckReply!, ackCheckProof!)).toBe(true);
        releaseAck3();
        expect((await beforeLateAck).status).toBe("delivered");
        expect(ackCheckReply?.text).toContain("Cedar");
        expect(ackCheckReply?.text).toContain("Elm");

        let afterLateAckReply: ScopedConversationReply | undefined;
        expect(
          (await host.handle({ binding: bAck, messageId: "ak4", text: "follow" }, {
            send: (actual, r, _s, p) => {
              afterLateAckReply = r;
              return verifyWithJournal(journal, actual, r, p);
            },
          })).status,
        ).toBe("delivered");
        expect(afterLateAckReply?.text).toContain("Cedar");
        expect(afterLateAckReply?.text).toContain("Elm");
        expect(afterLateAckReply?.text).not.toContain("Pine");

        // 3. Disclosure proof tamper & incompatibility matrix
        const bTamper = { actorId: "a:162-tp", conversationId: "r:162-tp" };
        expect((await host.handle({ binding: bTamper, messageId: "tp1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        let liveGood!: ReturnType<SqliteConversationJournal["readLiveSelectionState"]>;
        expect(
          (await host.handle({ binding: bTamper, messageId: "tp2", text: "follow" }, {
            send: (actual, r, _s, p) => {
              capturedProof = p as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
              capturedReply = r;
              // Capture the live selection state BEFORE tp2 completes and advances the latest sequence.
              liveGood = journal.readLiveSelectionState(actual);
              return verifyWithJournal(journal, actual, r, p);
            },
          })).status,
        ).toBe("delivered");
        expect(capturedProof?.selectedGoalsSource).toBeDefined();
        expect(capturedReply?.synthesis?.selectedGoalsDependency).toEqual(capturedProof?.selectedGoalsSource);

        const goodCheck = { nowMs: liveGood.nowMs, currentSelection: liveGood.retained };
        const syn = capturedReply!.synthesis!;
        const prf = capturedProof!;
        expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn, selectionCheck: goodCheck })).toBe(true);
        // After tp2 itself finishes committing a newer reply sequence, tp2's old proof no longer matches live state
        const liveAfterTp2 = journal.readLiveSelectionState(bTamper);
        expect(liveAfterTp2.retained?.sequence).toBeGreaterThan(liveGood.retained!.sequence);
        expect(
          matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, {
            synthesis: syn,
            selectionCheck: { nowMs: liveAfterTp2.nowMs, currentSelection: liveAfterTp2.retained },
          }),
        ).toBe(false);
        // Omitted selectionCheck
        expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn })).toBe(false);
        // null currentSelection
        expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn, selectionCheck: { nowMs: liveGood.nowMs, currentSelection: null } })).toBe(false);
        // Exact boundary nowMs === expiresAt
        expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn, selectionCheck: { nowMs: prf.selectedGoalsSource!.expiresAt, currentSelection: liveGood.retained } })).toBe(false);
        // Stripped proof.selectedGoalsSource
        const { selectedGoalsSource: _s1, ...proofWithoutSel } = prf;
        expect(matchesScopedDisclosure(proofWithoutSel, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn, selectionCheck: goodCheck })).toBe(false);
        expect(matchesScopedDisclosure(proofWithoutSel, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn })).toBe(false);
        // Stripped synthesis.selectedGoalsDependency
        const { selectedGoalsDependency: _d1, ...synWithoutSel } = syn;
        expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: synWithoutSel, selectionCheck: goodCheck })).toBe(false);
        // Stripped BOTH (broken synthesisHash)
        expect(matchesScopedDisclosure(proofWithoutSel, bTamper, true, scope, undefined, undefined, undefined, { synthesis: synWithoutSel })).toBe(false);
        // Tampered sequence / expiresAt / groupHash
        for (const bad of [
          { ...prf.selectedGoalsSource!, sequence: prf.selectedGoalsSource!.sequence + 1 },
          { ...prf.selectedGoalsSource!, expiresAt: prf.selectedGoalsSource!.expiresAt + 1 },
          { ...prf.selectedGoalsSource!, groupHash: "0".repeat(64) },
        ]) {
          expect(matchesScopedDisclosure({ ...prf, selectedGoalsSource: bad }, bTamper, true, scope, undefined, undefined, undefined, { synthesis: syn, selectionCheck: goodCheck })).toBe(false);
          expect(matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, { synthesis: { ...syn, selectedGoalsDependency: bad }, selectionCheck: goodCheck })).toBe(false);
        }

        // Non-selected_goals proof rejects unexpected selectionCheck
        let listOnlyProof: ScopedDisclosure | undefined;
        let listOnlyReply: ScopedConversationReply | undefined;
        expect(
          (await host.handle({ binding: bTamper, messageId: "tp-list", text: "seed-pc" }, {
            send: (_a, r, _s, p) => {
              listOnlyReply = r;
              listOnlyProof = p;
              return true;
            },
          })).status,
        ).toBe("delivered");
        expect(
          matchesScopedDisclosure(listOnlyProof!, bTamper, true, scope, undefined, undefined, undefined, {
            synthesis: listOnlyReply!.synthesis!,
            selectionCheck: goodCheck,
          }),
        ).toBe(false);

        // Re-seeding identical [Pine, Cedar] OR reversed [Cedar, Pine] invalidates original proof
        const liveReseedSame = journal.readLiveSelectionState(bTamper);
        expect(
          matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, {
            synthesis: syn,
            selectionCheck: { nowMs: liveReseedSame.nowMs, currentSelection: liveReseedSame.retained },
          }),
        ).toBe(false);
        expect((await host.handle({ binding: bTamper, messageId: "tp-rev", text: "seed-cp" }, { send: () => true })).status).toBe("delivered");
        const liveReseedRev = journal.readLiveSelectionState(bTamper);
        expect(
          matchesScopedDisclosure(prf, bTamper, true, scope, undefined, undefined, undefined, {
            synthesis: syn,
            selectionCheck: { nowMs: liveReseedRev.nowMs, currentSelection: liveReseedRev.retained },
          }),
        ).toBe(false);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("preserves backward compatibility across candidate -> older binary -> candidate transitions without restoring stale pairs (#162)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
    const scope = visible(pine, cedar, elm);

    const makeCandidateHost = (j: SqliteConversationJournal) =>
      new ScopedConversationHost({
        journal: j,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (turn.text === "seed-elm") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return { kind: "synthesize", evidence: [{ goalRef: l.items.find((i) => i.title === "Elm")!.goalRef, observationRefs: [l.ref] }] };
          }
          if (turn.text === "seed-pc") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return {
              kind: "synthesize",
              evidence: ["Pine", "Cedar"].map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
            };
          }
          if (turn.text === "follow") {
            return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          }
          return { kind: "clarify" };
        },
      });

    // Simulate older released binaries (alpha.45-alpha.53): strictly reads legacy `selection`
    // (never `selectedGoals`), omits `allowMultiGoalSelection`, and rejects `selection.length > 1`.
    const makeOldBinaryHost = (
      j: SqliteConversationJournal,
      opts: { withResolve: boolean },
      onTurn?: (t: ScopedModelTurn) => void,
    ) => {
      const legacyAdapter: ScopedConversationJournal = {
        claimWithSelection(s, k, f, o) {
          const c = j.claimWithSelection(s, k, f, {
            ...(o?.trackTopic ? { trackTopic: true } : {}),
            ...(o?.requireResolvedSelection ? { requireResolvedSelection: true } : {}),
          });
          if (c.status !== "claimed") return c;
          return Object.freeze({
            status: "claimed" as const,
            sequence: c.sequence,
            selection: c.selection,
            ...(c.selectionClarificationRequired ? { selectionClarificationRequired: true } : {}),
          });
        },
        remember: (s, seq, ids) => j.remember(s, seq, ids),
        ...(opts.withResolve ? { resolveClaim: (s: string, seq: number) => j.resolveClaim(s, seq) } : {}),
      };
      return new ScopedConversationHost({
        journal: legacyAdapter,
        allowedTools: ["status"],
        ...(opts.withResolve ? { requireResolvedSelection: true } : {}),
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          onTurn?.(turn);
          if (turn.outcomes.length) return { kind: "finish" };
          if (turn.text === "single-elm") return tool("status", { title: "Elm" });
          if (turn.text === "clarify") return { kind: "clarify" };
          if (turn.text === "try-selected") return tool("status", { selected: true });
          return { kind: "direct", text: "General explanation from older binary." };
        },
      });
    };

    const scenarios = [
      "alpha53_direct_preserves",
      "alpha48_direct_suppresses",
      "alpha53_uncertain_suppresses",
      "alpha53_clarify_supersedes",
      "alpha53_single_supersedes",
    ] as const;

    for (const scenario of scenarios) {
      const tmp = createTempDbPath();
      let nowMs = 6_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-compat", conversationId: `r:162-compat-${scenario}` };
        const cand = makeCandidateHost(journal);
        // 1. Seed single [Elm], then confirm pair [Pine, Cedar] on candidate
        expect((await cand.handle({ binding: b, messageId: "cm-1", text: "seed-elm" }, { send: () => true })).status).toBe("delivered");
        expect((await cand.handle({ binding: b, messageId: "cm-2", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");

        // Verify legacy SQLite table only ever stores 0 or 1 hash, pair lives in conversation_selected_groups, and quick_check is ok
        const inspect = new Sqlite(tmp.dbPath, { readonly: true });
        try {
          const replies = inspect.prepare("SELECT sequence, ids FROM conversation_replies ORDER BY sequence ASC").all() as Array<{ sequence: number; ids: string }>;
          expect(replies).toHaveLength(2);
          for (const r of replies) {
            expect((JSON.parse(r.ids) as string[]).length).toBeLessThanOrEqual(1);
          }
          expect(JSON.parse(replies[1].ids)).toEqual([]);
          const groups = inspect.prepare("SELECT sequence, ids FROM conversation_selected_groups ORDER BY sequence ASC").all() as Array<{ sequence: number; ids: string }>;
          expect(groups).toHaveLength(1);
          expect(groups[0].sequence).toBe(replies[1].sequence);
          expect((JSON.parse(groups[0].ids) as string[])).toHaveLength(2);
          expect((inspect.prepare("PRAGMA quick_check").get() as { quick_check: string }).quick_check).toBe("ok");
        } finally {
          inspect.close();
        }
        journal.close();

        // 2. Reopen same DB in simulated older binary (shorter TTL for clarify/single superseding check)
        nowMs += 1_000;
        const oldTtl = scenario === "alpha53_clarify_supersedes" || scenario === "alpha53_single_supersedes" ? 60_000 : 180_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: oldTtl, now: () => nowMs });
        const oldTurns: ScopedModelTurn[] = [];
        const oldHost = makeOldBinaryHost(
          journal,
          { withResolve: scenario !== "alpha48_direct_suppresses" },
          (t) => oldTurns.push(t),
        );

        // Two direct turns must both deliver cleanly on older binaries
        expect((await oldHost.handle({ binding: b, messageId: "old-d1", text: "hi 1" }, { send: () => true })).status).toBe("delivered");
        expect((await oldHost.handle({ binding: b, messageId: "old-d2", text: "hi 2" }, { send: () => true })).status).toBe("delivered");
        expect(oldTurns[0].hasSelection).toBe(false);
        expect(oldTurns[1].hasSelection).toBe(false);

        // Deduplication and conflict detection against earlier candidate message IDs remain intact
        expect((await oldHost.handle({ binding: b, messageId: "cm-2", text: "seed-pc" }, { send: () => true })).status).toBe("duplicate");
        expect((await oldHost.handle({ binding: b, messageId: "cm-2", text: "tampered" }, { send: () => true })).status).toBe("conflict");

        // Implicit { selected: true } on older binary must NOT fall back to older single [Elm]
        if (scenario === "alpha53_direct_preserves") {
          let oldReply: ScopedConversationReply | undefined;
          expect(
            (await oldHost.handle({ binding: b, messageId: "old-sel", text: "try-selected" }, {
              send: (_a, r) => {
                oldReply = r;
                return true;
              },
            })).status,
          ).toBe("delivered");
          expect(oldReply?.text).not.toContain("Elm");
        } else if (scenario === "alpha53_uncertain_suppresses") {
          expect((await oldHost.handle({ binding: b, messageId: "old-u", text: "single-elm" }, { send: () => false })).status).toBe("uncertain");
        } else if (scenario === "alpha53_clarify_supersedes") {
          expect((await oldHost.handle({ binding: b, messageId: "old-c", text: "clarify" }, { send: () => true })).status).toBe("delivered");
          nowMs += 61_000;
        } else if (scenario === "alpha53_single_supersedes") {
          expect((await oldHost.handle({ binding: b, messageId: "old-s", text: "single-elm" }, { send: () => true })).status).toBe("delivered");
          nowMs += 61_000;
        }
        journal.close();

        // 3. Reopen same DB in candidate
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
        let candTurn: ScopedModelTurn | undefined;
        let candObs: readonly ScopedReasoningObservation[] = [];
        const candReturn = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            if (!candTurn) candTurn = turn;
            candObs = turn.observations ?? [];
            return candObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
          },
        });
        expect((await candReturn.handle({ binding: b, messageId: "cand-after", text: "follow" }, { send: () => true })).status).toBe("delivered");
        expect(candTurn?.hasSelectedGoals).toBe(false);
        expect(candObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
        if (scenario === "alpha48_direct_suppresses" || scenario === "alpha53_uncertain_suppresses") {
          expect(candTurn?.selectionClarificationRequired).toBe(true);
        }

        const endCheck = new Sqlite(tmp.dbPath, { readonly: true });
        try {
          expect((endCheck.prepare("PRAGMA quick_check").get() as { quick_check: string }).quick_check).toBe("ok");
        } finally {
          endCheck.close();
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // Separate clean round-trip: candidate pair -> alpha.53 two clean direct turns -> candidate STILL resolves exact [Pine, Cedar]
    {
      const tmp = createTempDbPath();
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
      try {
        const b = { actorId: "a:162-rt", conversationId: "r:162-rt" };
        expect((await makeCandidateHost(journal).handle({ binding: b, messageId: "rt-1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
        const old53 = makeOldBinaryHost(journal, { withResolve: true });
        expect((await old53.handle({ binding: b, messageId: "rt-d1", text: "direct 1" }, { send: () => true })).status).toBe("delivered");
        expect((await old53.handle({ binding: b, messageId: "rt-d2", text: "direct 2" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
        let seenTurn: ScopedModelTurn | undefined;
        let seenTitles: string[] = [];
        const candAfter = new ScopedConversationHost({
          journal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (obs.length === 0) {
              seenTurn = turn;
              return { kind: "read", capability: "selected_goals" };
            }
            const sg = obs[0];
            if (sg.capability === "selected_goals" && sg.outcome === "found") {
              seenTitles = sg.items.map((i) => i.title);
            }
            return { kind: "clarify" };
          },
        });
        expect((await candAfter.handle({ binding: b, messageId: "rt-3", text: "follow" }, { send: () => true })).status).toBe("delivered");
        expect(seenTurn).toMatchObject({ hasSelection: false, hasSelectedGoals: true, selectedGoalCount: 2 });
        expect(seenTitles).toEqual(["Pine", "Cedar"]);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("handles all 6 actual old-writer/old-GC scenarios, reverse-direction default tombstone, reciprocal v1/v2 proofs, and mutable claim wrappers (#162)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
    const scope = visible(pine, cedar, elm);

    const makeCandidateHost = (j: SqliteConversationJournal) =>
      new ScopedConversationHost({
        journal: j,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (turn.text === "seed-pc") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return {
              kind: "synthesize",
              evidence: ["Pine", "Cedar"].map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
            };
          }
          if (turn.text === "seed-elm") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return { kind: "synthesize", evidence: [{ goalRef: l.items.find((i) => i.title === "Elm")!.goalRef, observationRefs: [l.ref] }] };
          }
          if (turn.text === "follow") {
            if (obs.length === 0) return { kind: "read", capability: "selected_goals" };
            const sg = obs[0];
            if (sg.capability === "selected_goals" && sg.outcome === "found") {
              return { kind: "synthesize", evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })) };
            }
            return { kind: "clarify" };
          }
          return { kind: "clarify" };
        },
      });

    // Helper executing exact verbatim legacy SQL (no candidate journal wrapper in the middle)
    const runOldWriterClaim = (db: Database.Database, scopeKey: string, key: string, fp: string, nowMs: number, ttlMs: number, version: "alpha45" | "alpha48" | "alpha53") => {
      return db.transaction(() => {
        db.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(nowMs);
        db.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(nowMs);
        const existing = db.prepare("SELECT fingerprint FROM conversation_claims WHERE message_key = ?").get(key) as { fingerprint: string } | undefined;
        if (existing) return { status: existing.fingerprint === fp ? "duplicate" : "conflict" as const };
        const info = version === "alpha45"
          ? db.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at) VALUES(?,?,?,?)").run(scopeKey, key, fp, nowMs + ttlMs)
          : db.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at,claimed_at,claim_turn,resolved) VALUES(?,?,?,?,?,0,0)").run(scopeKey, key, fp, nowMs + ttlMs, nowMs);
        return { status: "claimed" as const, sequence: Number(info.lastInsertRowid) };
      }).immediate();
    };
    const runOldWriterRemember = (db: Database.Database, scopeKey: string, seq: number, ids: string[], nowMs: number, version: "alpha45" | "alpha48" | "alpha53") => {
      db.prepare(`
        INSERT OR IGNORE INTO conversation_replies(reply_key,scope,sequence,expires_at,ids)
          SELECT message_key,scope,sequence,expires_at,? FROM conversation_claims WHERE scope = ? AND sequence = ? AND expires_at > ?
      `).run(JSON.stringify(ids), scopeKey, seq, nowMs);
      if (version === "alpha53") {
        db.prepare("UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?").run(scopeKey, seq, nowMs);
      }
    };

    // 1. All 6 actual old-writer / old-GC scenarios ({alpha45, alpha48, alpha53} x {confirmed_clarify, uncertain_clarify})
    for (const version of ["alpha45", "alpha48", "alpha53"] as const) {
      for (const outcome of ["confirmed_clarify", "uncertain_clarify"] as const) {
        const tmp = createTempDbPath();
        let nowMs = 7_000_000;
        let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
        try {
          const b = { actorId: "a:162-oldgc", conversationId: `r:${version}-${outcome}` };
          const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
          const seedKey = conversationDigest(["axon.scoped-conversation.reply.v1", scopeKey, "seed-pc"]);
          const seedFp = conversationDigest(["seed-pc"]);
          expect((await makeCandidateHost(journal).handle({ binding: b, messageId: "seed-pc", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
          journal.close();

          // Open raw DB directly (simulating actual old binary alpha.45 / .48 / .53)
          const oldDb = new Sqlite(tmp.dbPath);
          try {
            nowMs += 1_000;
            const c = runOldWriterClaim(oldDb, scopeKey, "b".repeat(64), "f".repeat(64), nowMs, 60_000, version);
            expect(c.status).toBe("claimed");
            if (c.status === "claimed" && outcome === "confirmed_clarify") {
              runOldWriterRemember(oldDb, scopeKey, c.sequence, [], nowMs, version);
            }
            // Advance 61s and repeat the exact still-live seed ID/text via old binary -> triggers old GC (duplicate, no new claim!)
            nowMs += 61_000;
            const dup = runOldWriterClaim(oldDb, scopeKey, seedKey, seedFp, nowMs, 60_000, version);
            expect(dup.status).toBe("duplicate");
            expect((oldDb.prepare("PRAGMA quick_check").get() as { quick_check: string }).quick_check).toBe("ok");
          } finally {
            oldDb.close();
          }

          // Reopen candidate -> MUST NOT resurrect Pine/Cedar in ANY of the 6 cases!
          journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
          expect(journal.readLiveSelectionState(b).retained).toBeNull();
          let seenTurn: ScopedModelTurn | undefined;
          let seenObs: readonly ScopedReasoningObservation[] = [];
          const candCheck = new ScopedConversationHost({
            journal,
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (!seenTurn) seenTurn = turn;
              seenObs = turn.observations ?? [];
              return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });
          expect((await candCheck.handle({ binding: b, messageId: "after-gc", text: "follow" }, { send: () => true })).status).toBe("delivered");
          expect(seenTurn?.hasSelectedGoals).toBe(false);
          expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });
          if (outcome === "uncertain_clarify") {
            expect(seenTurn?.selectionClarificationRequired).toBe(true);
          }
        } finally {
          journal.close();
          tmp.cleanup();
        }
      }
    }

    // 1b. alpha.53 clean direct (resolved = 1) expiring under old GC still preserves Pine/Cedar,
    // and opening an alpha.45-created DB (no `resolved` column) migrates triggers cleanly.
    {
      const tmp = createTempDbPath();
      const raw45 = new Sqlite(tmp.dbPath);
      raw45.exec(`
        CREATE TABLE conversation_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL
        );
        CREATE TABLE conversation_replies (
          reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL, ids TEXT NOT NULL
        );
      `);
      raw45.close();

      let nowMs = 7_500_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-dir53", conversationId: "r:162-dir53" };
        const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
        const seedKey = conversationDigest(["axon.scoped-conversation.reply.v1", scopeKey, "seed-pc"]);
        const seedFp = conversationDigest(["seed-pc"]);
        expect((await makeCandidateHost(journal).handle({ binding: b, messageId: "seed-pc", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        const old53 = new Sqlite(tmp.dbPath);
        try {
          nowMs += 1_000;
          const c = runOldWriterClaim(old53, scopeKey, "d".repeat(64), "e".repeat(64), nowMs, 60_000, "alpha53");
          expect(c.status).toBe("claimed");
          if (c.status === "claimed") {
            old53.prepare("UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?").run(scopeKey, c.sequence, nowMs);
          }
          nowMs += 61_000;
          expect(runOldWriterClaim(old53, scopeKey, seedKey, seedFp, nowMs, 60_000, "alpha53").status).toBe("duplicate");
        } finally {
          old53.close();
        }

        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
        expect(journal.readLiveSelectionState(b).retained).not.toBeNull();
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 2. Reverse direction: actual old default binary long-TTL single Elm -> candidate short-TTL Pine/Cedar -> +61s
    {
      const tmp = createTempDbPath();
      let nowMs = 8_000_000;
      const b = { actorId: "a:162-rev", conversationId: "r:162-rev" };
      const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
      const initDb = new Sqlite(tmp.dbPath);
      initDb.exec(`
        CREATE TABLE conversation_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL
        );
        CREATE TABLE conversation_replies (
          reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL, ids TEXT NOT NULL
        );
      `);
      const elmClaim = runOldWriterClaim(initDb, scopeKey, "1".repeat(64), "2".repeat(64), nowMs, 180_000, "alpha45");
      expect(elmClaim.status).toBe("claimed");
      if (elmClaim.status === "claimed") {
        runOldWriterRemember(initDb, scopeKey, elmClaim.sequence, [conversationDigest([scopeKey, "elm"])], nowMs, "alpha45");
      }
      initDb.close();

      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
      try {
        nowMs += 1_000;
        expect((await makeCandidateHost(journal).handle({ binding: b, messageId: "short-pc", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        const liveGroup = journal.readLiveSelectionState(b);
        // Usable group TTL MUST stay 60s (NOT extended to Elm's 180s expiry)
        expect(liveGroup.retained?.expiresAt).toBe(nowMs + 60_000);
        journal.close();

        // Advance +61s: old DEFAULT binary (ignoring conversation_selection_fence) MUST NOT resurrect Elm
        nowMs += 61_000;
        const oldCheck = new Sqlite(tmp.dbPath);
        try {
          oldCheck.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(nowMs);
          oldCheck.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(nowMs);
          const latestLegacy = oldCheck.prepare(
            "SELECT sequence, ids FROM conversation_replies WHERE scope = ? AND sequence < ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1",
          ).get(scopeKey, 999, nowMs) as { sequence: number; ids: string } | undefined;
          expect(latestLegacy?.ids).toBe("[]");
        } finally {
          oldCheck.close();
        }

        // Reusing expired seq=2 messageId at t=70s has zero reply_key collision, and candidate sees retained === null
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
        expect(journal.readLiveSelectionState(b).retained).toBeNull();
        expect((await makeCandidateHost(journal).handle({ binding: b, messageId: "short-pc", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        // After all rows expire (> 180s), old-binary GC cleans everything down to 0 rows
        nowMs += 180_000;
        const gcDb = new Sqlite(tmp.dbPath);
        try {
          gcDb.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(nowMs);
          gcDb.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(nowMs);
          gcDb.prepare("DELETE FROM conversation_selected_groups WHERE expires_at <= ?").run(nowMs);
          expect((gcDb.prepare("SELECT count(*) as n FROM conversation_replies").get() as { n: number }).n).toBe(0);
          expect((gcDb.prepare("SELECT count(*) as n FROM conversation_selected_groups").get() as { n: number }).n).toBe(0);
        } finally {
          gcDb.close();
        }
      } finally {
        tmp.cleanup();
      }
    }

    // 3. Reciprocal mixed-version synthesis proof check (alpha.53 v1 hash <-> candidate v1 / v2.selected-goals)
    {
      const alpha53SynthesisHash = (bindingHash: string, view: NonNullable<ScopedConversationReply["synthesis"]>): string =>
        conversationDigest([
          "axon.scoped-conversation.synthesis.v1",
          bindingHash,
          view.snapshotHash,
          view.detailHash ?? "",
          view.factCoverage
            ? JSON.stringify([
                "fact_coverage",
                view.factCoverage.keys,
                view.factCoverage.inspectedGoals,
                view.factCoverage.completeGoals,
                view.factCoverage.totalVisible,
                view.factCoverage.complete,
                view.factCoverage.goals.map((g) => [g.goalRef, g.outcome, g.outcome === "missing_keys" ? g.missingKeys : null]),
              ])
            : "no_fact_coverage",
          view.topicDependency
            ? JSON.stringify([
                "topic",
                view.topicDependency.policyGeneration,
                view.topicDependency.topic,
                view.topicDependency.sequence,
                view.topicDependency.expiresAt,
              ])
            : "no_topic",
          String(view.complete),
          String(view.scopeComplete),
          view.coverage,
          String(view.needsClarification),
          view.suggestionsNotice ?? "",
          ...view.evidence.map((e) =>
            JSON.stringify([
              e.goalRef,
              e.title,
              e.phase ?? null,
              e.blocker ?? null,
              e.observationRefs,
              e.classification ?? null,
              e.detailComplete ?? null,
              e.detailFacts ? e.detailFacts.map((f) => [f.key, f.value]) : null,
            ]),
          ),
          ...view.suggestions.map((s) => JSON.stringify([s.goalRef ?? null, s.text])),
        ]);

      const tmp = createTempDbPath();
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
      try {
        const b = { actorId: "a:162-v1v2", conversationId: "r:162-v1v2" };
        const host = makeCandidateHost(journal);
        let ordReply!: ScopedConversationReply;
        let ordProof!: Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
        expect(
          (await host.handle({ binding: b, messageId: "v1-1", text: "seed-pc" }, {
            send: (_a, r, _s, p) => {
              ordReply = r;
              ordProof = p as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
              return true;
            },
          })).status,
        ).toBe("delivered");
        // Ordinary synthesis matches alpha.53 v1 hash byte-for-byte and validates reciprocally
        expect(alpha53SynthesisHash(ordProof.bindingHash, ordReply.synthesis!)).toBe(ordProof.synthesisHash);
        expect(matchesScopedDisclosure(ordProof, b, true, scope, undefined, undefined, undefined, { synthesis: ordReply.synthesis! })).toBe(true);
        const oldBuiltProof: ScopedDisclosure = {
          kind: "snapshot_synthesis",
          bindingHash: ordProof.bindingHash,
          snapshotHash: ordProof.snapshotHash,
          synthesisHash: alpha53SynthesisHash(ordProof.bindingHash, ordReply.synthesis!),
        };
        expect(matchesScopedDisclosure(oldBuiltProof, b, true, scope, undefined, undefined, undefined, { synthesis: ordReply.synthesis! })).toBe(true);

        // selected_goals synthesis uses v2.selected-goals domain -> alpha.53 validator fails closed (even if dependency stripped!)
        let grpReply!: ScopedConversationReply;
        let grpProof!: Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
        expect(
          (await host.handle({ binding: b, messageId: "v2-1", text: "follow" }, {
            send: (_a, r, _s, p) => {
              grpReply = r;
              grpProof = p as Extract<ScopedDisclosure, { kind: "snapshot_synthesis" }>;
              return true;
            },
          })).status,
        ).toBe("delivered");
        expect(grpProof.selectedGoalsSource).toBeDefined();
        expect(alpha53SynthesisHash(grpProof.bindingHash, grpReply.synthesis!)).not.toBe(grpProof.synthesisHash);
        const { selectedGoalsDependency: _dropDep, ...strippedSyn } = grpReply.synthesis!;
        expect(alpha53SynthesisHash(grpProof.bindingHash, strippedSyn)).not.toBe(grpProof.synthesisHash);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 4. Mutable custom journal claim wrapper reversing claim.selectedGoals after validation
    {
      const tmp = createTempDbPath();
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000 });
      try {
        const b = { actorId: "a:162-mut", conversationId: "r:162-mut" };
        let mutableGroupRef: string[] | undefined;
        const mutatingJournal: ScopedConversationJournal = {
          claimWithSelection(s, k, f, o) {
            const c = journal.claimWithSelection(s, k, f, o);
            if (c.status !== "claimed" || !c.selectedGoals) return c;
            mutableGroupRef = [...c.selectedGoals];
            return {
              ...c,
              selectedGoals: mutableGroupRef,
            };
          },
          remember: (s, seq, ids) => journal.remember(s, seq, ids),
          rememberSelectedGoals: (s, seq, ids) => journal.rememberSelectedGoals(s, seq, ids),
          resolveClaim: (s, seq) => journal.resolveClaim(s, seq),
          isSelectionSnapshotLive: (s, cap, before) => journal.isSelectionSnapshotLive(s, cap, before),
        };
        let resolvedTitles: string[] = [];
        const mutHost = new ScopedConversationHost({
          journal: mutatingJournal,
          allowedTools: [],
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            const obs = turn.observations ?? [];
            if (turn.text === "seed-pc") {
              if (obs.length === 0) return { kind: "read", capability: "list_goals" };
              const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
              return {
                kind: "synthesize",
                evidence: ["Pine", "Cedar"].map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
              };
            }
            if (obs.length === 0) {
              // Attempt to reverse the adapter-owned array between validation and selected_goals read
              mutableGroupRef?.reverse();
              return { kind: "read", capability: "selected_goals" };
            }
            const sg = obs[0];
            if (sg.capability === "selected_goals" && sg.outcome === "found") {
              resolvedTitles = sg.items.map((i) => i.title);
              return { kind: "synthesize", evidence: sg.items.map((i) => ({ goalRef: i.goalRef, observationRefs: [sg.ref] })) };
            }
            return { kind: "clarify" };
          },
        });
        expect((await mutHost.handle({ binding: b, messageId: "mu1", text: "seed-pc" }, { send: () => true })).status).toBe("delivered");
        expect(
          (await mutHost.handle({ binding: b, messageId: "mu2", text: "follow" }, {
            send: (actual, r, _s, p) => {
              const live = journal.readLiveSelectionState(actual);
              return matchesScopedDisclosure(p, actual, true, scope, undefined, undefined, undefined, {
                synthesis: r.synthesis!,
                selectionCheck: { nowMs: live.nowMs, currentSelection: live.retained },
              });
            },
          })).status,
        ).toBe("delivered");
        expect(resolvedTitles).toEqual(["Pine", "Cedar"]);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });

  it("fences delayed ACKs across old-writer GC, compacts bounded synthetic tombstones, and preserves pre-feature opt-out compatibility (#162)", async () => {
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    const pine: ConversationGoal = { id: "pine", title: "Pine", phase: "running", blocker: "none" };
    const cedar: ConversationGoal = { id: "cedar", title: "Cedar", phase: "waiting_input", blocker: "input" };
    const elm: ConversationGoal = { id: "elm", title: "Elm", phase: "running", blocker: "none" };
    const scope = visible(pine, cedar, elm);

    const makeCandidateHost = (j: SqliteConversationJournal) =>
      new ScopedConversationHost({
        journal: j,
        allowedTools: ["status"],
        reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
        authorize: () => true,
        readScope: () => scope,
        propose: (turn) => {
          const obs = turn.observations ?? [];
          if (turn.text === "seed-pc") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return {
              kind: "synthesize",
              evidence: ["Pine", "Cedar"].map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
            };
          }
          if (turn.text === "seed-ce") {
            if (obs.length === 0) return { kind: "read", capability: "list_goals" };
            const l = obs[0] as Extract<ScopedReasoningObservation, { capability: "list_goals" }>;
            return {
              kind: "synthesize",
              evidence: ["Cedar", "Elm"].map((t) => ({ goalRef: l.items.find((i) => i.title === t)!.goalRef, observationRefs: [l.ref] })),
            };
          }
          return obs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
        },
      });

    const runOldClaim = (db: Database.Database, scopeKey: string, key: string, fp: string, nowMs: number, ttlMs: number, version: "alpha45" | "alpha48" | "alpha53") =>
      db.transaction(() => {
        db.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(nowMs);
        db.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(nowMs);
        const existing = db.prepare("SELECT fingerprint FROM conversation_claims WHERE message_key = ?").get(key) as { fingerprint: string } | undefined;
        if (existing) return { status: existing.fingerprint === fp ? "duplicate" : "conflict" as const };
        const info = version === "alpha45"
          ? db.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at) VALUES(?,?,?,?)").run(scopeKey, key, fp, nowMs + ttlMs)
          : db.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at,claimed_at,claim_turn,resolved) VALUES(?,?,?,?,?,0,0)").run(scopeKey, key, fp, nowMs + ttlMs, nowMs);
        return { status: "claimed" as const, sequence: Number(info.lastInsertRowid) };
      }).immediate();

    const runOldRemember = (db: Database.Database, scopeKey: string, seq: number, ids: string[], nowMs: number, version: "alpha45" | "alpha48" | "alpha53") => {
      db.prepare(`
        INSERT OR IGNORE INTO conversation_replies(reply_key,scope,sequence,expires_at,ids)
          SELECT message_key,scope,sequence,expires_at,? FROM conversation_claims WHERE scope = ? AND sequence = ? AND expires_at > ?
      `).run(JSON.stringify(ids), scopeKey, seq, nowMs);
      if (version === "alpha53") {
        db.prepare("UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?").run(scopeKey, seq, nowMs);
      }
    };

    // 1. Delayed ACK after actual .45/.48/.53 old writer + duplicate-triggered old GC (all 6 variants + clean .53 direct control)
    for (const version of ["alpha45", "alpha48", "alpha53"] as const) {
      for (const outcome of ["confirmed_clarify", "uncertain_clarify"] as const) {
        const tmp = createTempDbPath();
        let nowMs = 9_000_000;
        const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
        try {
          const b = { actorId: "a:162-dack", conversationId: `r:${version}-${outcome}` };
          const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
          const seedKey = conversationDigest(["axon.scoped-conversation.reply.v1", scopeKey, "hold-pc"]);
          const seedFp = conversationDigest(["seed-pc"]);
          let entered!: () => void;
          let release!: () => void;
          const started = new Promise<void>((r) => { entered = r; });
          const gate = new Promise<void>((r) => { release = r; });

          const pending = makeCandidateHost(journal).handle(
            { binding: b, messageId: "hold-pc", text: "seed-pc" },
            {
              send: async () => {
                entered();
                await gate;
                return true;
              },
            },
          );
          await started;

          // Actual old binary runs short-TTL (30s) clarify (confirmed or uncertain), advances +31s,
          // then repeats exact still-live candidate message key (duplicate -> old GC) BEFORE ACK releases.
          const oldDb = new Sqlite(tmp.dbPath);
          try {
            nowMs += 1_000;
            const c = runOldClaim(oldDb, scopeKey, "a".repeat(64), "b".repeat(64), nowMs, 30_000, version);
            expect(c.status).toBe("claimed");
            if (c.status === "claimed" && outcome === "confirmed_clarify") {
              runOldRemember(oldDb, scopeKey, c.sequence, [], nowMs, version);
            }
            nowMs += 31_000;
            expect(runOldClaim(oldDb, scopeKey, seedKey, seedFp, nowMs, 30_000, version).status).toBe("duplicate");
          } finally {
            oldDb.close();
          }

          // Release candidate ACK while candidate claim is still live (32s < 180s) -> MUST drop superseded group
          release();
          expect((await pending).status).toBe("delivered");
          expect(journal.readLiveSelectionState(b).retained).toBeNull();

          let seenTurn: ScopedModelTurn | undefined;
          let seenObs: readonly ScopedReasoningObservation[] = [];
          const checkHost = new ScopedConversationHost({
            journal,
            allowedTools: [],
            reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (!seenTurn) seenTurn = turn;
              seenObs = turn.observations ?? [];
              return seenObs.length === 0 ? { kind: "read", capability: "selected_goals" } : { kind: "clarify" };
            },
          });
          expect((await checkHost.handle({ binding: b, messageId: "after-dack", text: "follow" }, { send: () => true })).status).toBe("delivered");
          expect(seenTurn?.hasSelectedGoals).toBe(false);
          expect(seenObs[0]).toMatchObject({ capability: "selected_goals", outcome: "not_found" });

          // Fence GCs cleanly after candidate's 180s TTL expires
          nowMs += 160_000;
          expect(journal.readLiveSelectionState(b).retained).toBeNull();
          const gcCheck = new Sqlite(tmp.dbPath, { readonly: true });
          try {
            expect((gcCheck.prepare("SELECT count(*) as n FROM conversation_selection_fence").get() as { n: number }).n).toBe(0);
          } finally {
            gcCheck.close();
          }
        } finally {
          journal.close();
          tmp.cleanup();
        }
      }
    }

    // 1b. Control: delayed ACK with alpha.53 clean direct (resolved = 1) expiring in between still retains Pine/Cedar
    {
      const tmp = createTempDbPath();
      let nowMs = 9_500_000;
      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-dack-ok", conversationId: "r:162-dack-ok" };
        const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
        const seedKey = conversationDigest(["axon.scoped-conversation.reply.v1", scopeKey, "hold-ok"]);
        const seedFp = conversationDigest(["seed-pc"]);
        let entered!: () => void;
        let release!: () => void;
        const started = new Promise<void>((r) => { entered = r; });
        const gate = new Promise<void>((r) => { release = r; });

        const pending = makeCandidateHost(journal).handle(
          { binding: b, messageId: "hold-ok", text: "seed-pc" },
          { send: async () => { entered(); await gate; return true; } },
        );
        await started;

        const old53 = new Sqlite(tmp.dbPath);
        try {
          nowMs += 1_000;
          const c = runOldClaim(old53, scopeKey, "c".repeat(64), "d".repeat(64), nowMs, 30_000, "alpha53");
          if (c.status === "claimed") {
            old53.prepare("UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?").run(scopeKey, c.sequence, nowMs);
          }
          nowMs += 31_000;
          expect(runOldClaim(old53, scopeKey, seedKey, seedFp, nowMs, 30_000, "alpha53").status).toBe("duplicate");
        } finally {
          old53.close();
        }
        release();
        expect((await pending).status).toBe("delivered");
        expect(journal.readLiveSelectionState(b).retained).not.toBeNull();
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 2. Repeated turnover with capacity: 2, perScope: 2 MUST compact synthetic tombstones (<= 2 replies total, never growing!)
    {
      const tmp = createTempDbPath();
      let nowMs = 10_000_000;
      const b = { actorId: "a:162-compact", conversationId: "r:162-compact" };
      const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(b)]);
      const elmKey = conversationDigest(["axon.scoped-conversation.reply.v1", scopeKey, "elm-seed"]);
      const init53 = new Sqlite(tmp.dbPath);
      init53.exec(`
        CREATE TABLE conversation_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL,
          claimed_at INTEGER NOT NULL DEFAULT 0, claim_turn INTEGER NOT NULL DEFAULT 0,
          resolved INTEGER NOT NULL DEFAULT 0, selection_fenced INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE conversation_replies (
          reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL, ids TEXT NOT NULL
        );
      `);
      const elmClaim = runOldClaim(init53, scopeKey, elmKey, "1".repeat(64), nowMs, 600_000, "alpha53");
      expect(elmClaim.status).toBe("claimed");
      if (elmClaim.status === "claimed") {
        runOldRemember(init53, scopeKey, elmClaim.sequence, [conversationDigest([scopeKey, "elm"])], nowMs, "alpha53");
      }
      init53.close();

      const journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, capacity: 2, perScope: 2, now: () => nowMs });
      try {
        const host = makeCandidateHost(journal);
        for (let i = 0; i < 6; i++) {
          nowMs += 61_000;
          const text = i % 2 === 0 ? "seed-pc" : "seed-ce";
          expect((await host.handle({ binding: b, messageId: `turn-${i}`, text }, { send: () => true })).status).toBe("delivered");
          const db = new Sqlite(tmp.dbPath, { readonly: true });
          try {
            const claims = (db.prepare("SELECT count(*) as n FROM conversation_claims").get() as { n: number }).n;
            const groups = (db.prepare("SELECT count(*) as n FROM conversation_selected_groups").get() as { n: number }).n;
            const replies = (db.prepare("SELECT count(*) as n FROM conversation_replies").get() as { n: number }).n;
            const genuineElm = db.prepare("SELECT ids FROM conversation_replies WHERE reply_key = ?").get(elmKey) as { ids: string } | undefined;
            const latestLegacy = db.prepare("SELECT ids FROM conversation_replies WHERE scope = ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1").get(scopeKey, nowMs) as { ids: string } | undefined;
            expect(claims).toBeLessThanOrEqual(2);
            expect(groups).toBeLessThanOrEqual(1);
            // Bounded: strictly 1 genuine Elm row + 1 compacted synthetic tombstone (NEVER 3, 4, 5, 6, 7!)
            expect(replies).toBeLessThanOrEqual(2);
            expect(genuineElm).toBeDefined();
            expect(latestLegacy?.ids).toBe("[]");
          } finally {
            db.close();
          }
        }
        // Advance past 600s original singleton expiry -> full GC leaves 0 rows
        nowMs += 600_000;
        expect(journal.readLiveSelectionState(b).retained).toBeNull();
        const dbEnd = new Sqlite(tmp.dbPath, { readonly: true });
        try {
          expect((dbEnd.prepare("SELECT count(*) as n FROM conversation_replies").get() as { n: number }).n).toBe(0);
          expect((dbEnd.prepare("SELECT count(*) as n FROM conversation_selected_groups").get() as { n: number }).n).toBe(0);
          expect((dbEnd.prepare("SELECT count(*) as n FROM conversation_claims").get() as { n: number }).n).toBe(0);
        } finally {
          dbEnd.close();
        }
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }

    // 3. Opt-out compatibility on pure pre-feature alpha.53 DB (no group ever stored)
    {
      const tmp = createTempDbPath();
      let nowMs = 11_000_000;
      let journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
      try {
        const b = { actorId: "a:162-opt53", conversationId: "r:162-opt53" };
        const makeFencedSingle = (j: SqliteConversationJournal) =>
          new ScopedConversationHost({
            journal: j,
            allowedTools: ["status"],
            requireResolvedSelection: true,
            authorize: () => true,
            readScope: () => scope,
            propose: (turn) => {
              if (turn.outcomes.length) return { kind: "finish" };
              if (turn.text === "elm") return tool("status", { title: "Elm" });
              return { kind: "clarify" };
            },
          });
        expect((await makeFencedSingle(journal).handle({ binding: b, messageId: "p1", text: "elm" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        nowMs += 1_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 60_000, now: () => nowMs });
        expect((await makeFencedSingle(journal).handle({ binding: b, messageId: "p2", text: "clarify" }, { send: () => true })).status).toBe("delivered");
        journal.close();

        // Advance past short clarify TTL (61s < 180s): pure default opt-out matches alpha.53 (hasSelection: true),
        // while requireResolvedSelection: true still suppresses Elm (hasSelection: false).
        nowMs += 61_000;
        journal = new SqliteConversationJournal(tmp.dbPath, { ttlMs: 180_000, now: () => nowMs });
        let optOutHasSel: boolean | undefined;
        const defaultOptOut = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            optOutHasSel = turn.hasSelection;
            return { kind: "direct", text: "Default opt-out check." };
          },
        });
        expect((await defaultOptOut.handle({ binding: b, messageId: "p3", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(optOutHasSel).toBe(true);

        let fencedHasSel: boolean | undefined;
        const fencedReader = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          requireResolvedSelection: true,
          authorize: () => true,
          readScope: () => scope,
          propose: (turn) => {
            fencedHasSel = turn.hasSelection;
            return { kind: "direct", text: "Fenced check." };
          },
        });
        expect((await fencedReader.handle({ binding: b, messageId: "p4", text: "check" }, { send: () => true })).status).toBe("delivered");
        expect(fencedHasSel).toBe(false);
      } finally {
        journal.close();
        tmp.cleanup();
      }
    }
  });
});
