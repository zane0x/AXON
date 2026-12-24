import { describe, expect, it } from "vitest";
import { ScopedConversationHost, SqliteConversationJournal, ReadOnlyConversationHost, matchesScopedDisclosure,
  type ScopedConversationOptions, type ScopedConversationTransport, type ScopedConversationReply,
  type ScopedDisclosure, type ConversationBinding, type ConversationScope, type ConversationGoal } from "../src/sdk/index.js";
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
});
