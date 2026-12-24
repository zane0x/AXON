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
});
