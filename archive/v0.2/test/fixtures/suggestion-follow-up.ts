// A separate process has only the SQLite journal and the current authorized projection.
import assert from "node:assert/strict";
import { ScopedConversationHost, SqliteConversationJournal, matchesScopedDisclosure,
  type ConversationScope, type ScopedModelTurn } from "../../src/sdk/index.js";

const journal = new SqliteConversationJournal(process.argv[2], { now: () => 100_001 });
const binding = { actorId: "synthetic-user", conversationId: "synthetic-room" };
const scope: ConversationScope = {
  status: "visible", complete: true,
  goals: ["B", "A"].map(name => ({
    id: "private-id-" + name, title: "Current " + name, phase: "running", blocker: "none",
  })),
};
const turns: ScopedModelTurn[] = [];
try {
  const host = new ScopedConversationHost({
    journal, authorize: () => true, readScope: () => scope, allowedTools: [],
    reasoning: { enabled: true, capabilities: ["selected_goals"], suggestionBindings: true },
    propose(t) {
      turns.push(t);
      if (!t.observations!.length) return { kind: "read", capability: "selected_goals" };
      return { kind: "clarify" };
    },
  });
  const result = await host.handle({ binding, messageId: "follow", text: "Which goal did your first suggestion concern?" }, {
    send(b, _r, _signal, proof) { return matchesScopedDisclosure(proof, b, true, scope); },
  });
  assert.equal(result.status, "delivered");
  process.stdout.write(JSON.stringify(turns));
} finally {
  journal.close();
}
