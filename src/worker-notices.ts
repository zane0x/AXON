import type { Job } from "./dispatch-gate.js";
import type { Store } from "./store.js";

export type Notify = (thread: string, text: string) => Promise<unknown>;

function clean(text: string) {
  const lines = text.split(/\r\n?|\n|\u2028|\u2029/).filter(line => {
    let value = line.normalize("NFKC").replace(/[\p{Cc}\p{Cf}]/gu, "");
    try { value = decodeURIComponent(value); } catch { /* Still inspect the original line. */ }
    const sensitive = /token|cookie|password|authorization|bearer|api[_ -]?key|secret/i.test(value);
    if (/(?:[a-z][\w+.-]*:)?\/\//i.test(value) && (sensitive ||
        /\/\/[^/\s?#]*@|[?#&](?:auth|key|code|sig(?:nature)?|session(?:id)?|x-amz-signature)=|\/mcp\/|[\w-]{32,}/i.test(value))) {
      throw new Error("Remove credentials from links before sending");
    }
    return !sensitive;
  });
  const body = lines.join("\n").trim();
  if (!body) throw new Error("No safe notice text");
  return body;
}

// One closure per turn, shared by every HTTP request to that turn's MCP endpoint.
export function notifier(store: Store, job: Job, send?: Notify) {
  if (!send) return;
  const { threadId, userId, id, seq } = job;
  let count = 0;
  return async (input: string) => {
    const text = clean(input);
    if (++count > 3) throw new Error("Worker notice limit reached");
    const key = "notice/" + id + "/" + seq + "/";
    // Gate wakeups can start a new turn on the same revision.
    await send(threadId, text);
    store.db.prepare(`INSERT INTO events_dedup(threadId,userId,source,dedupKey,text,level,created,state)
      SELECT ?,?,'notice',? || (count(*)+1),?,'L2_INTERRUPT',?,'done'
      FROM events_dedup WHERE source='notice' AND dedupKey GLOB ?`)
      .run(threadId, userId, key, text, Date.now(), key + "*");
  };
}

export function recentNotices(store: Store, thread: string, user: string) {
  const rows = store.db.prepare(`SELECT dedupKey,text FROM events_dedup WHERE threadId=? AND userId=?
    AND source='notice' AND state='done' ORDER BY seq DESC LIMIT 5`).all(thread, user) as
    { dedupKey: string; text: string }[];
  return rows.reverse().map(({ dedupKey, text }) => ({ jobId: dedupKey.split("/")[1], text }));
}
