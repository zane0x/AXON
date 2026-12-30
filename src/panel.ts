import { once } from "node:events";
import { createServer } from "node:http";
import type { Store } from "./store.js";

function escape(value: unknown) {
  return String(value).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}

function section(title: string, columns: string[], rows: unknown[][]) {
  return `<section><h2>${title}<small>${rows.length}</small></h2>` +
    (rows.length ? `<table><thead><tr>${columns.map(c => `<th>${c}</th>`).join("")}</tr></thead>
    <tbody>${rows.map(row => `<tr>${row.map(cell => `<td>${escape(cell)}</td>`).join("")}</tr>`).join("")}</tbody></table>`
      : "<p>暂无</p>") + "</section>";
}

function render({ db }: Store) {
  const query = (sql: string) => db.prepare(sql).raw().all() as unknown[][];
  const hasJobs = db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_jobs'").get();
  const work = "FROM worker_jobs WHERE state IN ('running','remote','collecting','verifying','cancelling')";
  const goals = query(`SELECT threadId FROM goals WHERE threadId IN (
    SELECT threadId FROM sessions UNION SELECT threadId FROM subscriptions WHERE enabled
    UNION SELECT threadId FROM events_dedup WHERE state='queued'
    UNION SELECT threadId FROM pending_gates WHERE state IN ('pending','running')
    ${hasJobs ? "UNION SELECT threadId " + work : ""}) ORDER BY created DESC`);
  const progress = hasJobs && db.prepare("SELECT 1 FROM sqlite_master WHERE name='worker_progress'").get();
  const phase = progress ? `COALESCE((SELECT p.phase FROM worker_progress p
    WHERE p.job_id=id AND p.seq=worker_jobs.seq AND p.boot_id IS NOT NULL),state)` : "state";
  const jobs = hasJobs ? query("SELECT threadId,runtimeId,id," + phase + " " + work + " ORDER BY seq DESC") : [];
  const gates = query("SELECT threadId,name,summary,id FROM pending_gates WHERE state='pending' ORDER BY rowid");
  return `<!doctype html><html lang="zh-CN"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1"><title>AXON · 待我拍板</title>
    <style>
    body{margin:4vh auto;padding:0 4vw;max-width:960px;font:16px/1.6 system-ui;color:#162d34;background:#f6f8f6}
    header,small{color:#176e65;font-size:14px}small{margin-left:1em}
    section{padding:16px 22px;margin:18px 0;border:1px solid #d8e4df;border-radius:12px;background:white;overflow:auto}
    h2{font-size:18px;margin:0}p,th{font-size:14px;color:#536b71}table{width:100%;text-align:left;border-collapse:collapse}
    th,td{padding:10px 12px 6px 0;border-bottom:1px solid #e7eeec;overflow-wrap:anywhere}td{min-width:5em}
    </style><header>AXON · 本机只读 · 刷新查看最新状态</header>
    ${section("待我拍板", ["事项","工具","操作摘要","审批 ID"], gates)}
    ${section("运行中 Worker", ["事项","运行时","任务 ID","阶段"], jobs)}
    ${section("活跃 Goal", ["事项"], goals)}
    <p>请回到原通道核对完整参数并做决定。</p></html>`;
}

export async function startPanel(store: Store, port = 0) {
  const server = createServer((req, res) => {
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'");
    res.setHeader("X-Content-Type-Options", "nosniff");
    if (req.headers.host !== "127.0.0.1:" + req.socket.localPort || req.headers.origin) {
      res.writeHead(403).end();
    } else if (req.method !== "GET") {
      res.writeHead(405, { Allow: "GET" }).end();
    } else if (req.url !== "/") {
      res.writeHead(404).end();
    } else {
      try {
        const html = render(store);
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" }).end(html);
      } catch { res.writeHead(503).end(); }
    }
  });
  server.listen(port, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Panel unavailable");
  return {
    url: "http://127.0.0.1:" + address.port + "/",
    close: () => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); }),
  };
}
