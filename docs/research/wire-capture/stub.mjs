// Throwaway wire-capture stub for lazy-mcp-proxy issue #11.
// A legacy (2025-06-18) streamable-HTTP MCP server that logs every exchange as JSONL.
// Usage: node stub.mjs --port 8799 --log run.jsonl --label name [--reject 400-jsonrpc|400-empty|404|405] [--expire-after-call]
import http from "node:http";
import fs from "node:fs";
import crypto from "node:crypto";

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => {
    if (a.startsWith("--")) {
      const next = all[i + 1];
      acc.push([a.slice(2), next && !next.startsWith("--") ? next : true]);
    }
    return acc;
  }, []),
);
const PORT = Number(args.port ?? 8799);
const LOG = args.log ?? "wire.jsonl";
let label = args.label ?? "run";
let reject = args.reject ?? "400-jsonrpc";
let expireAfterCall = Boolean(args["expire-after-call"]);
const PATH = "/servers/stub/mcp";
const VERSION = "2025-06-18";

const REDACT = /authorization|cookie|token|key|secret/i;
const redactHeaders = (h) =>
  Object.fromEntries(Object.entries(h).map(([k, v]) => [k, REDACT.test(k) ? "[redacted]" : v]));

const log = (entry) =>
  fs.appendFileSync(LOG, JSON.stringify({ ts: new Date().toISOString(), label, ...entry }) + "\n");

const sessions = new Map(); // id -> { streams: Set<res>, calls: number }
let toolsVersion = 1;
const tools = () => {
  const list = [
    {
      name: "echo",
      description: "Echo the given text back.",
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
    },
  ];
  if (toolsVersion > 1)
    list.push({
      name: "echo_loud",
      description: "Echo the given text back in upper case.",
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
    });
  return list;
};

function send(res, req, status, body, headers = {}) {
  const payload = body === undefined ? "" : typeof body === "string" ? body : JSON.stringify(body);
  const h = { ...headers };
  if (payload && !h["content-type"]) h["content-type"] = "application/json";
  res.writeHead(status, h);
  res.end(payload);
  log({ dir: "response", method: req.method, path: req.url, status, headers: h, body: tryParse(payload) });
}
const tryParse = (s) => {
  try {
    return s ? JSON.parse(s) : s;
  } catch {
    return s;
  }
};
const rpcErr = (id, code, message) => ({ jsonrpc: "2.0", id: id ?? null, error: { code, message } });

function sse(streamRes, msg) {
  streamRes.write(`data: ${JSON.stringify(msg)}\n\n`);
  log({ dir: "sse-push", body: msg });
}

function rejectModern(req, res, msg) {
  switch (reject) {
    case "400-empty":
      return send(res, req, 400, undefined);
    case "404":
      return send(res, req, 404, rpcErr(msg?.id, -32601, "Not found"));
    case "405":
      return send(res, req, 405, undefined, { allow: "POST, GET, DELETE" });
    case "400-jsonrpc":
    default:
      return send(res, req, 400, rpcErr(msg?.id, -32600, "Bad Request: no valid session ID provided"));
  }
}

function handleRpc(req, res, msg, sid) {
  const session = sid ? sessions.get(sid) : undefined;
  if (msg.method === "initialize") {
    const id = crypto.randomUUID();
    sessions.set(id, { streams: new Set(), calls: 0 });
    return send(
      res,
      req,
      200,
      {
        jsonrpc: "2.0",
        id: msg.id,
        result: {
          protocolVersion: VERSION,
          capabilities: { tools: { listChanged: true } },
          serverInfo: { name: "wire-stub", version: "0.0.1" },
        },
      },
      { "mcp-session-id": id },
    );
  }
  if (!sid) return rejectModern(req, res, msg);
  if (!session) {
    const mode = args["expire-response"] ?? "404-32001";
    if (mode === "404-empty") return send(res, req, 404, undefined);
    if (mode === "400-32001") return send(res, req, 400, rpcErr(msg.id, -32001, "Session not found"));
    if (mode === "200-32001") return send(res, req, 200, rpcErr(msg.id, -32001, "Session not found"));
    return send(res, req, 404, rpcErr(msg.id, -32001, "Session not found"));
  }
  if (msg.id === undefined || msg.method === undefined) return send(res, req, 202, undefined); // notification or response
  switch (msg.method) {
    case "ping":
      return send(res, req, 200, { jsonrpc: "2.0", id: msg.id, result: {} });
    case "tools/list":
      return send(res, req, 200, { jsonrpc: "2.0", id: msg.id, result: { tools: tools() } });
    case "tools/call": {
      session.calls++;
      const text = String(msg.params?.arguments?.text ?? "");
      const out = msg.params?.name === "echo_loud" ? text.toUpperCase() : text;
      send(res, req, 200, { jsonrpc: "2.0", id: msg.id, result: { content: [{ type: "text", text: out }] } });
      if (expireAfterCall) {
        sessions.delete(sid);
        log({ dir: "note", body: `session ${sid} forgotten after tools/call` });
      }
      return;
    }
    default:
      return send(res, req, 200, rpcErr(msg.id, -32601, `Method not found: ${msg.method}`));
  }
}

const server = http.createServer((req, res) => {
  let raw = "";
  req.on("data", (c) => (raw += c));
  req.on("end", () => {
    const body = tryParse(raw);
    log({ dir: "request", method: req.method, path: req.url, headers: redactHeaders(req.headers), body });
    const url = new URL(req.url, "http://x");

    if (url.pathname.startsWith("/admin/")) {
      const what = url.pathname.slice(7);
      if (what === "list_changed") {
        toolsVersion++;
        for (const s of sessions.values())
          for (const st of s.streams) sse(st, { jsonrpc: "2.0", method: "notifications/tools/list_changed" });
      } else if (what === "forget") sessions.clear();
      else if (what === "label") label = url.searchParams.get("v") ?? label;
      else if (what === "reject") reject = url.searchParams.get("v") ?? reject;
      else if (what === "expire") expireAfterCall = url.searchParams.get("v") === "1";
      return send(res, req, 200, { ok: true, what, label, reject, expireAfterCall, sessions: sessions.size });
    }

    if (url.pathname !== PATH && url.pathname !== PATH + "/")
      return send(res, req, 404, "Not Found", { "content-type": "text/plain" });
    const sid = req.headers["mcp-session-id"];

    if (req.method === "GET") {
      if (!sid) return rejectModern(req, res, undefined);
      const s = sessions.get(sid);
      if (!s) return send(res, req, 404, rpcErr(null, -32001, "Session not found"));
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
      res.write(": open\n\n");
      log({ dir: "response", method: "GET", path: req.url, status: 200, body: "[sse stream opened]" });
      s.streams.add(res);
      const t = setInterval(() => res.write(": keepalive\n\n"), 15000);
      res.on("close", () => {
        clearInterval(t);
        s.streams.delete(res);
        log({ dir: "note", body: `GET stream closed for ${sid}` });
      });
      return;
    }
    if (req.method === "DELETE") {
      if (sid) sessions.delete(sid);
      return send(res, req, 200, undefined);
    }
    if (req.method !== "POST") return send(res, req, 405, undefined, { allow: "POST, GET, DELETE" });

    if (Array.isArray(body)) return send(res, req, 400, rpcErr(null, -32600, "Batch not supported"));
    if (!body || typeof body !== "object") return send(res, req, 400, rpcErr(null, -32700, "Parse error"));
    handleRpc(req, res, body, sid);
  });
});

server.listen(PORT, "127.0.0.1", () => log({ dir: "note", body: `listening on ${PORT}, reject=${reject}` }));
