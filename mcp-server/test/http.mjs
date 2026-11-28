/**
 * Automated test suite for the Second Brain Remote HTTP/HTTPS MCP + REST/OpenAPI server.
 *
 * Covers:
 *   - Fail-closed startup: exits 1 when SECONDBRAIN_READ_TOKEN is unset
 *   - Safe binding: exits 1 when binding 0.0.0.0 without SECONDBRAIN_ALLOW_NON_LOOPBACK=1
 *   - Public endpoints: GET /api/health, GET /openapi.json (OpenAPI 3.1 schema validity)
 *   - Bearer auth enforcement: 401 on missing/wrong/malformed token (REST + /mcp)
 *   - Read vs. write scope isolation:
 *       * Read token /mcp tools/list -> exactly 6 read-only tools
 *       * Read token /mcp tools/call write tool -> 403 Forbidden
 *       * Read token REST POST /api/knowledge & /api/flag-issue -> 403 Forbidden
 *       * Write token /mcp tools/list -> all 12 tools
 *   - Limits & resilience:
 *       * 413 Payload Too Large when exceeding SECONDBRAIN_MAX_BODY_BYTES
 *       * 429 Too Many Requests when exceeding SECONDBRAIN_RATE_LIMIT_MAX
 *       * Bridge errors (PYTHON=/nonexistent) return 502 (REST) / isError (MCP) without crashing
 *       * Never logs tokens to stderr
 *   - DB-backed MCP-over-HTTP + REST round-trip (guarded by TEST_DATABASE_URL,
 *     matching test/smoke.mjs invariant: dbname must match (^|_)test(_|$) or exit 1).
 *
 * Run: node test/http.mjs  (after `npm run build`)
 */

import { spawn, execSync, spawnSync } from "node:child_process";
import net from "node:net";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import * as crypto from "node:crypto";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const serverDir = path.resolve(here, "..");
const serverEntry = path.join(serverDir, "dist", "http.js");
const isWin = process.platform === "win32";

const DUMMY_READ_TOKEN = "dummy-read-token-0123456789abcdef0123456789";
const DUMMY_WRITE_TOKEN = "dummy-write-token-fedcba9876543210fedcba9876";

// --- Locked test-DB guard (identical to test/smoke.mjs) ----------------------
const TEST_DBNAME_RE = /(?:^|_)test(?:_|$)/i;

function dbNameFromUrl(url) {
  try {
    const u = new URL(url);
    return decodeURIComponent(u.pathname.replace(/^\//, "").split("/")[0] || "");
  } catch {
    return "";
  }
}

function isDbReachable(url) {
  return new Promise((resolve) => {
    let u;
    try { u = new URL(url); } catch { resolve(false); return; }
    const port = Number(u.port || 5432);
    const host = u.hostname || "127.0.0.1";
    const sock = net.connect({ host, port });
    const finish = (ok) => { try { sock.destroy(); } catch { /* ignore */ } resolve(ok); };
    sock.setTimeout(5000, () => finish(false));
    sock.once("connect", () => finish(true));
    sock.once("error", () => finish(false));
  });
}

function applySchemaToTestDb(url) {
  const repoRoot = path.resolve(serverDir, "..");
  const py = 'import psycopg,sys; sql=open("db/schema.sql").read(); ' +
    'c=psycopg.connect(sys.argv[1], autocommit=True); c.execute(sql); c.close()';
  const res = spawnSync(process.env.PYTHON || "python", ["-c", py, url], { cwd: repoRoot, encoding: "utf8" });
  if (res.error) throw res.error;
  if (res.status !== 0) {
    const out = `${res.stdout || ""}${res.stderr || ""}`;
    if (/already exists/i.test(out)) return;
    throw new Error(`failed to apply db/schema.sql to the test DB: ${out.trim()}`);
  }
}

const testDbUrl = process.env.TEST_DATABASE_URL || "";
let dbUrl = null;
if (testDbUrl) {
  const name = dbNameFromUrl(testDbUrl);
  if (!TEST_DBNAME_RE.test(name)) {
    console.error(
      `REFUSING to run against database '${name}': TEST_DATABASE_URL must ` +
        "point at a test database (dbname matching (^|_)test(_|$)).",
    );
    process.exit(1);
  }
  dbUrl = testDbUrl;
}

let passed = 0;
function assert(cond, msg) {
  if (!cond) {
    console.error(`FAIL: ${msg}`);
    process.exitCode = 1;
    throw new Error(msg);
  }
  passed++;
  console.log(`ok - ${msg}`);
}

function killProc(proc) {
  try {
    proc.kill();
    if (isWin && proc.pid) {
      try { execSync(`taskkill /pid ${proc.pid} /T /F`, { stdio: "ignore" }); } catch { /* already gone */ }
    }
  } catch { /* ignore */ }
}

/**
 * Spawn `dist/http.js` on an ephemeral localhost port (0), wait for the
 * listening banner on stderr, run `fn({ baseUrl, getStderr })`, then kill it.
 */
async function withHttpServer(envExtra, fn) {
  const env = { ...process.env };
  delete env.DATABASE_URL;
  delete env.SECONDBRAIN_READ_TOKEN;
  delete env.SECONDBRAIN_WRITE_TOKEN;
  delete env.SECONDBRAIN_HTTP_HOST;
  delete env.SECONDBRAIN_HTTP_PORT;
  delete env.SECONDBRAIN_ALLOW_NON_LOOPBACK;
  delete env.SECONDBRAIN_MAX_BODY_BYTES;
  delete env.SECONDBRAIN_RATE_LIMIT_MAX;
  delete env.SECONDBRAIN_RATE_LIMIT_WINDOW_MS;
  Object.assign(env, {
    SECONDBRAIN_HTTP_HOST: "127.0.0.1",
    SECONDBRAIN_HTTP_PORT: "0",
    SECONDBRAIN_SKIP_WARMUP: "1",
    ...envExtra,
  });

  const proc = spawn(process.execPath, [serverEntry], {
    cwd: serverDir,
    shell: false,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });

  let stderrBuf = "";
  const baseUrl = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`timeout waiting for HTTP server to listen. stderr:\n${stderrBuf}`));
    }, 15_000);
    proc.stderr.on("data", (chunk) => {
      stderrBuf += chunk.toString("utf8");
      const m = /listening on (http:\/\/[^\s]+)/.exec(stderrBuf);
      if (m) {
        clearTimeout(timer);
        resolve(m[1]);
      }
    });
    proc.on("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`HTTP server exited early (code ${code}). stderr:\n${stderrBuf}`));
    });
  });

  try {
    await fn({ baseUrl, getStderr: () => stderrBuf });
  } finally {
    killProc(proc);
  }
}

async function mcpPost(baseUrl, token, payload) {
  const headers = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
  };
  if (token !== null) {
    headers["Authorization"] = `Bearer ${token}`;
  }
  const res = await fetch(`${baseUrl}/mcp`, {
    method: "POST",
    headers,
    body: JSON.stringify(payload),
  });
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* non-json */ }
  return { status: res.status, headers: res.headers, json, text };
}

async function runStartupFailClosedCheck(envExtra, label, expectedRegex) {
  const env = { ...process.env };
  delete env.SECONDBRAIN_READ_TOKEN;
  delete env.SECONDBRAIN_WRITE_TOKEN;
  delete env.SECONDBRAIN_HTTP_HOST;
  delete env.SECONDBRAIN_ALLOW_NON_LOOPBACK;
  Object.assign(env, { SECONDBRAIN_HTTP_PORT: "0", ...envExtra });

  const proc = spawn(process.execPath, [serverEntry], {
    cwd: serverDir,
    shell: false,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });

  let errText = "";
  proc.stderr.on("data", (d) => { errText += d.toString("utf8"); });
  const exitCode = await new Promise((resolve) => {
    const t = setTimeout(() => { killProc(proc); resolve("still-running"); }, 15_000);
    proc.on("exit", (code) => { clearTimeout(t); resolve(code); });
  });
  assert(exitCode === 1, `${label}: exits with code 1 (got ${exitCode})`);
  assert(expectedRegex.test(errText), `${label}: stderr explains refusal`);
  assert(!/listening on/.test(errText), `${label}: never bound socket`);
}

async function main() {
  // 1. Fail-closed startup checks
  await runStartupFailClosedCheck(
    {},
    "missing SECONDBRAIN_READ_TOKEN",
    /SECONDBRAIN_READ_TOKEN/,
  );

  await runStartupFailClosedCheck(
    {
      SECONDBRAIN_READ_TOKEN: DUMMY_READ_TOKEN,
      SECONDBRAIN_HTTP_HOST: "0.0.0.0",
    },
    "0.0.0.0 without SECONDBRAIN_ALLOW_NON_LOOPBACK",
    /SECONDBRAIN_ALLOW_NON_LOOPBACK/,
  );

  // 2. Core HTTP / Auth / OpenAPI / Scope / Resilience checks (no DB required)
  await withHttpServer(
    {
      SECONDBRAIN_READ_TOKEN: DUMMY_READ_TOKEN,
      SECONDBRAIN_WRITE_TOKEN: DUMMY_WRITE_TOKEN,
      PYTHON: "/nonexistent/python-http-test",
    },
    async ({ baseUrl, getStderr }) => {
      // Health check (public)
      const healthRes = await fetch(`${baseUrl}/api/health`);
      assert(healthRes.status === 200, "GET /api/health returns 200");
      const health = await healthRes.json();
      assert(
        health.status === "ok" && health.write_enabled === true && typeof health.bridge_alive === "boolean",
        "GET /api/health returns expected shape",
      );

      // OpenAPI 3.1 schema (public)
      const specRes = await fetch(`${baseUrl}/openapi.json`);
      assert(specRes.status === 200, "GET /openapi.json returns 200");
      const spec = await specRes.json();
      assert(spec.openapi === "3.1.0", "OpenAPI version is 3.1.0");
      assert(spec.components?.securitySchemes?.bearerAuth?.scheme === "bearer", "OpenAPI defines bearerAuth");
      for (const p of [
        "/api/health",
        "/api/search",
        "/api/project-context",
        "/api/discover",
        "/api/recent",
        "/api/related/{id}",
        "/api/knowledge",
        "/api/flag-issue",
      ]) {
        assert(Boolean(spec.paths?.[p]), `OpenAPI documents path ${p}`);
      }

      // Auth enforcement: missing / wrong / malformed -> 401
      const noAuth = await fetch(`${baseUrl}/api/recent`);
      assert(noAuth.status === 401, "GET /api/recent without token -> 401");
      const badAuth = await fetch(`${baseUrl}/api/recent`, {
        headers: { Authorization: "Bearer dummy-wrong-token-00000000000000000000" },
      });
      assert(badAuth.status === 401, "GET /api/recent with wrong token -> 401");
      const badScheme = await fetch(`${baseUrl}/api/recent`, {
        headers: { Authorization: `Basic ${DUMMY_READ_TOKEN}` },
      });
      assert(badScheme.status === 401, "GET /api/recent with Basic scheme -> 401");

      const mcpNoAuth = await mcpPost(baseUrl, null, { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} });
      assert(mcpNoAuth.status === 401, "POST /mcp without token -> 401");

      // Scope isolation: read token on REST write endpoints -> 403
      const readKnowledge = await fetch(`${baseUrl}/api/knowledge`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ source_type: "text", payload: "should be blocked" }),
      });
      assert(readKnowledge.status === 403, "POST /api/knowledge with read token -> 403 Forbidden");

      const readFlag = await fetch(`${baseUrl}/api/flag-issue`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ title: "t", description: "d" }),
      });
      assert(readFlag.status === 403, "POST /api/flag-issue with read token -> 403 Forbidden");

      // Scope isolation: read token on /mcp tools/list -> exactly 6 read-only tools
      const readList = await mcpPost(baseUrl, DUMMY_READ_TOKEN, {
        jsonrpc: "2.0",
        id: 1,
        method: "tools/list",
        params: {},
      });
      assert(readList.status === 200, "POST /mcp tools/list (read token) -> 200");
      const readNames = (readList.json?.result?.tools || []).map((t) => t.name).sort();
      const expectedRead = [
        "discover_relevant",
        "dream",
        "get_project_context",
        "get_related",
        "list_recent",
        "search",
      ];
      assert(
        JSON.stringify(readNames) === JSON.stringify(expectedRead),
        `MCP read token tools/list is exactly the 6 read-only tools (got: ${readNames.join(", ")})`,
      );

      // Scope isolation: read token calling write tools over /mcp -> 403 Forbidden
      const readCallWrite = await mcpPost(baseUrl, DUMMY_READ_TOKEN, {
        jsonrpc: "2.0",
        id: 2,
        method: "tools/call",
        params: { name: "add_knowledge", arguments: { source_type: "text", payload: "blocked" } },
      });
      assert(readCallWrite.status === 403, "POST /mcp tools/call add_knowledge with read token -> 403 Forbidden");

      const readCallFlag = await mcpPost(baseUrl, DUMMY_READ_TOKEN, {
        jsonrpc: "2.0",
        id: 3,
        method: "tools/call",
        params: { name: "flag_issue", arguments: { title: "x", description: "y" } },
      });
      assert(readCallFlag.status === 403, "POST /mcp tools/call flag_issue with read token -> 403 Forbidden");

      // Write token on /mcp tools/list -> all 12 tools
      const writeList = await mcpPost(baseUrl, DUMMY_WRITE_TOKEN, {
        jsonrpc: "2.0",
        id: 4,
        method: "tools/list",
        params: {},
      });
      assert(writeList.status === 200, "POST /mcp tools/list (write token) -> 200");
      const writeNames = (writeList.json?.result?.tools || []).map((t) => t.name).sort();
      const expectedWrite = [
        "add_knowledge",
        "delete_item",
        "discover_relevant",
        "dream",
        "flag_issue",
        "get_project_context",
        "get_related",
        "link_items",
        "list_recent",
        "review_decision",
        "search",
        "update_item",
      ];
      assert(
        JSON.stringify(writeNames) === JSON.stringify(expectedWrite),
        `MCP write token tools/list is all 12 tools (got: ${writeNames.join(", ")})`,
      );

      // Resilience: bridge spawn failure returns 502 (REST) and isError (MCP) without crashing
      const badRest = await fetch(`${baseUrl}/api/search`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ query: "probe" }),
      });
      assert(badRest.status === 502, "REST bridge failure returns 502 without crashing");

      const badMcp = await mcpPost(baseUrl, DUMMY_READ_TOKEN, {
        jsonrpc: "2.0",
        id: 5,
        method: "tools/call",
        params: { name: "search", arguments: { query: "probe" } },
      });
      assert(badMcp.status === 200 && badMcp.json?.result?.isError === true, "MCP bridge failure returns isError:true");

      const stillAlive = await fetch(`${baseUrl}/api/health`);
      assert(stillAlive.status === 200, "server remains healthy after bridge failures");

      // Validation error -> 400
      const invalidSearch = await fetch(`${baseUrl}/api/search`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ query: "" }),
      });
      assert(invalidSearch.status === 400, "POST /api/search with empty query -> 400");

      // Tokens must NEVER appear in stderr logs
      const logs = getStderr();
      assert(!logs.includes(DUMMY_READ_TOKEN), "stderr never logs SECONDBRAIN_READ_TOKEN");
      assert(!logs.includes(DUMMY_WRITE_TOKEN), "stderr never logs SECONDBRAIN_WRITE_TOKEN");
    },
  );

  // 3. Limits test (small body cap + tight rate limit + read-only mode without write token)
  await withHttpServer(
    {
      SECONDBRAIN_READ_TOKEN: DUMMY_READ_TOKEN,
      SECONDBRAIN_MAX_BODY_BYTES: "256",
      SECONDBRAIN_RATE_LIMIT_MAX: "3",
      SECONDBRAIN_RATE_LIMIT_WINDOW_MS: "60000",
      PYTHON: "/nonexistent/python-http-test",
    },
    async ({ baseUrl }) => {
      const health = await (await fetch(`${baseUrl}/api/health`)).json();
      assert(health.write_enabled === false, "without SECONDBRAIN_WRITE_TOKEN, write_enabled is false");

      // Body size cap -> 413
      const bigBody = JSON.stringify({ query: "x".repeat(512) });
      const bigRes = await fetch(`${baseUrl}/api/search`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
          "Content-Type": "application/json",
        },
        body: bigBody,
      });
      assert(bigRes.status === 413, "oversized body returns 413 Payload Too Large");

      // Exhaust remaining rate limit (1 already used above; 2 more allowed, 4th -> 429)
      await fetch(`${baseUrl}/api/recent`, { headers: { Authorization: `Bearer ${DUMMY_READ_TOKEN}` } });
      await fetch(`${baseUrl}/api/recent`, { headers: { Authorization: `Bearer ${DUMMY_READ_TOKEN}` } });
      const limited = await fetch(`${baseUrl}/api/recent`, {
        headers: { Authorization: `Bearer ${DUMMY_READ_TOKEN}` },
      });
      assert(limited.status === 429, "exceeding SECONDBRAIN_RATE_LIMIT_MAX returns 429 Too Many Requests");
      assert(Boolean(limited.headers.get("retry-after")), "429 response includes Retry-After header");
    },
  );

  // 4. DB-backed end-to-end REST + MCP-over-HTTP + audit log checks (when TEST_DATABASE_URL is set & reachable)
  if (!dbUrl) {
    console.log("NOTE: TEST_DATABASE_URL is not set — skipping DB-backed HTTP/MCP round-trip checks.");
  } else if (!(await isDbReachable(dbUrl))) {
    console.log("SKIP: no test database available (set TEST_DATABASE_URL)");
  } else {
    applySchemaToTestDb(dbUrl);
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "sb-http-test-"));
    const flagQueue = path.join(tmpDir, "flagged_issues.json");
    const auditLog = path.join(tmpDir, "audit_log.jsonl");
    const uniq = crypto.randomUUID().slice(0, 8);
    let createdId = null;

    try {
      await withHttpServer(
        {
          DATABASE_URL: dbUrl,
          SECONDBRAIN_READ_TOKEN: DUMMY_READ_TOKEN,
          SECONDBRAIN_WRITE_TOKEN: DUMMY_WRITE_TOKEN,
          SECONDBRAIN_FLAG_QUEUE: flagQueue,
          SECONDBRAIN_AUDIT_LOG: auditLog,
        },
        async ({ baseUrl }) => {
          // Write via REST POST /api/knowledge
          const addRes = await fetch(`${baseUrl}/api/knowledge`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${DUMMY_WRITE_TOKEN}`,
              "Content-Type": "application/json",
            },
            body: JSON.stringify({
              source_type: "text",
              payload: `HTTP remote test note ${uniq}: Second Brain remote HTTP MCP and OpenAPI transport.`,
              title: `http test ${uniq}`,
            }),
          });
          assert(addRes.status === 200, "DB: POST /api/knowledge (write token) -> 200");
          const addBody = await addRes.json();
          assert(
            addBody.status === "inserted" && Array.isArray(addBody.node_ids) && addBody.node_ids.length > 0,
            "DB: POST /api/knowledge inserted item",
          );
          createdId = addBody.node_ids[0];

          // Read via REST GET /api/recent
          const recentRes = await fetch(`${baseUrl}/api/recent?limit=5`, {
            headers: { Authorization: `Bearer ${DUMMY_READ_TOKEN}` },
          });
          assert(recentRes.status === 200, "DB: GET /api/recent (read token) -> 200");
          const recentRows = await recentRes.json();
          assert(Array.isArray(recentRows) && recentRows.length > 0, "DB: GET /api/recent returns rows");

          // Read via REST GET /api/related/:id
          const relRes = await fetch(`${baseUrl}/api/related/${createdId}?hops=1`, {
            headers: { Authorization: `Bearer ${DUMMY_READ_TOKEN}` },
          });
          assert(relRes.status === 200, "DB: GET /api/related/:id (read token) -> 200");
          const relBody = await relRes.json();
          assert(relBody.item?.id === createdId && Array.isArray(relBody.related), "DB: GET /api/related/:id shape");

          // Read via REST POST /api/search
          const searchRes = await fetch(`${baseUrl}/api/search`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
              "Content-Type": "application/json",
            },
            body: JSON.stringify({ query: `HTTP remote test note ${uniq}`, top_k: 5 }),
          });
          assert(searchRes.status === 200, "DB: POST /api/search (read token) -> 200");
          const searchBody = await searchRes.json();
          assert(Array.isArray(searchBody.results) && searchBody.by_method, "DB: POST /api/search shape");

          // Read via REST POST /api/project-context & /api/discover
          const ctxRes = await fetch(`${baseUrl}/api/project-context`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
              "Content-Type": "application/json",
            },
            body: JSON.stringify({ project: "SecondBrain", token_budget: 1000 }),
          });
          assert(ctxRes.status === 200, "DB: POST /api/project-context (read token) -> 200");

          const discRes = await fetch(`${baseUrl}/api/discover`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${DUMMY_READ_TOKEN}`,
              "Content-Type": "application/json",
            },
            body: JSON.stringify({ query: `remote transport ${uniq}`, top_k: 5 }),
          });
          assert(discRes.status === 200, "DB: POST /api/discover (read token) -> 200");

          // Write via REST POST /api/flag-issue
          const secretMarker = `flag-body-marker-${uniq}`;
          const flagRes = await fetch(`${baseUrl}/api/flag-issue`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${DUMMY_WRITE_TOKEN}`,
              "Content-Type": "application/json",
            },
            body: JSON.stringify({
              title: `http flag ${uniq}`,
              description: secretMarker,
              severity: "low",
              reporter: "http-test",
            }),
          });
          assert(flagRes.status === 200, "DB: POST /api/flag-issue (write token) -> 200");

          // MCP-over-HTTP read call: search
          const mcpSearch = await mcpPost(baseUrl, DUMMY_READ_TOKEN, {
            jsonrpc: "2.0",
            id: 10,
            method: "tools/call",
            params: { name: "search", arguments: { query: `HTTP remote test note ${uniq}`, top_k: 3 } },
          });
          assert(
            mcpSearch.status === 200 && !mcpSearch.json?.result?.isError,
            "DB: POST /mcp tools/call search (read token) -> ok",
          );

          // MCP-over-HTTP cleanup: delete_item (write token)
          if (createdId) {
            const delRes = await mcpPost(baseUrl, DUMMY_WRITE_TOKEN, {
              jsonrpc: "2.0",
              id: 11,
              method: "tools/call",
              params: { name: "delete_item", arguments: { item_id: createdId } },
            });
            assert(
              delRes.status === 200 && !delRes.json?.result?.isError,
              "DB: POST /mcp tools/call delete_item cleanup -> ok",
            );
          }

          // Audit log check: contains mcp_tool_write with 16-hex args_sha256 and NO raw body
          const auditText = fs.existsSync(auditLog) ? fs.readFileSync(auditLog, "utf8") : "";
          const events = auditText
            .split("\n")
            .filter((l) => l.trim())
            .map((l) => JSON.parse(l));
          const writes = events.filter((e) => e.event === "mcp_tool_write");
          assert(writes.length >= 2, `DB: audit log recorded >=2 mcp_tool_write events (got ${writes.length})`);
          assert(
            writes.every((e) => typeof e.args_sha256 === "string" && /^[0-9a-f]{16}$/.test(e.args_sha256)),
            "DB: audit log events have 16-hex args_sha256",
          );
          assert(!auditText.includes(secretMarker), "DB: audit log never records raw request bodies");
        },
      );
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  }

  console.log(`\nHTTP TEST PASSED (${passed} assertions)`);
}

main().catch((e) => {
  console.error(`HTTP TEST FAILED: ${e && e.stack ? e.stack : e}`);
  if (e && e.cause) console.error("CAUSE:", e.cause);
  process.exit(1);
});
