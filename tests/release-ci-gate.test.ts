// Regression tests for scripts/release-ci-gate.mjs — the publish-blocking CI
// gate shared by all four release workflows (release.yml, release-bugfix.yml,
// release-kernel.yml, release-manual.yml). Introduced with the policy that
// every release channel must run the full CI lane set at the exact publish
// sha before npm publish (follow-up to the v0.1.192 carve-out, #2664).
//
// Runs the real script as a child process against an inline mock of the
// GitHub Actions API (list-runs + dispatch + branches + cancel endpoints) —
// no network, no token. #3539 additions: head-match refusal before dispatch,
// scoped stale-run cancellation, track-head waiting, --probe-reuse, and
// CI_FULL_DISPATCH payloads.

import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

const SCRIPT = path.resolve(import.meta.dirname, "../scripts/release-ci-gate.mjs");

type Run = {
  id: number;
  head_sha: string;
  status: string;
  conclusion: string | null;
  event?: string;
  created_at?: string;
};
const runs = new Map<string, Run>(); // `${workflow}@${sha}` -> run
const dispatchLog: string[] = [];
const dispatchBodies: unknown[] = [];
const checkedIds: number[] = [];
let skipped: 'shard' | 'suite' | 'job' | 'no-secrets' | undefined;
let omitRunId = false;
const cancelLog: number[] = [];
const branchHeads = new Map<string, string>(); // ref -> head sha (default "publish")
const failDispatch = new Set<string>();
let flakyGetsLeft = 0; // first N runs-listing GETs respond 500 (transient-failure injection)

function resetState() {
  runs.clear();
  dispatchLog.length = 0;
  dispatchBodies.length = 0;
  checkedIds.length = 0;
  skipped = undefined;
  omitRunId = false;
  cancelLog.length = 0;
  branchHeads.clear();
}

const mock = http.createServer((req, res) => {
  const url = new URL(req.url ?? "/", "http://mock");
  const br = url.pathname.match(/^\/repos\/[^/]+\/[^/]+\/branches\/([^/]+)$/);
  if (br) {
    const ref = decodeURIComponent(br[1]);
    res.writeHead(200, { "Content-Type": "application/json" }).end(
      JSON.stringify({ commit: { sha: branchHeads.get(ref) ?? "publish" } }),
    );
    return;
  }
  const jobsPath = url.pathname.match(/^\/repos\/[^/]+\/[^/]+\/actions\/runs\/(\d+)\/jobs$/);
  if (jobsPath) {
    const id = Number(jobsPath[1]);
    const names = id === 101 ? ['plan'] : ['gate', 'e2e'];
    if (id === 101) {
      for (const os of ['ubuntu-latest', 'windows-latest']) for (const v of [22, 24]) {
        names.push(`static-gates (${os}, ${v})`);
        for (let i = 1; i <= (os === 'ubuntu-latest' ? 6 : 10); i++) names.push(`test (${os}, ${v}, ${i})`);
      }
      if (skipped === 'shard') names.pop();
    }
    if (id === 108) names.push('opencode-ws');
    const jobs = names.map(name => ({ name, conclusion: skipped === 'job' && id === 108 && name === 'opencode-ws' ? 'skipped' : 'success',
      steps: id === 102 && name === 'e2e' ? [
        { name: 'Gate on E2E upstream secrets', conclusion: 'success' },
        { name: 'Preflight', conclusion: skipped === 'no-secrets' ? 'skipped' : 'success' },
        { name: 'E2E suite', conclusion: (skipped === 'suite' || skipped === 'no-secrets') ? 'skipped' : 'success' },
      ] : [] }));
    res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({ jobs, total_count: jobs.length }));
    return;
  }
  const pinned = url.pathname.match(/^\/repos\/[^/]+\/[^/]+\/actions\/runs\/(\d+)$/);
  if (pinned) {
    const id = Number(pinned[1]);
    checkedIds.push(id);
    const wf = dispatchLog[id - 101]?.split("@")[0];
    const run = runs.get(`${wf}@fresh`) ?? { head_sha: "publish", status: "completed", conclusion: "success" };
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({
      id, event: "workflow_dispatch", head_branch: "master", path: `.github/workflows/${wf}`, ...run,
    }));
    return;
  }
  const cx = url.pathname.match(/^\/repos\/[^/]+\/[^/]+\/actions\/runs\/(\d+)\/cancel$/);
  if (cx) {
    cancelLog.push(Number(cx[1]));
    res.writeHead(204).end();
    return;
  }
  const m = url.pathname.match(/^\/repos\/([^/]+\/[^/]+)\/actions\/workflows\/([^/]+)\/(runs|dispatches)$/);
  if (!m) {
    res.writeHead(404).end("{}");
    return;
  }
  const wf = decodeURIComponent(m[2]);
  if (m[3] === "dispatches") {
    if (failDispatch.has(wf)) {
      res.writeHead(422).end(JSON.stringify({ message: "Workflow does not have 'workflow_dispatch' trigger" }));
      return;
    }
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      const parsed = JSON.parse(body);
      dispatchLog.push(`${wf}@${parsed.ref}`);
      dispatchBodies.push(parsed);
      if (parsed.return_run_details && !omitRunId) {
        res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ workflow_run_id: 100 + dispatchLog.length }));
        return;
      }
      res.writeHead(204).end();
    });
    return;
  }
  if (flakyGetsLeft > 0) {
    flakyGetsLeft -= 1;
    res.writeHead(500, { "Content-Type": "application/json" }).end(JSON.stringify({ message: "internal error" }));
    return;
  }
  // With a head_sha filter: only that sha's runs; without: every run of the
  // workflow (the stale-run scan shape).
  const headSha = url.searchParams.get("head_sha");
  const list = [...runs.entries()]
    .filter(([k, r]) => k.startsWith(`${wf}@`) && (!headSha || r.head_sha === headSha))
    .map(([, r]) => r);
  res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ workflow_runs: list }));
});

function gate(args: string[], env: Record<string, string>): Promise<{ code: number | null; out: string }> {
  return new Promise((resolve) => {
    const c = spawn(process.execPath, [SCRIPT, ...args], {
      env: {
        ...process.env,
        GITHUB_TOKEN: "test-token",
        GITHUB_REPOSITORY: "acme/expr",
        GITHUB_SHA: "publish",
        GITHUB_REF_NAME: "master",
        API_BASE: `http://127.0.0.1:${port}`,
        GITHUB_OUTPUT: "",
        ...env,
      },
    });
    let out = "";
    c.stdout.on("data", (d) => (out += d));
    c.stderr.on("data", (d) => (out += d));
    c.on("close", (code) => resolve({ code, out }));
  });
}

test("release-ci-gate dispatch: dry-run reports missing lanes only", async (t) => {
  await t.diagnostic("seed: ci.yml completed/green at publish, ci-e2e-fake in_progress, ci-e2e-dsh absent");
  resetState();
  runs.set("ci.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "success" });
  runs.set("ci-e2e-fake.yml@publish", { id: 2, head_sha: "publish", status: "in_progress", conclusion: null });
  const r = await gate(["--dispatch"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e-fake.yml,ci-e2e-dsh.yml",
    DRY_RUN: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /would dispatch ci-e2e-dsh\.yml/);
  assert.doesNotMatch(r.out, /would dispatch ci\.yml/); // has a run — never re-dispatched
  assert.match(r.out, /running\s+ci-e2e-fake\.yml/);
  assert.deepEqual(dispatchLog, []);
});

test("release-ci-gate dispatch: fires missing lanes, idempotent on rerun", async () => {
  resetState();
  runs.set("ci.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "success" });
  const env = { REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e.yml" };
  const r1 = await gate(["--dispatch"], env);
  assert.equal(r1.code, 0, r1.out);
  assert.match(r1.out, /dispatched ci-e2e\.yml at ref master/);
  assert.deepEqual(dispatchLog, ["ci-e2e.yml@master"]);
  // real GitHub would now have a run for the dispatched lane
  runs.set("ci-e2e.yml@publish", { id: 3, head_sha: "publish", status: "queued", conclusion: null });
  const r2 = await gate(["--dispatch"], env);
  assert.equal(r2.code, 0, r2.out);
  assert.match(r2.out, /no missing lanes/);
  assert.equal(dispatchLog.length, 1); // not fired twice
});

test("release-ci-gate dispatch: un-dispatchable missing lane is a hard failure", async () => {
  resetState();
  failDispatch.add("ci-e2e.yml");
  const r = await gate(["--dispatch"], { REQUIRED_CI_WORKFLOWS: "ci-e2e.yml" });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /HTTP 422/);
  assert.match(r.out, /Refusing to publish/);
  failDispatch.delete("ci-e2e.yml");
});

test("release-ci-gate wait: passes once every lane is green at the publish sha", async () => {
  resetState();
  runs.set("ci.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "success" });
  runs.set("ci-e2e-fake.yml@publish", { id: 2, head_sha: "publish", status: "in_progress", conclusion: null });
  setTimeout(() => runs.set("ci-e2e-fake.yml@publish", { id: 2, head_sha: "publish", status: "completed", conclusion: "success" }), 1500);
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e-fake.yml",
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /full CI gate PASSED — all 2 lanes green/);
});

test("release-ci-gate wait: red lane fails fast and blocks publish", async () => {
  resetState();
  runs.set("ci.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "success" });
  runs.set("ci-e2e-fake.yml@publish", { id: 2, head_sha: "publish", status: "completed", conclusion: "failure" });
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e-fake.yml",
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "1",
  });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /RED at the publish sha: ci-e2e-fake\.yml/);
  assert.match(r.out, /refusing to publish/);
});

// #6552 (v0.1.214 one-click release): the fallback PR was opened by the
// github-actions app, so GitHub auto-created pull_request runs at the
// publish sha that completed `action_required` without executing a job.
// They carried NEWER run ids than the workflow_dispatch compensation runs,
// so the gate picked them as "latest at the publish sha" and refused
// 26s after the PR opened — while the dispatches that actually certify
// the sha were still running. The 60-minute supervision never happened.
test("release-ci-gate wait: approval-gated action_required run does not mask a running dispatch (#6552)", async () => {
  resetState();
  // Dispatch compensation run (older id) still in flight…
  runs.set("ci.yml@publish.dispatch", { id: 1, head_sha: "publish", status: "in_progress", conclusion: null, event: "workflow_dispatch" });
  // …and the bot-PR pull_request run (NEWER id) that completed action_required.
  runs.set("ci.yml@publish.pr", { id: 2, head_sha: "publish", status: "completed", conclusion: "action_required", event: "pull_request" });
  setTimeout(() => {
    runs.set("ci.yml@publish.dispatch", { id: 1, head_sha: "publish", status: "completed", conclusion: "success", event: "workflow_dispatch" });
  }, 1500);
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml",
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /full CI gate PASSED — all 1 lanes green/);
});

test("release-ci-gate wait: a real red run stays red even when a newer action_required run shadows it", async () => {
  resetState();
  runs.set("ci.yml@publish.dispatch", { id: 1, head_sha: "publish", status: "completed", conclusion: "failure", event: "workflow_dispatch" });
  runs.set("ci.yml@publish.pr", { id: 2, head_sha: "publish", status: "completed", conclusion: "action_required", event: "pull_request" });
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml",
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "1",
  });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /RED at the publish sha: ci\.yml/);
});

test("release-ci-gate dispatch: lane whose only run is action_required is dispatched (#6552)", async () => {
  resetState();
  runs.set("ci-e2e.yml@publish.pr", { id: 9, head_sha: "publish", status: "completed", conclusion: "action_required", event: "pull_request" });
  const r = await gate(["--dispatch"], { REQUIRED_CI_WORKFLOWS: "ci-e2e.yml" });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /dispatched ci-e2e\.yml at ref master/);
  assert.deepEqual(dispatchLog, ["ci-e2e.yml@master"]);
});

test("release-ci-gate wait: red at publish sha is never overridden by a green extra (PR-head) sha", async () => {
  resetState();
  runs.set("ci.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "failure" });
  runs.set("ci.yml@prhead", { id: 2, head_sha: "prhead", status: "completed", conclusion: "success" });
  const r = await gate(["--wait"], { REQUIRED_CI_WORKFLOWS: "ci.yml", EXTRA_MATCH_SHAS: "prhead" });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /RED/);
});

test("release-ci-gate: green run at extra sha counts as satisfied (PR-head reuse, no extra CI)", async () => {
  resetState();
  runs.set("ci.yml@prhead", { id: 2, head_sha: "prhead", status: "completed", conclusion: "success" });
  const r = await gate(["--dispatch"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml",
    EXTRA_MATCH_SHAS: "prhead",
    DRY_RUN: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /no missing lanes/);
  assert.match(r.out, /reused green run at prhead/);
});

test("release-ci-gate wait: timeout with a lane still missing blocks publish", async () => {
  resetState();
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci-e2e.yml",
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "0.05",
  });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /timed out/);
  assert.match(r.out, /ci-e2e\.yml/);
});

test("release-ci-gate dispatch: transient API errors on read-only calls are retried, not fatal", async () => {
  resetState();
  runs.set("ci.yml@prhead", { id: 2, head_sha: "prhead", status: "completed", conclusion: "success" });
  // First two runs-listing GETs get HTTP 500; the retried third succeeds.
  flakyGetsLeft = 2;
  const r = await gate(["--dispatch"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml",
    EXTRA_MATCH_SHAS: "prhead",
    DRY_RUN: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /reused green run at prhead/);
});

test("release-ci-gate dispatch: refuses when ref head != target sha (nothing dispatched)", async () => {
  resetState();
  branchHeads.set("master", "moved-head");
  const r = await gate(["--dispatch"], { REQUIRED_CI_WORKFLOWS: "ci-e2e.yml" });
  assert.equal(r.code, 1, r.out);
  assert.match(r.out, /ref master head is moved-head/);
  assert.match(r.out, /refusing to dispatch/);
  assert.deepEqual(dispatchLog, []); // the whole point: no runners burned on the wrong sha
});

test("release-ci-gate dispatch: cancels only stale in-flight runs from this attempt", async () => {
  resetState();
  const t0 = Date.now();
  const nowIso = new Date(t0).toISOString();
  const soonIso = new Date(t0 + 60_000).toISOString();
  const oldIso = new Date(t0 - 3_600_000).toISOString();
  runs.set("ci-e2e.yml@stale-dispatch", { id: 101, head_sha: "stale-dispatch", status: "in_progress", conclusion: null, event: "workflow_dispatch", created_at: soonIso });
  runs.set("ci-e2e.yml@push-triggered", { id: 102, head_sha: "push-triggered", status: "in_progress", conclusion: null, event: "push", created_at: soonIso });
  runs.set("ci-e2e.yml@publish", { id: 103, head_sha: "publish", status: "in_progress", conclusion: null, event: "workflow_dispatch", created_at: soonIso });
  runs.set("ci-e2e.yml@pre-attempt", { id: 104, head_sha: "pre-attempt", status: "in_progress", conclusion: null, event: "workflow_dispatch", created_at: oldIso });
  const r = await gate(["--dispatch"], {
    REQUIRED_CI_WORKFLOWS: "ci-e2e.yml",
    RELEASE_RUN_STARTED_AT: nowIso,
  });
  assert.equal(r.code, 0, r.out);
  // 101 alone: 102 is push-triggered, 103 sits at the target sha, 104 predates the attempt.
  assert.deepEqual(cancelLog, [101], r.out);
  assert.match(r.out, /cancelled stale run 101/);
  assert.match(r.out, /no missing lanes/);
});

test("release-ci-gate dispatch: stale cancellation disabled without RELEASE_RUN_STARTED_AT", async () => {
  resetState();
  runs.set("ci-e2e.yml@stale-dispatch", { id: 101, head_sha: "stale-dispatch", status: "in_progress", conclusion: null, event: "workflow_dispatch", created_at: new Date().toISOString() });
  runs.set("ci-e2e.yml@publish", { id: 103, head_sha: "publish", status: "completed", conclusion: "success" });
  const r = await gate(["--dispatch"], { REQUIRED_CI_WORKFLOWS: "ci-e2e.yml" });
  assert.equal(r.code, 0, r.out);
  assert.deepEqual(cancelLog, []);
});

test("release-ci-gate wait: track-head follows branch movement, cancels stale, re-targets to green", async () => {
  resetState();
  const t0 = Date.now();
  const startIso = new Date(t0).toISOString();
  const mk = (sha: string, status: string, conclusion: string | null, id: number): Run => ({
    id,
    head_sha: sha,
    status,
    conclusion,
    event: "workflow_dispatch",
    created_at: new Date().toISOString(),
  });
  branchHeads.set("master", "h1");
  runs.set("ci.yml@h1", mk("h1", "completed", "success", 200));
  runs.set("ci-e2e.yml@h1", mk("h1", "in_progress", null, 201));
  // The v0.1.198 queue stomp (#3534): master merged into the release branch
  // mid-release moves the head; the old-head run KEEPS RUNNING (GitHub does
  // not delete superseded runs) until something cancels it.
  setTimeout(() => {
    branchHeads.set("master", "h2");
    runs.set("ci.yml@h2", mk("h2", "completed", "success", 202));
    runs.set("ci-e2e.yml@h2", mk("h2", "in_progress", null, 203));
  }, 2500);
  setTimeout(() => runs.set("ci-e2e.yml@h2", mk("h2", "completed", "success", 203)), 5000);
  const r = await gate(["--wait"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e.yml",
    GITHUB_SHA: "h1",
    WAIT_TRACK_HEAD: "1",
    RELEASE_RUN_STARTED_AT: startIso,
    CI_GATE_POLL_SEC: "1",
    CI_GATE_TIMEOUT_MIN: "2",
  });
  assert.equal(r.code, 0, r.out);
  assert.match(r.out, /branch head moved: h1 → h2/);
  assert.deepEqual(cancelLog, [201], r.out);
  assert.match(r.out, /full CI gate PASSED — all 2 lanes green/);
});

test("release-ci-gate probe-reuse: all lanes green at extra sha → allLanesReused=yes", async () => {
  resetState();
  runs.set("ci.yml@prhead", { id: 1, head_sha: "prhead", status: "completed", conclusion: "success" });
  runs.set("ci-e2e-fake.yml@prhead", { id: 2, head_sha: "prhead", status: "completed", conclusion: "success" });
  // A red run at the publish sha must NOT mask reuse (the merge push auto-fires ci.yml there).
  runs.set("ci.yml@publish", { id: 3, head_sha: "publish", status: "completed", conclusion: "failure" });
  const outFile = path.join(import.meta.dirname, "probe-output.txt");
  try {
    const r = await gate(["--probe-reuse"], {
      REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e-fake.yml",
      EXTRA_MATCH_SHAS: "prhead",
      GITHUB_OUTPUT: outFile,
    });
    assert.equal(r.code, 0, r.out);
    assert.match(r.out, /reuse probe: ALL 2 lanes reusable/);
    assert.ok(readFileSync(outFile, "utf8").includes("allLanesReused=yes"));
  } finally {
    rmSync(outFile, { force: true });
  }
});

test("release-ci-gate probe-reuse: a lane without a green extra-sha run → allLanesReused=no", async () => {
  resetState();
  runs.set("ci.yml@prhead", { id: 1, head_sha: "prhead", status: "completed", conclusion: "success" });
  runs.set("ci-e2e-fake.yml@prhead", { id: 2, head_sha: "prhead", status: "completed", conclusion: "failure" });
  const outFile = path.join(import.meta.dirname, "probe-output.txt");
  try {
    const r = await gate(["--probe-reuse"], {
      REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e-fake.yml",
      EXTRA_MATCH_SHAS: "prhead",
      GITHUB_OUTPUT: outFile,
    });
    assert.equal(r.code, 0, r.out);
    assert.match(r.out, /reuse probe: NOT ALL 2 lanes reusable/);
    assert.ok(readFileSync(outFile, "utf8").includes("allLanesReused=no"));
  } finally {
    rmSync(outFile, { force: true });
  }
});

test("release-ci-gate dispatch: CI_FULL_DISPATCH sends inputs.full for ci.yml only", async () => {
  resetState();
  runs.set("ci-e2e.yml@publish", { id: 1, head_sha: "publish", status: "completed", conclusion: "success" });
  const r = await gate(["--dispatch"], {
    REQUIRED_CI_WORKFLOWS: "ci.yml,ci-e2e.yml",
    CI_FULL_DISPATCH: "1",
  });
  assert.equal(r.code, 0, r.out);
  assert.deepEqual(dispatchBodies, [{ ref: "master", inputs: { full: true } }]);
  assert.match(r.out, /dispatched ci\.yml at ref master \(full scope\)/);
});

test("DevOS: полная матрица и восемь E2E проверяются по ID новых запусков, а не по предыдущему CI", async () => {
  resetState();
  runs.set("ci.yml@publish", { id: 5, head_sha: "publish", status: "completed", conclusion: "success" });
  const r = await gate(["--run-full"], { REQUIRED_CI_WORKFLOWS: "ci.yml", EXTRA_MATCH_SHAS: "prhead" });
  assert.equal(r.code, 0, r.out);
  assert.deepEqual(dispatchLog, ["ci.yml", "ci-e2e.yml", "ci-e2e-fake.yml", "ci-e2e-dsh.yml", "ci-e2e-dsh-native.yml",
    "ci-e2e-codex-persona.yml", "ci-e2e-native.yml", "ci-e2e-native-opencode.yml", "ci-e2e-pi-ws.yml"].map(wf => `${wf}@master`));
  assert.deepEqual(dispatchBodies[0], { ref: "master", return_run_details: true, inputs: { full: true } });
  for (const body of dispatchBodies.slice(1)) assert.deepEqual(body, { ref: "master", return_run_details: true });
  assert.deepEqual(checkedIds, [101, 102, 103, 104, 105, 106, 107, 108, 109]);
});

test("DevOS: зелёный статус workflow не заменяет полную матрицу и обязательный E2E", async () => {
  for (const reason of ['shard', 'suite', 'job'] as const) {
    resetState();
    skipped = reason;
    const result = await gate(['--run-full'], {});
    assert.equal(result.code, 1, reason);
    assert.match(result.out, /не выполнен/);
  }
  resetState();
  skipped = 'no-secrets';
  const okWithoutUpstream = await gate(['--run-full'], {});
  assert.equal(okWithoutUpstream.code, 0, okWithoutUpstream.out);
});

test("DevOS: список тестов DSH не ссылается на удалённые файлы и проверяет контрольные точки", () => {
  const workflow = readFileSync(path.resolve(import.meta.dirname, '../.github/workflows/ci-e2e-dsh.yml'), 'utf8');
  const entries = workflow.split('for f in ')[1].split('; do')[0].replaceAll('\\', '').trim().split(/\s+/);
  assert.ok(entries.includes('dsh-checkpoint-resume-e2e'));
  for (const entry of entries) assert.ok(readFileSync(path.join(import.meta.dirname, `${entry}.test.ts`)).length);
});

test("DevOS: старый зелёный запуск не подменяет ошибку, другой SHA или отсутствие ID", async () => {
  for (const reason of ["failure", "cancelled", "other-sha", "no-id", "moved"]) {
    resetState();
    runs.set("ci.yml@publish", { id: 5, head_sha: "publish", status: "completed", conclusion: "success" });
    runs.set("ci.yml@fresh", { id: 101, head_sha: reason === "other-sha" ? "other" : "publish", status: "completed",
      conclusion: reason === "failure" || reason === "cancelled" ? reason : "success" });
    omitRunId = reason === "no-id";
    if (reason === "moved") branchHeads.set("master", "other");
    const r = await gate(["--run-full"], { CI_GATE_TIMEOUT_MIN: "0.01", CI_GATE_POLL_SEC: "0.1" });
    assert.equal(r.code, 1, `${reason}: ${r.out}`);
    if (reason === "moved") assert.deepEqual(dispatchLog, []);
    else if (reason === "no-id") assert.match(r.out, /workflow_run_id/);
    else assert.ok(checkedIds.includes(101), r.out);
  }
});

test("DevOS: только новый тег запускает выпуск из master, без PR и пропуска проверок", () => {
  const workflows = path.resolve(import.meta.dirname, "../.github/workflows");
  const release = readFileSync(path.join(workflows, "release.yml"), "utf8").replaceAll("\r\n", "\n");
  assert.match(release, /push:\n    tags: \['devos-v\*'\]/);
  assert.match(release, /github\.event\.created && !github\.event\.deleted && !github\.event\.forced/);
  assert.match(release, /gh workflow run release\.yml .*--ref master/);
  assert.match(release, /github\.actor == 'github-actions\[bot\]' && github\.ref == 'refs\/heads\/master'/);
  assert.doesNotMatch(release, /pull_request|\/pulls|git (?:tag|push)|EXTRA_MATCH_SHAS|skip_ci|continue-on-error/);
  const steps = ["check-devos-release.mjs", "sync-codex-plugin-version.mjs --check", "release-ci-gate.mjs --run-full",
    "release:\n    needs: ci", "environment: devos-npm", "npm run typecheck", "npm test", "BILI_DATA_CHANNEL=main npm run build",
    "node scripts/stage-devos.mjs", "npm pack --dry-run", "check-devos-release.mjs", "working-directory: tmp/devos-package",
    "npm publish --tag latest --access public --provenance --ignore-scripts", "plugin-published", "--verify-tag"];
  let pos = -1;
  for (const step of steps) {
    pos = release.indexOf(step, pos + 1);
    assert.ok(pos >= 0, `Нет обязательного шага или нарушён порядок: ${step}`);
  }
  for (const name of ["release-manual", "release-bugfix", "release-kernel", "release-notes", "advisories", "dist-tag-cleanup", "blog-discussions"]) {
    const body = readFileSync(path.join(workflows, `${name}.yml`), "utf8");
    assert.match(body, /^    if: .*github\.repository == 'ranxianglei\/billion-context'/m, name);
  }
});

test("DevOS: без внешнего Codex релиз завершается ошибкой, обычный запуск может пропустить тест", t => {
  const script = readFileSync(path.resolve(import.meta.dirname, "../.github/workflows/ci-e2e.yml"), "utf8");
  assert.match(script, /REQUIRE_UPSTREAM: \$\{\{ inputs\.require_upstream \}\}/);
  assert.doesNotMatch(script, /cp -r tmp\/e2e-codex-|path: tmp\/e2e-codex-/, 'не публиковать профиль Codex с конфигурацией endpoint');
  const guard = script.split("- name: Gate on E2E upstream secrets")[1].split("- uses: actions/checkout")[0].split("run: |")[1];
  if (process.platform !== "linux") return t.diagnostic("Выполнение шага Bash проверяется на Linux");
  for (const [required, url, key, status] of [["true", "", "x", 1], ["true", "x", "", 1], ["true", "x", "x", 0], ["false", "", "", 0]] as const) {
    const r = spawnSync("bash", ["-e", "-c", guard], { env: { PATH: process.env.PATH, GITHUB_ENV: "/dev/null",
      E2E_UPSTREAM_URL: url, E2E_UPSTREAM_KEY: key, REQUIRE_UPSTREAM: required } });
    assert.equal(r.status, status, r.stderr.toString());
  }
});

test("DevOS: версия, тег, событие, HEAD и удалённый master должны совпадать", t => {
  const dir = mkdtempSync(path.join(tmpdir(), "devos-release-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Все ссылки и коммиты теста живут в отдельном локальном репозитории без сети.
  const git = (...args: string[]) => execFileSync("git", ["-C", dir, ...args], { encoding: "utf8" }).trim();
  git("init", "-q", "-b", "master");
  git("config", "user.name", "CI");
  git("config", "user.email", "ci@example.invalid");
  git("config", "commit.gpgSign", "false");
  git("config", "tag.gpgSign", "false");
  git("remote", "add", "origin", ".");
  writeFileSync(path.join(dir, "package.json"), JSON.stringify({ version: "1.2.3" }));
  git("add", "package.json");
  git("commit", "-qm", "candidate");
  const sha = git("rev-parse", "HEAD");
  const tag = "devos-v1.2.3";
  // Повторяем вызов из workflow с подменой только проверяемых полей.
  const check = (env: Record<string, string> = {}) => spawnSync(process.execPath, [path.join(path.dirname(SCRIPT), "check-devos-release.mjs")], {
    cwd: dir, encoding: "utf8", env: { ...process.env, GITHUB_REF: "refs/heads/master", GITHUB_SHA: sha, RELEASE_SHA: sha, RELEASE_TAG: tag, ...env },
  });
  assert.equal(check().status, 1, "отсутствующий тег");
  git("tag", tag);
  const ok = check();
  assert.equal(ok.status, 0, ok.stderr);
  assert.equal(ok.stdout.trim(), "version=1.2.3");
  git("tag", "-a", "-f", tag, "-m", "annotated");
  assert.equal(check().status, 0, "аннотированный тег указывает на тот же коммит");
  for (const other of ["devos-v1.2.4", "v1.2.3", "devos-v1.2.3-rc.1", "devos-v0.0.1"]) {
    git("tag", other);
    assert.equal(check({ RELEASE_TAG: other }).status, 1, other);
  }
  assert.equal(check({ GITHUB_REF: "refs/heads/develop" }).status, 1);
  assert.equal(check({ RELEASE_SHA: "0".repeat(40) }).status, 1);
  assert.equal(check({ GITHUB_SHA: "0".repeat(40) }).status, 1);
  git("commit", "--allow-empty", "-qm", "next");
  const next = git("rev-parse", "HEAD");
  assert.equal(check({ GITHUB_SHA: next, RELEASE_SHA: next }).status, 1, "тег на другом коммите");
  git("checkout", "-q", "--detach", sha);
  assert.equal(check().status, 1, "master уже переместился");
});

let port = 0;
test.before(async () => {
  mock.listen(0, "127.0.0.1");
  await once(mock, "listening");
  port = (mock.address() as { port: number }).port;
});
test.after(async () => {
  await new Promise((done) => mock.close(done));
});
