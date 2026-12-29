import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import test from "node:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defaultConfig } from "acp-kernel";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _resetPluginStateForTest, resolveConversation } from "../src/plugin.ts";
import { _resetSessionsForTest } from "../src/session.ts";
import { _setForTest } from "../src/registry.ts";
import { resetToolRingForTest } from "../src/tool-ring.ts";

// #388/#2157 follow-up: side requests under a PUBLIC-FORK child must ride the
// #388 passthrough, never the full pipeline. #2157 keyed side requests
// verbatim (sideRequestLike) but left the lane's !publicForkPrefix veto in
// place, so a full-history-replaying title-gen under an anchored fork child
// ran processTurn on the child's MAIN session: junk turns into the snapshot,
// usage-baseline pollution (#1916 class), stats inflation. Pre-#2157 the same
// request forked onto an isolated `|sub:<fp>` junk session (ugly but clean).
// dsh title-gen is the realistic trigger: the host resends the ENTIRE current
// history plus the title instruction (so the inherited-prefix receipt always
// matches), on the anthropic wire (top-level system, messages replay raw).
process.env.NODE_ENV = "test";
process.env.BILI_STORAGE_UNIFIED = "full";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
const testRoot = mkdtempSync(join(tmpdir(), "bili-fork-side-"));
test.after(() => rmSync(testRoot, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }));
for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"]) process.env[key] = testRoot;

// Запрос статуса фоново обновляет журнал версий и блог; тесту нужен только loopback.
test.beforeEach((t) => {
    assert.ok("mock" in t, "для изоляции сети нужен контекст отдельного теста");
    const localFetch = globalThis.fetch;
    t.mock.method(globalThis, "fetch", async (...args: Parameters<typeof fetch>) => {
        const [input] = args;
        if (new URL(input instanceof Request ? input.url : input).hostname !== "127.0.0.1") throw new Error("offline");
        return localFetch(...args);
    });
});

type Reply = { role: "assistant"; content: Array<{ type: string; text?: string }> };

async function harness() {
    const dir = mkdtempSync(join(testRoot, "run-"));
    for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"]) process.env[key] = dir;
    _resetSessionsForTest();
    _resetPluginStateForTest();
    resetToolRingForTest();
    const store = new SessionStore({ dir: dir + "/sessions", enabled: true, debounceMs: 60000 });
    _setStoreForTest(store);
    _setForTest({});
    const forwarded: Record<string, unknown>[] = [];
    const upstream = await new Promise<{ url: string; close: () => Promise<void> }>((resolve) => {
        const server = http.createServer((req, res) => {
            const chunks: Buffer[] = [];
            req.on("data", (c: Buffer) => chunks.push(c));
            req.on("end", () => {
                forwarded.push(JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>);
                res.writeHead(200, { "content-type": "application/json" });
                res.end(JSON.stringify(req.url?.endsWith("/chat/completions")
                    ? { id: "chat_test", object: "chat.completion", choices: [{ index: 0, message: { role: "assistant", content: "answer" }, finish_reason: "stop" }], usage: { prompt_tokens: 10000, completion_tokens: 10, total_tokens: 10010 } }
                    : { id: "msg_test", role: "assistant", content: [{ type: "text", text: `answer-${forwarded.length}` }], usage: { input_tokens: 10000, output_tokens: 10 } }));
            });
        });
        server.listen(0, "127.0.0.1", () => resolve({ url: `http://127.0.0.1:${(server.address() as { port: number }).port}`, close: async () => { server.close(); await once(server, "close"); } }));
    });
    const proxy = await startServer({ port: 0, host: "127.0.0.1", upstream: upstream.url, routes: { [upstream.url]: { models: { "claude-test": { context: 400000 } } } }, modelContextLimit: 400000, kernelConfig: defaultConfig(400000), compress: { injectTool: true, injectNudge: true, preserveRecentMessages: 1, preserveRecentTokens: 0, minCompressRangeChars: 100 }, promptCache: { routing: "auto" }, sessionHeader: "x-acp-session", log: false, debug: false, passthrough: false, autoUpdate: false, mitm: { enabled: false, domains: [] } } as ProxyOptions);
    await once(proxy, "listening");
    const origin = `http://127.0.0.1:${(proxy.address() as { port: number }).port}`;
    const request = async (path: string, body?: unknown) => {
        const r = await fetch(origin + path, body === undefined ? {} : { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
        const result = await r.json();
        assert.equal(r.status, body === undefined ? 200 : 201, JSON.stringify(result));
        return result;
    };
    const messages = [
        { role: "user", content: "first original ".repeat(250) },
        { role: "assistant", content: "second original ".repeat(250) },
        { role: "user", content: "tail original" },
    ];
    // В DSH основной ход возвращает ответ с якорем и новый хвост, а title повторяет всю историю.
    const dshSend = async (conversationId: string, msgs: unknown[], agent: "main" | "title", system: string, maxTokens = 1024) => {
        const headers: Record<string, string> = { "content-type": "application/json", "x-acp-session": conversationId, "x-bili-plugin": "dsh", "x-bili-plugin-conversation": conversationId, "x-bili-plugin-agent": agent };
        const response = await fetch(`${origin}/bili/${upstream.url}/v1/messages`, { method: "POST", headers, body: JSON.stringify({ model: "claude-test", max_tokens: maxTokens, stream: false, system, messages: msgs }) });
        const text = await response.text();
        assert.equal(response.status, 200, text);
        const reply = JSON.parse(text) as Reply;
        assert.equal(reply.role, "assistant");
        if (agent === "main") assert.ok(reply.content.some((block) => block.text?.includes('dir="res"')), "main response has an egress anchor");
        return { role: reply.role, content: reply.content };
    };
    const snapshot = async (id: string) => {
        const snap = await request(`/__bili/plugin/snapshot?conversationId=${id}`) as { status: string; parentRevision: string; orderedRids: number[] };
        assert.equal(snap.status, "exact");
        assert.ok(snap.parentRevision);
        return snap;
    };
    const forkChild = async (idempotencyKey: string) => {
        const reply = await dshSend("parent", messages, "main", "MAIN OPERATING SYSTEM");
        const parent = await snapshot("parent");
        assert.equal(parent.orderedRids.length, 3);
        const fork = await request("/__bili/plugin/fork", {
            parentConversationId: "parent", childConversationId: "forkchild", idempotencyKey,
            forkPoint: { rid: parent.orderedRids[2] },
        }) as { status: string };
        assert.equal(fork.status, "exact");
        assert.deepEqual((await snapshot("forkchild")).orderedRids, parent.orderedRids);
        return reply;
    };
    const close = async () => {
        proxy.close();
        proxy.closeAllConnections();
        await Promise.all([once(proxy, "close"), upstream.close()]);
        store.closeQuietly();
    };
    return { request, snapshot, forkChild, messages, forwarded, dshSend, close };
}

test("fork-child title-gen rides the #388 passthrough and never pollutes the child's main session", async () => {
    const h = await harness();
    try {
        // 1. fork parent -> child at the full 3-message prefix
        const parentReply = await h.forkChild("fork-title-1");

        // 2. first child MAIN turn (dsh main persona) — anchors the child id with the main system
        const tail = [parentReply, { role: "user", content: "next question" }];
        const childReply = await h.dshSend("forkchild", tail, "main", "MAIN OPERATING SYSTEM", 256);
        const session = resolveConversation("forkchild").session!;
        assert.ok(session, "child session exists");
        assert.ok(session.metadata.publicForkReceipt !== undefined, "fork receipt recorded on the child session");
        const requestsBefore = session.stats.requests;
        assert.equal(requestsBefore, 1);
        const revBefore = (await h.snapshot("forkchild")).parentRevision;
        const statusBefore = await h.request("/__bili/plugin/status?conversationId=forkchild") as { contextTokens: number | null; inputTokens: number };
        assert.ok(statusBefore.inputTokens > 0);
        assert.ok(statusBefore.contextTokens !== null && statusBefore.contextTokens > 0);

        // 3. title-gen under the SAME fork child (dsh side persona), replaying the
        //    FULL current child history + title instruction (realistic dsh shape).
        const titleMessages = [...h.messages, ...tail, childReply, { role: "user", content: "Generate a title." }];
        const upstreamHitsBefore = h.forwarded.length;
        await h.dshSend("forkchild", titleMessages, "title", "You generate short titles.", 1024);
        assert.equal(h.forwarded.length, upstreamHitsBefore + 1, "title request still reaches the upstream");

        const requestsAfter = session.stats.requests;
        const revAfter = (await h.snapshot("forkchild")).parentRevision;
        const statusAfter = await h.request("/__bili/plugin/status?conversationId=forkchild") as { contextTokens: number | null; inputTokens: number };
        assert.equal(requestsAfter, requestsBefore, `title-gen must not count as a fork-child main request (${requestsBefore} -> ${requestsAfter})`);
        assert.equal(revAfter, revBefore, `title-gen must not grow the fork-child session snapshot (${revBefore} -> ${revAfter})`);
        assert.equal(statusAfter.inputTokens, statusBefore.inputTokens, "title-gen must not touch the fork-child usage baseline");
        assert.equal(statusAfter.contextTokens, statusBefore.contextTokens, "title-gen must not touch the fork-child context estimate");
        assert.ok(!JSON.stringify(session.pluginSnapshot).includes("Generate a title."), "title instruction never lands in the child's kernel session");
        const titleForward = h.forwarded.at(-1)! as { messages?: { content: unknown }[] };
        assert.ok(titleForward.messages?.some((m) => JSON.stringify(m.content).includes("Generate a title.")), "the forwarded title request carries the title instruction");

        // 4. the child's NEXT main turn still runs the full pipeline (no over-diversion):
        //    agent=main is never side, so the fork child keeps compressing normally.
        await h.dshSend("forkchild", [childReply, { role: "user", content: "continue working" }], "main", "MAIN OPERATING SYSTEM", 256);
        assert.equal(session.stats.requests, requestsBefore + 1, "the next main turn DOES count as a fork-child main request");
    } finally {
        await h.close();
    }
});

test("an advisory-adopted first request that is a declared side request still rides the #388 passthrough (#3741)", async () => {
    const h = await harness();
    try {
        // 1. fork parent -> child at the full 3-message prefix
        const parentReply = await h.forkChild("fork-title-adopted");
        const revBefore = (await h.snapshot("forkchild")).parentRevision;

        // 2. FIRST child request is a dsh title-gen shape (agent=title) whose replayed history
        //    DRIFTS from the inherited prefix. Pre-#3757 this 409'd forever; now the advisory gate
        //    adopts it — and declared side intent must STILL divert it to the #388 passthrough
        //    (publicForkPrefix stays false on mismatch, so the lane heuristics keep their say).
        const driftedHistory = h.messages.map((m, i) => i === 0 ? { ...m, content: "drifted first message" } : m);
        const titleMessages = [...driftedHistory, parentReply, { role: "user", content: "Generate a title." }];
        const upstreamHitsBefore = h.forwarded.length;
        await h.dshSend("forkchild", titleMessages, "title", "You generate short titles.", 1024);
        assert.equal(h.forwarded.length, upstreamHitsBefore + 1, "adopted side request still reaches the upstream");

        const session = resolveConversation("forkchild").session!;
        assert.ok(session.metadata.publicForkReceipt !== undefined, "fork receipt recorded on the child session");
        assert.equal(session.stats.requests, 0, "a declared side request never counts as a fork-child main request, even when adopted");
        const revAfter = (await h.snapshot("forkchild")).parentRevision;
        assert.equal(revAfter, revBefore, "adopted title-gen must not grow the fork-child session snapshot");
        assert.ok(!JSON.stringify(session.pluginSnapshot).includes("Generate a title."), "title instruction never lands in the child's kernel session");
        const titleForward = h.forwarded.at(-1)! as { messages?: { content: unknown }[] };
        assert.ok(titleForward.messages?.some((m) => JSON.stringify(m.content).includes("Generate a title.")), "the forwarded title request carries the title instruction");

        // 3. the child's first MAIN turn afterwards still runs the full pipeline normally:
        //    the adoption was one-shot advisory signal, not a lane reclassification.
        await h.dshSend("forkchild", [parentReply, { role: "user", content: "continue working" }], "main", "MAIN OPERATING SYSTEM", 256);
        assert.equal(session.stats.requests, 1, "the next main turn counts as a fork-child main request");
    } finally {
        await h.close();
    }
});
