import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { defaultConfig } from "acp-kernel";
import WebSocket, { WebSocketServer } from "ws";
import { _resetRegisterForTest, _stateToolsReadyForTest, apply, type PluginContext } from "../src/agent/dsh-native.ts";
import { createEnvelopeAttach, zipWireEntries } from "../src/agent/envelope-attach.ts";
import { recordContextObservation } from "../src/cache-ledger.ts";
import type { ProxyOptions } from "../src/config.ts";
import { _setStoreForTest, SessionStore } from "../src/persist.ts";
import { _resetPluginStateForTest } from "../src/plugin.ts";
import { _setForTest } from "../src/registry.ts";
import { ResponsesWsUpstream } from "../src/responses-ws.ts";
import { startServer } from "../src/server.ts";
import { scanAnchorTags } from "../src/server/egress-anchor.ts";
import { RESPONSES_REANCHOR_KEY } from "../src/server/responses-delta-lane.ts";
import { THREADS_REANCHOR_KEY } from "../src/server/threads-lane.ts";
import { _resetSessionsForTest, getSession, markDirty } from "../src/session.ts";
import { closeServers } from "./server-close-guard.ts";

const root = mkdtempSync(join(tmpdir(), "bili-dsh-fold-"));
process.env.NODE_ENV = "test";
for (const key of ["DSH_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME"]) process.env[key] = root;
process.env.BILI_CONFIG_FILE = join(root, "isolated.json");
process.env.BILI_STORAGE_UNIFIED = "full";
test.after(() => rmSync(root, { force: true, recursive: true }));
const summary = "Сохранены цели и ограничения задачи. Содержимое больших тестовых сообщений больше не требуется для дальнейшей работы.";

async function originOf(server: http.Server) {
    if (!server.listening) await once(server, "listening");
    const addr = server.address();
    assert(addr && typeof addr !== "string");
    return `http://127.0.0.1:${addr.port}`;
}

// Настоящие HTTP, ядро и SQLite. Подменены только поставщик модели и службы DSH.
async function fixture(egress: boolean, incremental = false) {
    const dir = mkdtempSync(join(root, "run-"));
    process.env.BILI_ROLLOUT_EGRESS_PLANE = egress ? "1" : "0";
    _resetSessionsForTest();
    _resetPluginStateForTest();
    _setForTest({});
    const store = new SessionStore({ dir, enabled: true, debounceMs: 15 });
    _setStoreForTest(store);
    let lastBody = "";
    const upstream = http.createServer((req, res) => {
        let body = "";
        req.on("data", c => { body += c; });
        req.on("end", () => {
            lastBody = body;
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({ id: "test", object: "chat.completion", choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 2, total_tokens: 12 } }));
        });
    });
    upstream.listen(0, "127.0.0.1");
    const url = await originOf(upstream);
    const server = await startServer({ port: 0, host: "127.0.0.1", upstream: url, routes: { [url]: { models: { wide: { context: 1_000_000 } } } },
        modelContextLimit: 1_000_000, kernelConfig: defaultConfig(1_000_000, { preserveRecentMessages: 3, preserveRecentTokens: 0 }),
        compress: { injectTool: false, injectNudge: false, preserveRecentMessages: 3, preserveRecentTokens: 0 },
        promptCache: { routing: "auto" }, sessionHeader: "x-acp-session", log: false, debug: false, passthrough: false,
        autoUpdate: false, advisoryCheck: false, releaseNotesCheck: false, mitm: { enabled: false, domains: [] } } as ProxyOptions);
    const base = await originOf(server);
    const sid = `session-test-${egress}`;
    const messages = Array.from({ length: 30 }, (_, i) => ({ role: i % 2 ? "assistant" : "user", content: `source-${i}: ${"example sample ".repeat(220)}` }));
    const envelope = createEnvelopeAttach();
    const send = async (tail = false) => {
        const history = tail ? [...messages, { role: "user", content: "new user message" }] : messages;
        const payload = { model: tail ? "narrow" : "wide", stream: false, max_tokens: 1024, messages: history, biliMsgIds: history.map((_, i) => `d${i}`) };
        const wire = incremental ? envelope.attach(payload, sid, () => zipWireEntries(history, payload.biliMsgIds)) : payload;
        assert.ok(wire && Array.isArray(wire.messages));
        if (incremental && tail) assert.equal(wire.messages.length, 2, "DSH отправляет только последний ответ с якорем и новую реплику");
        const res = await fetch(`${base}/v1/chat/completions`, { method: "POST",
            headers: { "content-type": "application/json", "x-acp-session": sid, "x-bili-plugin": "dsh", "x-bili-plugin-purpose": "conversation", "x-bili-plugin-conversation": sid },
            body: JSON.stringify(wire) });
        const response = await res.text();
        assert.equal(res.status, 200, response.slice(0, 400));
        if (egress) {
            const reply = JSON.parse(response).choices[0].message;
            assert.equal(scanAnchorTags(reply.reasoning_content).length, 1);
            assert.equal(scanAnchorTags(reply.content).length, 0);
            messages.push(reply);
        }
        return lastBody;
    };
    const plan = async (args: Record<string, unknown> = {}, headers: Record<string, string> = {}) => {
        const res = await fetch(`${base}/__bili/plugin/dsh-fold`, { method: "POST", headers: { "content-type": "application/json", "x-bili-dsh-fold": "1", ...headers },
            body: JSON.stringify({ conversationId: sid, budget: 4000, target: 6000, ...args }) });
        const raw = await res.text();
        return { status: res.status, data: (raw ? JSON.parse(raw) : {}) as { revision?: string; chunks?: string[]; tokens: number; applied?: boolean; done?: boolean; exhausted?: boolean; code?: string } };
    };
    return { sid, base, plan, send, store, close: async () => {
        _resetRegisterForTest(undefined);
        await closeServers([server, upstream], "dsh-fold");
        store.closeQuietly();
    } };
}

for (const egress of [true, false]) test(`DSH: безопасное сжатие, проверка версии и повторная отправка (egress=${egress})`, { timeout: 20000 }, async () => {
    const f = await fixture(egress);
    try {
        await f.send();
        const session = getSession(f.sid);
        assert.equal(session.metadata.pluginAgent, "dsh");
        assert.equal(session.metadata.egressAuthority === true, egress);
        assert.equal((await f.plan({ conversationId: "missing" })).status, 404);
        assert.equal((await f.plan({ target: -1 })).status, 400);
        assert.equal((await f.plan({ budget: 1 })).status, 400);
        const check = await f.plan({ budget: 0 });
        assert.equal(check.data.done, false);
        assert.equal(check.data.chunks, undefined);
        assert.equal((await f.plan({ budget: 0, target: 200_000 })).data.done, true);
        const pinned = await f.plan({ target: 256 });
        assert.equal(pinned.data.exhausted, true, "не тратить квоту, если одно закреплённое сообщение превышает цель");
        assert.equal(pinned.data.chunks, undefined);
        assert.equal((await f.plan({}, { origin: f.base })).status, 403);
        assert.equal((await f.plan({}, { "x-bili-dsh-fold": "0" })).status, 403);
        recordContextObservation(session, 1_114_269, "estimate");
        assert.equal((await f.plan({ target: 200_000 })).data.done, true, "не смешивать посимвольную верхнюю границу и токены");
        const first = await f.plan();
        assert.equal(first.status, 200, first.data.code);
        assert.ok(first.data.revision && first.data.chunks?.length, JSON.stringify(first.data).slice(0, 300));
        assert.doesNotMatch(first.data.chunks.join(""), /source-29/);
        assert.equal((await f.plan({ summary: "short", revision: first.data.revision })).status, 422);
        markDirty(session);
        assert.equal((await f.plan({ summary, revision: first.data.revision })).status, 409);
        assert.equal(session.state.blocks.length, 0);
        const current = await f.plan();
        const saved = await f.plan({ summary, revision: current.data.revision });
        assert.equal(saved.status, 200, saved.data.code);
        assert.ok(saved.data.applied && saved.data.tokens < current.data.tokens);
        assert.equal((await f.plan({ summary, revision: current.data.revision })).status, 409);
        assert.equal(session.state.blocks.length, 1);
        if (egress) assert.equal(f.store.egressOpLogStore()?.egressBlockView(f.sid).size, 1);
        const cold = await f.store.loadAsync(f.sid);
        assert.ok(cold?.state.blocks.some(b => b.active && b.summary === summary), "резюме доступно из хранилища до следующей генерации");
        assert.ok(cold?.blockContents.get(session.state.blocks[0]!.blockId)?.full.text.includes("source-3:"), "хранилище сохранило оригиналы для decompress");
        const next = await f.plan();
        assert.equal(next.data.tokens, saved.data.tokens, "прогресс измерен по фактическому представлению после сжатия");
        assert.ok(next.data.tokens < current.data.tokens, `${next.data.tokens} >= ${current.data.tokens}`);
        const sent = await f.send(true);
        assert.ok(sent.includes(summary), sent.slice(0, 200));
        assert.ok(sent.includes("source-29") && sent.includes("new user message"));
        assert.ok(!sent.includes("source-3:"));
    } finally { await f.close(); }
});

test("DSH: /compact сохраняет резюме и выданный якорь для инкрементального запроса", { timeout: 20000 }, async () => {
    const f = await fixture(true, true);
    try {
        await f.send();
        const session = getSession(f.sid);
        assert.equal(session.metadata.pluginAgent, "dsh");
        const db = f.store.egressOpLogStore()!;
        const reply = db.egressStateView(f.sid).filter(r => r.direction === "res");
        assert.ok(reply.length > 0);
        const plan = await f.plan();
        assert.ok(plan.data.revision, plan.data.code);
        const saved = await f.plan({ summary, revision: plan.data.revision });
        assert.equal(saved.data.applied, true, saved.data.code);
        const rows = db.egressStateView(f.sid);
        assert.deepEqual(rows.filter(r => r.direction === "res"), reply, "последний ответ сохраняет байты и rid");
        const carriers = rows.filter(r => r.type === "acp_summary");
        assert.equal(carriers.length, 1);
        assert.ok(carriers[0]!.bytes.includes(summary));
        assert.equal(session.state.blocks[0]!.carrierRid, carriers[0]!.rid);
        assert.ok(!rows.some(r => r.bytes.includes("source-3:")), "исходные строки исключены из активного представления");
        assert.equal(f.store.getSessionExt(f.sid, THREADS_REANCHOR_KEY), true);
        assert.equal(f.store.getSessionExt(f.sid, RESPONSES_REANCHOR_KEY), true);
        const sent = await f.send(true);
        assert.equal(sent.split(summary).length - 1, 1, "модель получила ровно одну копию резюме");
        assert.ok(sent.includes("source-29") && sent.includes("new user message"));
        assert.ok(!sent.includes("source-3:"));
    } finally { await f.close(); }
});

test("DSH: /compact отменяет запись при нечитаемом последнем ответе", { timeout: 20000 }, async t => {
    const f = await fixture(true, true);
    try {
        await f.send();
        const plan = await f.plan();
        assert.ok(plan.data.revision, plan.data.code);
        const db = f.store.egressOpLogStore()!;
        const read = db.egressStateView.bind(db);
        const original = read(f.sid);
        assert.ok(original.some(r => r.direction === "res"));
        t.mock.method(db, "egressStateView", (sid: string) => read(sid).map(r => r.direction === "res" ? { ...r, bytes: "{" } : r));
        const result = await f.plan({ summary, revision: plan.data.revision });
        assert.equal(result.status, 500);
        assert.equal(result.data.code, "DSH_FOLD_FAILED");
        assert.equal(getSession(f.sid).state.blocks.length, 0);
        assert.equal(db.egressBlockView(f.sid).size, 0);
        assert.deepEqual(read(f.sid), original);
    } finally { await f.close(); }
});

// Эмуляция хоста вызывает тот же обработчик agent/request, что и агент DSH.
test("DSH: переключение до смены заголовка, сброс 1M, команда и выбор модели", { timeout: 30000 }, async () => {
    const f = await fixture(true);
    try {
        await f.send();
        process.env.BILLION_CONTEXT_PROXY = f.base;
        _resetRegisterForTest(f.base);
        const commands = new Map<string, Parameters<PluginContext["commands"]["register"]>[0]>();
        const listeners = new Map<string, (...args: unknown[]) => unknown>();
        const calls: string[] = [];
        const previous = { provider: "codex", model: "wide", contextWindow: 1_000_000 };
        const session = { id: f.sid, requestContext: () => previous };
        const agent = { session, runMaintenance: async <T>(run: (signal: AbortSignal) => Promise<T>) => run(new AbortController().signal) };
        let extended = true;
        let complete = false;
        const ctx: PluginContext = {
            commands: { register: c => commands.set(c.name, c) }, tools: { register: () => {} }, agents: { currentInitiator: () => agent },
            on: (name, fn) => { listeners.set(name, fn as (...args: unknown[]) => unknown); },
            inject: (names, fn) => { if (names.includes("llm") || names.includes("settings")) fn(ctx); },
            settings: { describe: () => [{ ns: "locale", value: { preference: "ru-RU" } }] },
            agentDefaultModel: { currentSelection: () => previous },
            llm: {
                resolveModelInfo: async (_, model) => ({ context: { contextWindow: model === "wide" && extended ? 1_000_000 : model === "small" ? 32_000 : 16_000 }, defaultMaxTokens: 4000 }),
                stream: async function* (options) {
                    calls.push(`${options.provider}/${options.model}`);
                    assert.equal(options.purpose, "bili-summary");
                    assert.equal(options.sessionId, `${f.sid}:bili-summary`);
                    assert.ok(options.messages[0].content[0].text.includes("source-"));
                    yield { type: "text-delta", index: 0, text: "temporary" };
                    yield { type: "block-end", index: 0, block: { type: "text", text: summary } };
                    yield { type: "finish", index: 0, reason: { kind: complete ? "stop" : "error" } };
                },
            },
        };
        await apply(ctx);
        await _stateToolsReadyForTest();
        assert.match(commands.get("acp")!.description, /контекста/);
        assert.match(commands.get("acp-cache")!.description, /кэша/);
        assert.match(commands.get("compact")!.description, /Сжать историю/);
        const change = async (model: string) => listeners.get("agent/request")!({ agent, signal: new AbortController().signal }, () => ({ provider: "codex", model }));
        const command = (rawInput: string) => commands.get("compact")!.handler({ agent, rawInput });
        assert.deepEqual(await change("wide"), { provider: "codex", model: "wide" });
        assert.equal(calls.length, 0);
        assert.equal((await command("junk")).kind, "error");
        assert.match((await command("200k")).text, /Сжато блоков: 0/);
        await assert.rejects(change("narrow"), { code: "MODEL_SWITCH_COMPACTION_FAILED" });
        assert.deepEqual(calls, ["codex/wide"]);
        assert.equal(getSession(f.sid).state.blocks.length, 0);
        assert.equal((await command("model local/small")).kind, "success");
        const incomplete = await command("8k");
        assert.equal(incomplete.kind, "error");
        assert.match(incomplete.text, /не завершила резюме/);
        assert.equal(calls.at(-1), "local/small");
        assert.equal((await command("model auto")).kind, "success");
        extended = false;
        listeners.get("llm/models-updated")!("codex");
        complete = true;
        const before = calls.length;
        assert.deepEqual(await change("wide"), { provider: "codex", model: "wide" });
        assert.ok(calls.length > before && calls.slice(before).every(r => r === "codex/wide"));
        const active = getSession(f.sid).state.blocks.filter(b => b.active);
        assert.ok(active.length > 1, "переход на меньшее окно требует нескольких последовательных сжатий");
        const carriers = f.store.egressOpLogStore()!.egressStateView(f.sid).filter(r => r.type === "acp_summary");
        assert.equal(carriers.length, active.length);
        for (const block of active) {
            const carrier = carriers.find(r => r.rid === block.carrierRid);
            assert.ok(carrier, `в журнале отсутствует резюме блока ${block.blockId}`);
            assert.equal(carrier.msgid, `acp_summary_${block.blockId}`);
            assert.ok(JSON.parse(carrier.bytes).text.includes(block.summary));
        }
        assert.equal((await command("200k")).kind, "success");
    } finally { await f.close(); }
});

test("DSH: при обрыве Codex до первого события прокси отдаёт служебный ответ через SSE", { timeout: 15000 }, async () => {
    const f = await fixture(true);
    let wsCalls = 0;
    const requests: { body: string; headers: http.IncomingHttpHeaders }[] = [];
    const upstream = http.createServer((req, res) => {
        let body = "";
        req.on("data", c => { body += c; });
        req.on("end", () => {
            requests.push({ body, headers: req.headers });
            res.writeHead(200, { "content-type": "text/event-stream", connection: "close" });
            const item = { type: "message", id: "msg_1", role: "assistant", status: "completed", content: [{ type: "output_text", text: summary }] };
            const response = { id: "resp_1", object: "response", status: "completed", output: [item], usage: { input_tokens: 300, output_tokens: 28, total_tokens: 328 } };
            res.end(`event: response.completed\ndata: ${JSON.stringify({ type: "response.completed", response })}\n\n`);
        });
    });
    const ws = new WebSocketServer({ server: upstream });
    ws.on("connection", peer => peer.on("message", () => { wsCalls++; peer.terminate(); }));
    upstream.listen(0, "127.0.0.1");
    const sid = `${f.sid}:bili-summary`;
    const peer = new WebSocket(`${f.base.replace(/^http/, "ws")}/bili/${await originOf(upstream)}/v1/responses`, { headers: {
        "openai-beta": "responses_websockets=2026-02-06", originator: "pi", "chatgpt-account-id": "test", "x-client-request-id": "test",
        "session-id": sid, "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": "bili-summary",
    } });
    try {
        await once(peer, "open");
        const reply = once(peer, "message", { signal: AbortSignal.timeout(8000) });
        peer.send(JSON.stringify({ type: "response.create", stream: true, model: "wide", input: [{ role: "user", content: "Summarize this fragment" }] }));
        const [raw] = await reply;
        const frame = JSON.parse(String(raw));
        assert.equal(frame.type, "response.completed", String(raw).slice(0, 400));
        assert.equal(frame.response.output[0].content[0].text, summary);
        assert.equal(wsCalls, 1);
        assert.equal(requests.length, 1);
        assert.equal(requests[0].headers["openai-beta"], "responses=experimental");
        assert.equal(requests[0].headers.accept, "text/event-stream");
        assert.ok(!requests[0].body.includes("previous_response_id"));
        assert.equal(JSON.parse(requests[0].body).stream, true);
    } finally {
        peer.terminate();
        for (const socket of ws.clients) socket.terminate();
        ws.close();
        await closeServers([upstream], "dsh-fallback");
        await f.close();
    }
});

for (const mode of ["summary", "normal", "partial", "size"] as const) test(`Codex: переход WS → SSE только до первого события резюме (${mode})`, { timeout: 10000 }, async () => {
    const requests: Record<string, unknown>[] = [];
    const server = http.createServer((req, res) => {
        let body = "";
        req.on("data", c => { body += c; });
        req.on("end", () => {
            requests.push(JSON.parse(body) as Record<string, unknown>);
            res.writeHead(200, { "content-type": "text/event-stream", connection: "close" });
            res.end('event: response.completed\ndata: {"type":"response.completed","response":{"id":"ok","output":[]}}\n\n');
        });
    });
    const ws = new WebSocketServer({ server });
    ws.on("connection", peer => peer.on("message", () => {
        if (mode === "partial") peer.send('{"type":"response.created","response":{"id":"partial","output":[]}}', () => peer.terminate());
        else if (mode === "size") peer.close(1009, "too large");
        else peer.terminate();
    }));
    server.listen(0, "127.0.0.1");
    const transport = new ResponsesWsUpstream(() => {}, undefined, undefined, true);
    try {
        const url = `${await originOf(server)}/responses`;
        const call = async () => (await transport.fetch(url, { method: "POST", summaryRequest: mode !== "normal", body: JSON.stringify({ model: "test", input: [{ role: "user", content: "summary" }], stream: true }) })).text();
        if (mode === "summary") {
            assert.match(await call(), /response.completed/);
            assert.deepEqual(requests, [{ model: "test", input: [{ role: "user", content: "summary" }], stream: true }]);
        } else {
            await assert.rejects(call());
            assert.equal(requests.length, 0);
        }
    } finally {
        transport.close();
        for (const peer of ws.clients) peer.terminate();
        ws.close();
        await closeServers([server], "dsh-ws");
    }
});
