import "./preload-test-env.mjs";
import assert from "node:assert/strict";
import { on, once } from "node:events";
import http from "node:http";
import { test } from "node:test";
import { defaultConfig } from "acp-kernel";
import WebSocket, { WebSocketServer } from "ws";
import { createEnvelopeAttach } from "../src/agent/envelope-attach.ts";
import { _setStoreForTest, SessionStore } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { startServer } from "../src/server.ts";
import { scanAnchorTags } from "../src/server/egress-anchor.ts";
import { closeServers } from "./server-close-guard.ts";

const model = "gpt-6.3-astra";
const contextWindow = 1_000_000;
const ceiling = 128_000;
const additionalTools = { type: "additional_tools", tools: [{ type: "function", name: "probe_tool", parameters: { type: "object", properties: {} } }] };
const firstUser = { role: "user", content: "first question" };

async function originOf(server: http.Server) {
    if (!server.listening) await once(server, "listening");
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    return `http://127.0.0.1:${addr.port}`;
}

test("DSH / Codex Responses: бюджет на выходе прокси с включённым egress", async (t) => {
    process.env.NODE_ENV = "test";
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    setRegistryForTest({});
    const store = new SessionStore({ dir: process.env.BILI_SESSIONS_DIR, enabled: true });
    _setStoreForTest(store);
    const received: Array<{ max_output_tokens: number; input: unknown[]; store: boolean }> = [];
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => chunks.push(chunk));
        req.on("end", () => {
            received.push(JSON.parse(Buffer.concat(chunks).toString("utf8")));
            const id = received.length;
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({
                id: `resp_${id}`, object: "response", model, status: "completed",
                output: [{ type: "message", role: "assistant", id: `msg_${id}`, status: "completed", content: [{ type: "output_text", text: `answer ${id}` }] }],
                usage: { input_tokens: 100, output_tokens: 2, total_tokens: 102 },
            }));
        });
    });
    const servers = [upstream];
    t.after(async () => {
        try { await closeServers(servers, "dsh-responses-budget"); }
        finally { store.closeQuietly(); }
    });
    upstream.listen(0, "127.0.0.1");
    const origin = await originOf(upstream);
    const proxy = await startServer({
        port: 0, host: "127.0.0.1", upstream: origin, routes: { [origin]: { proxy: "" } },
        modelContextLimit: contextWindow, kernelConfig: defaultConfig(contextWindow),
        compress: { injectTool: false, injectNudge: false }, promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session", log: false, debug: false, passthrough: false,
        autoUpdate: false, advisoryCheck: false, releaseNotesCheck: false, mitm: { enabled: false, domains: [] },
    });
    servers.push(proxy);
    const url = `${await originOf(proxy)}/bili/${origin}/backend-api/codex/responses`;
    const envelope = createEnvelopeAttach();

    async function send(sid: string, input: unknown[], purpose = "conversation") {
        const main = purpose === "conversation";
        const body = { model, input, store: false, stream: false, max_output_tokens: 1024 };
        const wire = main ? envelope.attach(body, sid, () => undefined) : body;
        assert.ok(wire && Array.isArray(wire.input));
        assert.equal(wire.max_output_tokens, 1024);
        assert.ok(!("tools" in wire));
        const index = received.length;
        const res = await fetch(url, {
            method: "POST", body: JSON.stringify(wire), signal: AbortSignal.timeout(15_000),
            headers: {
                "content-type": "application/json", originator: "pi", "chatgpt-account-id": "test-account",
                "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": purpose,
                "x-bili-plugin-model": model, "x-bili-plugin-context-window": String(contextWindow),
                "x-bili-plugin-max-output": String(ceiling), ...(main ? { "x-bili-plugin-agent": "main" } : {}),
            },
        });
        const text = await res.text();
        assert.equal(res.status, 200, text.slice(0, 500));
        assert.equal(received.length, index + 1);
        return { sent: wire.input, upstream: received[index], output: (JSON.parse(text) as { output: unknown[] }).output };
    }

    await t.test("additional_tools без верхнеуровневых tools: первый ход и продолжение по якорю", async () => {
        const sid = "dsh-budget-main";
        const input = [additionalTools, { role: "developer", content: "Test agent" }, firstUser];
        const first = await send(sid, input);
        const next = await send(sid, [...input, ...first.output, { role: "user", content: "next question" }]);
        assert.equal(scanAnchorTags(JSON.stringify(next.sent)).length, 1, "продолжение должно содержать якорь ответа прокси");
        assert.doesNotMatch(JSON.stringify(next.sent), /first question/, "клиент должен отсечь историю перед якорем");
        for (const { upstream } of [first, next]) {
            assert.equal(upstream.store, false);
            assert.deepEqual(upstream.input[0], additionalTools);
        }
        assert.deepEqual([first.upstream.max_output_tokens, next.upstream.max_output_tokens], [ceiling, ceiling]);
    });

    await t.test("вспомогательные запросы и основной ход без инструментов сохраняют 1024", async () => {
        const sid = "dsh-budget-control";
        const title = await send(sid, [{ role: "user", content: "Generate a session title" }], "session-title");
        const auxiliary = await send(sid, [additionalTools, firstUser], "auto-review");
        const plain = await send(sid, [firstUser]);
        assert.equal(title.upstream.max_output_tokens, 1024);
        assert.equal(auxiliary.upstream.max_output_tokens, 1024);
        assert.equal(plain.upstream.max_output_tokens, 1024);
    });

    await t.test("WebSocket подписки Codex: response.create передаёт восстановленный лимит", async () => {
        const sid = "dsh-budget-ws";
        const ws = new WebSocketServer({ server: upstream });
        const packets: Array<{ max_output_tokens: number; input: unknown[] }> = [];
        ws.on("connection", socket => socket.on("message", data => {
            packets.push(JSON.parse(data.toString()));
            const response = { id: "resp_ws", object: "response", model, status: "completed",
                output: [{ type: "message", id: "msg_ws", role: "assistant", status: "completed", content: [{ type: "output_text", text: "ok" }] }],
                usage: { input_tokens: 600239, output_tokens: 2, total_tokens: 600241 } };
            socket.send(JSON.stringify({ type: "response.completed", response }));
        }));
        const peer = new WebSocket(url.replace(/^http/, "ws"), { headers: {
            "openai-beta": "responses_websockets=2026-02-06", originator: "pi", "chatgpt-account-id": "test-account",
            "session-id": sid, "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid,
            "x-bili-plugin-purpose": "conversation", "x-bili-plugin-agent": "main", "x-bili-plugin-model": model,
            "x-bili-plugin-context-window": String(contextWindow), "x-bili-plugin-max-output": String(ceiling),
        } });
        try {
            const signal = AbortSignal.timeout(10000);
            await once(peer, "open", { signal });
            const replies = on(peer, "message", { signal });
            peer.send(JSON.stringify({ type: "response.create", stream: true, store: false, model, max_output_tokens: 1024,
                input: [additionalTools, { role: "developer", content: "Test agent" }, firstUser] }));
            for await (const [frame] of replies) {
                const event = JSON.parse(String(frame));
                if (event.type === "response.completed") break;
                assert.ok(!["error", "response.incomplete", "response.failed"].includes(event.type), String(frame).slice(0, 400));
            }
            assert.equal(packets.length, 1);
            assert.equal(packets[0].max_output_tokens, ceiling);
            assert.deepEqual(packets[0].input[0], additionalTools);
        } finally {
            peer.terminate();
            for (const socket of ws.clients) socket.terminate();
            ws.close();
        }
    });
});
