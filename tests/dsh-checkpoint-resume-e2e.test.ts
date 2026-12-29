import "./preload-test-env.mjs";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import http from "node:http";
import { test } from "node:test";
import { defaultConfig } from "acp-kernel";
import WebSocket, { WebSocketServer } from "ws";
import { dropInheritedAnchors } from "../src/agent/dsh-handoff.ts";
import { createEnvelopeAttach } from "../src/agent/envelope-attach.ts";
import { _setStoreForTest, SessionStore } from "../src/persist.ts";
import { prefixAffinity } from "../src/prefix-affinity.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { startServer } from "../src/server.ts";
import { scanAnchorTags } from "../src/server/egress-anchor.ts";
import { peekSession } from "../src/session.ts";
import { closeServers } from "./server-close-guard.ts";

const model = "gpt-6.3-astra";
const contextWindow = 1_000_000;

// Оба сервера получают свободные порты только на loopback.
async function originOf(server: http.Server) {
    if (!server.listening) await once(server, "listening");
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    return `http://127.0.0.1:${addr.port}`;
}

test("DSH / Codex WS: новая контрольная точка не наследует журнал по префиксу", async t => {
    process.env.NODE_ENV = "test";
    process.env.BILI_STORAGE_BACKEND = "sqlite";
    process.env.BILI_SQLITE_AUTO_DOWNLOAD = "0";
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    process.env.BILI_CONFLICT_SCAN = "0";
    setRegistryForTest({});
    const store = new SessionStore({ dir: process.env.BILI_SESSIONS_DIR, enabled: true });
    _setStoreForTest(store);
    const upstream = http.createServer((_req, res) => res.writeHead(404).end());
    const servers = [upstream];
    const ws = new WebSocketServer({ server: upstream });
    t.after(async () => {
        for (const socket of ws.clients) socket.terminate();
        ws.close();
        try { await closeServers(servers, "dsh-checkpoint-resume"); }
        finally { store.closeQuietly(); }
    });
    const packets: string[] = [];
    ws.on("connection", socket => socket.on("message", raw => {
        const n = packets.push(raw.toString());
        const item = { type: "message", id: `msg_${n}`, role: "assistant", status: "completed",
            content: [{ type: "output_text", text: `reply-${n}-marker` }] };
        socket.send(JSON.stringify({ type: "response.output_item.done", output_index: 0, item }));
        socket.send(JSON.stringify({ type: "response.completed", response: {
            id: `resp_${n}`, object: "response", model, status: "completed", output: [item],
            usage: { input_tokens: 100, output_tokens: 2, total_tokens: 102 },
        } }));
    }));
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
    const url = `${(await originOf(proxy)).replace(/^http/, "ws")}/bili/${origin}/backend-api/codex/responses`;
    const ledger = store.egressOpLogStore();
    assert.ok(ledger);

    // Собираем именно output_item.done: якорь приходит отдельным reasoning перед response.completed.
    async function send(sid: string, input: unknown[]) {
        const peer = new WebSocket(url, { headers: {
            "openai-beta": "responses_websockets=2026-02-06", originator: "pi", "chatgpt-account-id": "test-account",
            "session-id": sid.split(":dsh-cp:")[0], "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid,
            "x-bili-plugin-purpose": "conversation",
            "x-bili-plugin-agent": "main", "x-bili-plugin-model": model, "x-bili-plugin-context-window": String(contextWindow),
        } });
        try {
            const signal = AbortSignal.timeout(10_000);
            await once(peer, "open", { signal });
            const replies = on(peer, "message", { signal, close: ["close"] });
            const index = packets.length;
            const output: unknown[] = [];
            peer.send(JSON.stringify({ type: "response.create", stream: true, store: false, model, input }));
            for await (const [frame] of replies) {
                const event = JSON.parse(String(frame));
                assert.ok(!["error", "response.incomplete", "response.failed"].includes(event.type), String(frame));
                if (event.type === "response.output_item.done") output.push(event.item);
                if (event.type === "response.completed") {
                    assert.equal(packets.length, index + 1);
                    return { output, packet: packets[index], responseId: event.response.id as string,
                        messageId: event.response.output[0].id as string, marker: `reply-${index + 1}-marker` };
                }
            }
            assert.fail("WebSocket закрылся до response.completed");
        } finally { peer.terminate(); }
    }

    for (const weak of [false, true]) {
        await t.test(weak ? "слабое совпадение 8/9 (#5608)" : "точное совпадение 9/9 (#1486)", async t => {
            const parent = `session-${randomUUID()}`;
            const control = `session-${randomUUID()}`;
            const checkpoint = `${parent}:dsh-cp:${randomUUID()}`;
            const unrelated = `session-${randomUUID()}`;
            t.after(() => { for (const id of [parent, control, checkpoint, unrelated]) prefixAffinity.forget(id); });
            const history = Array.from({ length: 9 }, (_, i) => ({
                role: i % 2 === 0 ? "user" : "assistant", content: `shared-turn-${i}`,
            }));
            const previous = await send(parent, history);
            const parentRows = ledger.egressStateView(parent);
            const parentReply = parentRows.at(-1);
            assert.ok(parentReply && parentReply.bytes.includes(previous.marker));
            const prefix = history.slice();
            if (weak) prefix[8] = { role: "user", content: "rewritten-turn" };
            const question = { role: "user", content: "checkpoint-question" };

            // Передаём только якорь без ответа: текст и направление res могут прийти лишь из журнала.
            const anchor = previous.output.filter(item => scanAnchorTags(JSON.stringify(item)).length > 0);
            assert.equal(anchor.length, 1);
            assert.ok(!JSON.stringify(anchor).includes(previous.marker));
            await send(control, [...prefix, ...anchor, question]);
            assert.deepEqual(ledger.egressStateView(control).find(row => row.rid === parentReply.rid), parentReply);
            // Иначе более длинная контрольная цепочка затмит родителя при поиске #5608.
            prefixAffinity.forget(control);

            const replay = { input: [...prefix, ...anchor, { role: "user", content: "checkpoint-summary" }, question] };
            assert.equal(dropInheritedAnchors(replay, true), true);
            const { input } = replay;
            assert.equal(scanAnchorTags(JSON.stringify(input)).length, 0);
            const first = await send(checkpoint, input);
            const rows = ledger.egressStateView(checkpoint);
            assert.equal(peekSession(checkpoint)?.metadata.derivedFromSessionId, undefined);
            assert.equal(JSON.parse(first.packet).previous_response_id, undefined);
            const ownSummary = rows.find(row => row.rid === parentReply.rid);
            assert.ok(ownSummary && ownSummary.direction === "req" && ownSummary.bytes.includes("checkpoint-summary"));
            assert.deepEqual(rows.filter(row => row.rid !== 0).map(row => row.rid), Array.from({ length: input.length + 1 }, (_, i) => i + 1));
            assert.ok(rows.at(-1)?.bytes.includes(first.marker));
            const followUp = { role: "user", content: "follow-up-question" };
            const continued = { model, input: [...input, ...first.output, followUp] };
            assert.equal(dropInheritedAnchors(continued, false), false);
            const next = createEnvelopeAttach().attach(continued, checkpoint, () => undefined);
            assert.ok(next && Array.isArray(next.input));
            assert.deepEqual(scanAnchorTags(JSON.stringify(next.input)).map(tag => tag.rid), [rows.at(-1)?.rid]);
            assert.equal(next.input.length, 2, "клиент возвращает только свой якорь и новый вопрос");
            const second = await send(checkpoint, next.input);
            const finalRows = ledger.egressStateView(checkpoint);
            assert.match(first.packet, /checkpoint-summary/);
            assert.match(second.packet, /follow-up-question/);
            const previousId = JSON.parse(second.packet).previous_response_id;
            if (previousId !== undefined) assert.equal(previousId, first.responseId);
            else assert.ok(second.packet.includes(first.marker));
            assert.ok(finalRows.some(row => row.bytes.includes(first.marker)));
            assert.ok(finalRows.at(-1)?.bytes.includes(second.marker));
            for (const data of [first.packet, second.packet, JSON.stringify(rows), JSON.stringify(finalRows)]) {
                for (const foreign of [previous.marker, previous.responseId, previous.messageId]) {
                    assert.ok(!data.includes(foreign), `в контрольную точку попало значение из родительского журнала: ${foreign}`);
                }
                if (weak) assert.doesNotMatch(data, /shared-turn-8/);
            }
            assert.deepEqual(ledger.egressStateView(parent), parentRows);

            // Обратное направление: точка не должна становиться источником автопродолжения другого чата.
            prefixAffinity.forget(parent);
            await send(unrelated, [...input, { role: "assistant", content: "unrelated-answer" }, followUp]);
            assert.equal(peekSession(unrelated)?.metadata.derivedFromSessionId, undefined);
            assert.ok(!JSON.stringify(ledger.egressStateView(unrelated)).includes(first.marker));
        });
    }
});
