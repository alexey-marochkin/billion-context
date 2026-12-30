import "./preload-test-env.mjs";
import assert from "node:assert/strict";
import { once } from "node:events";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { defaultConfig } from "acp-kernel";
import { createEnvelopeAttach } from "../src/agent/envelope-attach.ts";
import { _setStoreForTest, SessionStore } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import {
    coreToResponsesWithToolImages,
    hydrateSessionResponsesSidecars,
    recordSessionResponsesReplyItems,
} from "../src/responses-tool-output.ts";
import { startServer } from "../src/server.ts";
import { rmrf } from "./tmp-rm.ts";
import { closeServers } from "./server-close-guard.ts";

const model = "gpt-6.3-astra";
const contextWindow = 1_000_000;
const ceiling = 128_000;
const additionalTools = {
    type: "additional_tools",
    tools: [{ type: "function", name: "run_cmd", parameters: { type: "object", properties: {} } }],
};

async function originOf(server: http.Server): Promise<string> {
    if (!server.listening) await once(server, "listening");
    const addr = server.address();
    assert.ok(addr && typeof addr !== "string");
    return `http://127.0.0.1:${addr.port}`;
}

test("Responses + egress: сохранение подписанных reasoning и защита от деградации в assistant message", async (t) => {
    process.env.NODE_ENV = "test";
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    setRegistryForTest({});

    const storeDir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-resp-eg-rs-"));
    let store = new SessionStore({ dir: storeDir, enabled: true });
    _setStoreForTest(store);

    const received: Array<{ model?: string; input: Array<Record<string, unknown>>; store?: boolean }> = [];
    let nextOutputFactory: ((reqNum: number) => unknown[]) | undefined;
    const upstream = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => chunks.push(chunk));
        req.on("end", () => {
            const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8"));
            received.push(parsed);
            const id = received.length;
            const output = nextOutputFactory
                ? nextOutputFactory(id)
                : [{ type: "message", role: "assistant", id: `msg_${id}`, status: "completed", content: [{ type: "output_text", text: `ok ${id}` }] }];
            res.writeHead(200, { "content-type": "application/json" });
            res.end(JSON.stringify({
                id: `resp_${id}`,
                object: "response",
                model: parsed.model ?? model,
                status: "completed",
                output,
                usage: { input_tokens: 120, output_tokens: 16, total_tokens: 136 },
            }));
        });
    });

    const servers: http.Server[] = [upstream];
    t.after(async () => {
        try {
            await closeServers(servers, "responses-egress-reasoning");
        } finally {
            store.closeQuietly();
            rmrf(storeDir);
        }
    });

    upstream.listen(0, "127.0.0.1");
    const origin = await originOf(upstream);

    async function bootProxy(): Promise<http.Server> {
        const srv = await startServer({
            port: 0,
            host: "127.0.0.1",
            upstream: origin,
            routes: { [origin]: { proxy: "" } },
            modelContextLimit: contextWindow,
            kernelConfig: defaultConfig(contextWindow),
            compress: { injectTool: true, injectNudge: false },
            promptCache: { routing: "auto" },
            sessionHeader: "x-acp-session",
            log: false,
            debug: false,
            passthrough: false,
            autoUpdate: false,
            advisoryCheck: false,
            releaseNotesCheck: false,
            mitm: { enabled: false, domains: [] },
        });
        servers.push(srv);
        return srv;
    }

    let proxy = await bootProxy();
    let proxyUrl = `${await originOf(proxy)}/bili/${origin}/backend-api/codex/responses`;
    const envelope = createEnvelopeAttach();

    async function send(
        sid: string,
        input: unknown[],
        opts: { account?: string; reqModel?: string } = {},
    ) {
        const reqModel = opts.reqModel ?? model;
        const account = opts.account ?? "acc-primary";
        const body = { model: reqModel, input, store: false, stream: false, max_output_tokens: 1024 };
        const wire = envelope.attach(body, sid, () => undefined);
        assert.ok(wire && Array.isArray(wire.input));
        const idx = received.length;
        const res = await fetch(proxyUrl, {
            method: "POST",
            body: JSON.stringify(wire),
            signal: AbortSignal.timeout(15_000),
            headers: {
                "content-type": "application/json",
                originator: "pi",
                "chatgpt-account-id": account,
                "x-bili-plugin": "dsh",
                "x-bili-plugin-conversation": sid,
                "x-bili-plugin-purpose": "conversation",
                "x-bili-plugin-agent": "main",
                "x-bili-plugin-model": reqModel,
                "x-bili-plugin-context-window": String(contextWindow),
                "x-bili-plugin-max-output": String(ceiling),
            },
        });
        const text = await res.text();
        assert.equal(res.status, 200, text.slice(0, 600));
        assert.equal(received.length, idx + 1);
        return {
            sent: wire.input,
            upstream: received[idx]!,
            output: (JSON.parse(text) as { output: unknown[] }).output,
        };
    }

    const sid = "dsh-resp-reasoning-1";
    const baseInput: unknown[] = [
        additionalTools,
        { role: "developer", content: "System instructions" },
        { role: "user", content: "Run build" },
    ];

    // Ход 1: модель возвращает зашифрованный reasoning без summary (canonicalOpaqueSeed),
    // reasoning с текстовым summary и парный вызов инструмента fc_1.
    nextOutputFactory = () => [
        { type: "reasoning", id: "rs_opaque_1", encrypted_content: "ENC_BLOB_OPAQUE_1", summary: [] },
        { type: "reasoning", id: "rs_sum_1", encrypted_content: "ENC_BLOB_SUM_1", summary: [{ type: "summary_text", text: "**Starting controlled Jenkins**" }] },
        { type: "function_call", id: "fc_1", call_id: "call_1", name: "run_cmd", arguments: "{\"cmd\":\"build\"}", status: "completed" },
    ];
    const turn1 = await send(sid, baseInput);

    // Ход 2 (инкрементальный в живой сессии): клиент присылает результат инструмента.
    // Подлинные rs_* с encrypted_content и fc_1 должны сохраниться на проводе к апстриму,
    // и ни один reasoning не должен превратиться в assistant message с <acp type="reasoning"> или 16-символьным хешем.
    nextOutputFactory = undefined;
    const historyAfterTurn1 = [
        ...baseInput,
        ...turn1.output,
        { type: "function_call_output", call_id: "call_1", output: "Build green" },
    ];
    const turn2 = await send(sid, historyAfterTurn1);
    assert.ok(turn2.sent.length < historyAfterTurn1.length, "клиент отправил инкрементальный срез");

    const up2 = turn2.upstream.input;
    const leakedReasoningMessages2 = up2.filter(
        (it) => it.type === "message" && it.role === "assistant" && JSON.stringify(it.content).match(/type="reasoning"|^[0-9a-f]{16}$/m),
    );
    assert.deepEqual(leakedReasoningMessages2, [], "в живой сессии reasoning не должен превращаться в assistant message");

    const rsItems2 = up2.filter((it) => it.type === "reasoning");
    assert.deepEqual(
        rsItems2.map((it) => ({ id: it.id, encrypted_content: it.encrypted_content })),
        [
            { id: "rs_opaque_1", encrypted_content: "ENC_BLOB_OPAQUE_1" },
            { id: "rs_sum_1", encrypted_content: "ENC_BLOB_SUM_1" },
        ],
        "в живой сессии сохраняются подлинные rs_* и encrypted_content",
    );
    const fc2 = up2.find((it) => it.type === "function_call" && it.call_id === "call_1");
    assert.equal(fc2?.id, "fc_1", "парный fc_* сохраняется, пока цела группа ответа");

    // Ход 3 (смена аккаунта ChatGPT): старый encrypted_content и парный id fc_1 не должны утечь в другой аккаунт,
    // и старые reasoning не должны превратиться в фальшивые текстовые сообщения assistant.
    const historyAfterTurn2 = [...historyAfterTurn1, ...turn2.output, { role: "user", content: "Check status under second account" }];
    const turn3 = await send(sid, historyAfterTurn2, { account: "acc-secondary" });
    const up3 = turn3.upstream.input;
    assert.equal(
        up3.some((it) => JSON.stringify(it).includes("ENC_BLOB_")),
        false,
        "при смене аккаунта старые encrypted_content не пересылаются",
    );
    const fc3 = up3.find((it) => it.type === "function_call" && it.call_id === "call_1");
    assert.equal(fc3?.id, undefined, "при сбросе rs_* парный id fc_* снимается");
    const leaked3 = up3.filter(
        (it) => it.type === "message" && it.role === "assistant" && JSON.stringify(it.content).match(/type="reasoning"|[0-9a-f]{16}/),
    );
    assert.deepEqual(leaked3, [], "после сброса подписи reasoning опускается, а не становится assistant message");

    // Ход 4 (холодный перезапуск прокси и переоткрытие SQLite БД):
    await closeServers([proxy], "restart-proxy");
    servers.pop();
    store.closeQuietly();
    store = new SessionStore({ dir: storeDir, enabled: true });
    _setStoreForTest(store);
    proxy = await bootProxy();
    proxyUrl = `${await originOf(proxy)}/bili/${origin}/backend-api/codex/responses`;

    const historyAfterTurn3 = [...historyAfterTurn2, ...turn3.output, { role: "user", content: "After cold restart" }];
    const turn4 = await send(sid, historyAfterTurn3, { account: "acc-secondary" });
    const up4 = turn4.upstream.input;
    const leaked4 = up4.filter(
        (it) => it.type === "message" && it.role === "assistant" && JSON.stringify(it.content).match(/type="reasoning"|[0-9a-f]{16}|Starting controlled Jenkins/),
    );
    assert.deepEqual(leaked4, [], "после холодного рестарта из SQLite reasoning не превращается в assistant message");
});

test("Responses sidecar groups: частичная свёртка снимает парные rs_*/fc_*, а cross-lane reasoning без egress сохраняется", () => {
    const session = {};
    recordSessionResponsesReplyItems(session, [
        { rid: 10, raw: { type: "reasoning", id: "rs_pair", encrypted_content: "ENC_PAIR", summary: [] } },
        { rid: 11, raw: { type: "function_call", id: "fc_pair", call_id: "call_pair", name: "run_cmd", arguments: "{}", status: "completed" } },
    ]);

    // 1. Когда rs_pair (rid 10) свёрнут, а fc_pair (rid 11) выжил — id fc_pair снимается, call_id и status остаются.
    const onlyCall = hydrateSessionResponsesSidecars({
        session,
        model,
        headers: { "chatgpt-account-id": "acc-1" },
        core: [{ id: "r11", role: "assistant", contentType: "tool-call", toolName: "run_cmd", toolCallId: "call_pair", text: "{}" }],
    });
    const wireOnlyCall = coreToResponsesWithToolImages(onlyCall.core);
    assert.equal(wireOnlyCall.length, 1);
    assert.equal(wireOnlyCall[0]?.type, "function_call");
    assert.equal((wireOnlyCall[0] as { id?: unknown }).id, undefined);
    assert.equal((wireOnlyCall[0] as { call_id?: unknown }).call_id, "call_pair");
    assert.equal((wireOnlyCall[0] as { status?: unknown }).status, "completed");

    // 2. Когда fc_pair (rid 11) свёрнут, а rs_pair (rid 10) выжил — неполный rs_pair опускается и не становится message.
    const onlyRs = hydrateSessionResponsesSidecars({
        session,
        model,
        headers: { "chatgpt-account-id": "acc-1" },
        core: [{ id: "r10", role: "assistant", contentType: "reasoning", text: "\x3cacp dir=\"res\" tokens=\"4\" type=\"reasoning\"\x3em00010\x3c/acp\x3e\nacb599b02579e703" }],
    });
    const wireOnlyRs = coreToResponsesWithToolImages(onlyRs.core);
    assert.deepEqual(wireOnlyRs, []);

    // 3. Настоящий cross-lane reasoning вне egress (обычный текст без r<rid> и <acp>) по-прежнему сохраняется как текст.
    const crossLane = coreToResponsesWithToolImages([
        { id: "h_foreign_1", role: "assistant", contentType: "reasoning", text: "Anthropic thinking prose across provider switch" },
    ]);
    assert.deepEqual(crossLane, [
        { type: "message", role: "assistant", content: "Anthropic thinking prose across provider switch" },
    ]);
});
