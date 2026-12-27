// [#9382] responses delta lane — toWire rendering integration tests.
//
// The outbound half of the responses delta protocol lives in the responses
// adapter's toWire (lane-converters.ts): on a delta CONTINUE it renders ONLY the
// ledger-derived delta (core.slice(tailFrom)) and sets previous_response_id to
// the observed upstream wire tail; on CREATE (or no delta lane) it re-uploads the
// FULL view and strips previous_response_id (the existing full protocol,
// untouched). These pin that the delta lane renders a delta + wire reference,
// and — critically — that the old full protocol is byte-for-byte unchanged when
// no tailDelta is present (issue #9382 point 4: two independent protocols).

import { test } from "node:test";
import assert from "node:assert/strict";
import { createEnvelopeAttach } from "../src/agent/envelope-attach.ts";
import { assembleIncrementalView, IncrementalResendError, probeIncrResend } from "../src/server/egress-incremental.ts";
import { CONVERTERS } from "../src/server/lane-converters.ts";
import type { ToWireArgs } from "../src/server/lane-runtime.ts";
import type { EgressOpLogStore } from "../src/storage/egress-record.ts";

const adapter = CONVERTERS.responses;

test("Codex по подписке: инкрементальная обрезка и сборка сохраняют актуальный additional_tools и смену Persistent", () => {
    const attach = createEnvelopeAttach();
    const anchorText = "reply_0\n\x3cbili-anchor rid=\"2\"\x3e\x3c/bili-anchor\x3e";
    const toolsV2 = { type: "additional_tools", tools: [{ type: "function", name: "probe_tool", description: "v2" }, { type: "function", name: "new_tool", description: "added" }] };
    const persistentDev = { role: "developer", content: "## Persistent Mode\n\nThe task deadline is 2026-12-28 00:00:00 UTC." };
    const fullTurn = {
        model: "gpt-6.3-astra",
        store: false,
        prompt_cache_key: "sess-incr",
        input: [
            toolsV2,
            { role: "developer", content: "system_sess" },
            persistentDev,
            { role: "user", content: "seed_0" },
            { type: "message", role: "assistant", id: "msg_0", phase: "final_answer", content: [{ type: "output_text", text: anchorText }] },
            { role: "developer", content: "mid_convo_reminder" },
            { role: "user", content: "turn_1" },
        ],
    };
    const truncated = attach.attach(fullTurn, "sess-incr", () => undefined);
    assert.ok(truncated);
    const truncInput = truncated.input as Array<Record<string, unknown>>;
    assert.deepEqual(truncInput[0], toolsV2);
    assert.equal(truncInput[1]?.content, "system_sess");
    assert.deepEqual(truncInput[2], persistentDev);
    assert.equal(truncInput.length, 6);

    // Негативные проверки гейта ведущего префикса: после user-сообщения и на openai без role преамбула не поднимается.
    const afterUser = attach.attach({
        model: "gpt-6.3-astra",
        input: [
            { role: "user", content: "first" },
            toolsV2,
            { type: "message", role: "assistant", content: [{ type: "output_text", text: anchorText }] },
            { role: "user", content: "next" },
        ],
    }, "sess-neg", () => undefined);
    assert.equal((afterUser?.input as Array<Record<string, unknown>>)[0]?.type, "message");
    const openaiCut = attach.attach({
        model: "gpt-4o",
        messages: [
            { type: "additional_tools", tools: [] },
            { role: "assistant", content: anchorText },
            { role: "user", content: "next" },
        ],
    }, "sess-oa", () => undefined);
    assert.equal((openaiCut?.messages as Array<Record<string, unknown>>)[0]?.role, "assistant");

    // Серверный инкрементальный разбор и обратная сборка + снятие Persistent на следующем шаге.
    const storeStub: EgressOpLogStore = {
        egressAppendTurn: () => [],
        egressStateMaxSeq: () => 2,
        egressHasHostMsgid: () => false,
        egressFlowMsgidByRid: () => null,
        egressStateView: () => [
            { rid: 0, msgid: "egress-system", type: "system", direction: "req", tokens: 4, bytes: "system_sess" },
            { rid: 1, msgid: "", type: "text", direction: "req", tokens: 4, bytes: JSON.stringify({ id: "r1", role: "user", contentType: "text", text: "\x3cacp tokens=\"2\" type=\"text\"\x3em00001\x3c/acp\x3e\nseed_0", rawResponsesItem: { type: "message", role: "user", content: "seed_0" } }) },
            { rid: 2, msgid: "", type: "text", direction: "res", tokens: 4, bytes: JSON.stringify({ id: "r2", role: "assistant", contentType: "text", text: "\x3cacp tokens=\"2\" type=\"text\" dir=\"res\"\x3em00002\x3c/acp\x3e\nreply_0", rawResponsesItem: { type: "message", role: "assistant", id: "msg_0", phase: "final_answer", content: [{ type: "output_text", text: "reply_0" }] } }) },
        ],
    };
    const hitRes = probeIncrResend({
        gate: { protocol: "responses", hasIdentity: true, pfOwned: false, responsesCompact: false },
        bodyText: JSON.stringify(truncated),
        gateOn: true,
    });
    assert.ok(hitRes);
    assert.ok(hitRes.hit.bodySystemText.includes("## Persistent Mode"));
    assert.equal(hitRes.hit.leadPreamble?.length, 1);
    const view = assembleIncrementalView({ hit: hitRes.hit, st: storeStub, sessionId: "sess-incr", log: () => {}, lastAnchorRid: 2 });
    const coreOut = adapter.incrToCore!(view, hitRes.synth, { egressPlaneOn: true });
    const stamped = coreOut.msgs.map((m, idx) => (m.id ? m : { ...m, id: `r${idx + 1}`, ledgerSeq: idx + 1 }));
    const reboundState = adapter.rebindLaneState!(coreOut.laneState, stamped);
    const wirePersistent = adapter.toWire(baseArgs({
        parsed: hitRes.synth,
        core: stamped,
        flowSystem: coreOut.systemText,
        laneState: reboundState,
        upstreamOrigin: "https://chatgpt.com",
        billingUpstream: "https://chatgpt.com/backend-api/codex/responses",
    }));
    const itemsPersistent = inputOf(wirePersistent);
    assert.deepEqual(itemsPersistent[0], toolsV2);
    assert.ok(JSON.stringify(itemsPersistent[1]).includes("## Persistent Mode"));
    assert.equal((itemsPersistent[3] as Record<string, unknown>).id, "msg_0");
    assert.equal((itemsPersistent[4] as Record<string, unknown>).content, "mid_convo_reminder");

    // Снятие Persistent: старая инструкция исчезает, обновлённая преамбула сохраняется.
    const highTurn = { ...fullTurn, input: [toolsV2, { role: "developer", content: "system_sess" }, ...fullTurn.input.slice(3)] };
    const highProbe = probeIncrResend({
        gate: { protocol: "responses", hasIdentity: true, pfOwned: false, responsesCompact: false },
        bodyText: JSON.stringify(attach.attach(highTurn, "sess-incr", () => undefined)),
        gateOn: true,
    });
    assert.ok(highProbe);
    assert.equal(highProbe.hit.bodySystemText, "system_sess");

    // Негативная проверка: на anthropic элемент role:"system" в хвосте по-прежнему отклоняется как смещённый якорь.
    const badAnthropic = probeIncrResend({
        gate: { protocol: "anthropic", hasIdentity: true, pfOwned: false, responsesCompact: false },
        bodyText: JSON.stringify({ model: "claude", messages: [{ role: "assistant", content: anchorText }, { role: "system", content: "misplaced" }] }),
        gateOn: true,
    });
    assert.ok(badAnthropic);
    assert.throws(
        () => assembleIncrementalView({ hit: badAnthropic.hit, st: storeStub, sessionId: "sess-incr", log: () => {}, lastAnchorRid: 2 }),
        IncrementalResendError,
    );
});

test("Codex по подписке: полный запрос без удалённого хранения и чужого ID, включая первый ход", () => {
    const url = "https://chatgpt.com/backend-api/codex/responses";
    const definition = { type: "additional_tools", role: "developer", tools: [{ name: "example" }] };
    const signed = { type: "reasoning", id: "rs_a", summary: [], encrypted_content: "opaque" };
    const call = { type: "function_call", id: "fc_a", name: "example", call_id: "call_a", arguments: '{ "n": 2 }' };
    const parsed = { input: [definition, { role: "developer", content: "NEW" }, { role: "user", content: "seed" }, signed, call,
        { type: "function_call_output", call_id: "call_a", output: "answer" }], store: false, prompt_cache_key: "sess-towire", previous_response_id: "old" };
    const { msgs, systemText, laneState } = adapter.toCore(parsed, { egressPlaneOn: true });
    const core = msgs.map((m, i) => ({ ...m, id: `r${i + 1}`, ledgerSeq: i + 1 }));
    const args = baseArgs({ parsed, core, flowSystem: systemText, laneState, upstreamOrigin: "https://chatgpt.com", billingUpstream: url,
        identity: { value: "sess-towire", source: "header", clientProvided: true } });
    for (const relay of [undefined, { tailDelta: { mode: "continue" as const, previousResponseId: "persisted", tailFrom: 3 } }]) {
        const out = adapter.toWire({ ...args, relay });
        assert.equal(out.store, false);
        assert.equal(out.previous_response_id, undefined);
        assert.equal(out.prompt_cache_key, parsed.prompt_cache_key);
        const items = inputOf(out);
        assert.deepEqual(items.map(item => item.role ?? item.type), ["developer", "developer", "user", "reasoning", "function_call", "function_call_output"]);
        assert.deepEqual(items[0], definition);
        assert.deepEqual(items[3], signed);
        assert.deepEqual(items[4], call);
    }
    for (const store of [undefined, true]) assert.equal(adapter.toWire({ ...args, parsed: { ...parsed, store } }).store, false);
    assert.equal(adapter.toWire({ ...args, upstreamOrigin: "https://chatgpt.com.example", billingUpstream: "https://chatgpt.com.example/v1/responses" }).store, true);
});

test("После выдачи rid исходная история не дублируется и не возвращает свёрнутые сообщения", () => {
    const parsed = { input: [{ role: "user", content: "retired" }, { role: "assistant", content: "only-once", id: "msg_42", phase: "commentary" }] };
    const { msgs, laneState } = adapter.toCore(parsed, { egressPlaneOn: true });
    const out = adapter.toWire(baseArgs({ parsed, core: [{ ...msgs[1], id: "r2", ledgerSeq: 2 }], laneState, upstreamOrigin: "https://chatgpt.com" }));
    assert.equal(inputOf(out).length, 1);
    assert.equal(JSON.stringify(out.input).includes("retired"), false);
    assert.equal((inputOf(out)[0] as Record<string, unknown>).id, "msg_42");
    assert.equal((inputOf(out)[0] as Record<string, unknown>).phase, "commentary");
});

interface CoreStub { id: string; role: string; contentType: string; text: string }
function coreMsg(id: string, role: string, text: string): CoreStub {
    return { id, role, contentType: "text", text };
}

// A four-message conversation: two "prefix" turns (m0,m1) the ledger already
// holds, then two "delta" turns (m2,m3) past a tailFrom:2 cut.
const CORE: CoreStub[] = [
    coreMsg("m0", "user", "user message 0 PREFIX"),
    coreMsg("m1", "assistant", "assistant reply 1 PREFIX"),
    coreMsg("m2", "user", "user message 2 DELTA"),
    coreMsg("m3", "assistant", "assistant reply 3 DELTA"),
];

function baseArgs(overrides: Partial<ToWireArgs>): ToWireArgs {
    return {
        core: [],
        nudgeText: undefined,
        model: "gpt-test",
        flowSystem: "",
        tools: undefined,
        parsed: {},
        session: { id: "sess-towire", metadata: {} },
        stream: true,
        opts: {},
        config: {},
        upstreamOrigin: "http://127.0.0.1:1",
        strictEchoArmed: false,
        log: () => {},
        ...overrides,
    } as unknown as ToWireArgs;
}

interface WireItem { type?: string; role?: string; content?: unknown }
function inputOf(body: Record<string, unknown>): WireItem[] {
    return body.input as WireItem[];
}
function dump(items: WireItem[]): string {
    return JSON.stringify(items);
}

// --- CONTINUE: delta only + wire reference ---------------------------------

test("continue renders ONLY the ledger-derived delta (core.slice(tailFrom)), not the full view", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        relay: { tailDelta: { mode: "continue", previousResponseId: "resp_tail", tailFrom: 2 } },
    }));
    const input = inputOf(body);
    assert.equal(input.length, 2, "delta = core.slice(2) = [m2, m3]");
    const text = dump(input);
    assert.ok(text.includes("user message 2 DELTA"));
    assert.ok(text.includes("assistant reply 3 DELTA"));
    assert.ok(!text.includes("user message 0 PREFIX"), "the ledger prefix must NOT be re-uploaded");
    assert.ok(!text.includes("assistant reply 1 PREFIX"));
});

test("continue references the observed upstream response id, overriding the client's stale one", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        parsed: { model: "gpt-test", previous_response_id: "client_stale_id" },
        relay: { tailDelta: { mode: "continue", previousResponseId: "resp_tail", tailFrom: 2 } },
    }));
    assert.equal(body.previous_response_id, "resp_tail");
});

test("continue does NOT re-inject the developer/system message (the chain already carries it)", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        relay: { tailDelta: { mode: "continue", previousResponseId: "resp_tail", tailFrom: 2 } },
    }));
    const roles = inputOf(body).map((i) => i.role);
    assert.ok(!roles.includes("developer"), "no developer message on a delta continue");
    assert.ok(!roles.includes("system"), "no system message on a delta continue");
});

// --- CREATE / no delta lane: full protocol untouched -----------------------

test("no delta lane → FULL view + developer message, previous_response_id stripped (old protocol unchanged)", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        parsed: { model: "gpt-test", previous_response_id: "client_stale_id" },
        // no tailDelta — the existing full protocol path
    }));
    const input = inputOf(body);
    // full = developer (injected) + 4 core items
    assert.equal(input.length, 5);
    const text = dump(input);
    assert.ok(text.includes("user message 0 PREFIX"), "the full view re-uploads the prefix");
    assert.ok(text.includes("assistant reply 1 PREFIX"));
    assert.ok(text.includes("user message 2 DELTA"));
    assert.ok(text.includes("assistant reply 3 DELTA"));
    assert.equal(body.previous_response_id, undefined, "previous_response_id stripped on the full protocol");
    assert.equal(input[0]?.role, "developer", "developer message injected at the head on CREATE");
    assert.ok(String(input[0]?.content ?? "").includes("You are a test assistant."));
});

test("mode:create on the delta lane also re-uploads full (no tailFrom → not a continue)", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        parsed: { model: "gpt-test" },
        relay: { tailDelta: { mode: "create" } },
    }));
    const text = dump(inputOf(body));
    assert.ok(text.includes("user message 0 PREFIX"), "create re-uploads the full view");
    assert.equal(body.previous_response_id, undefined);
});

// --- empty delta (#8994 re-ask): input:[] + wire reference, pinned ----------

test("empty delta (tailCount=0) renders input:[] but still carries the wire reference", () => {
    // #8994: an empty tailSpans is a valid continue/re-ask — the client's request
    // adds nothing past the anchor. The delta lane slices to [] and still chains
    // on the observed upstream response id (the upstream sees "continue, no new
    // input"). This pins the behavior; whether an OpenAI-compatible upstream
    // accepts input:[] is a separate (unverified) question — see the PR notes.
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        relay: { tailDelta: { mode: "continue", previousResponseId: "resp_tail", tailFrom: CORE.length } },
    }));
    const input = inputOf(body);
    assert.equal(input.length, 0, "empty delta → no items past the seed");
    assert.equal(body.previous_response_id, "resp_tail", "the wire reference still chains");
    const roles = input.map((i) => i.role);
    assert.ok(!roles.includes("developer"), "no developer message on an empty delta continue either");
});

// --- delta lane owns previous_response_id (ACP_KEEP_RESPONSE_ID review) ------

test("delta CREATE strips a client previous_response_id even though the delta lane is active", () => {
    // #9382 review (ACP_KEEP_RESPONSE_ID): when the delta lane is active the relay
    // owns previous_response_id — CREATE means a fresh chain, so the client's own
    // id must NOT survive (it would chain onto a response the proxy abandoned).
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        flowSystem: "You are a test assistant.",
        parsed: { model: "gpt-test", previous_response_id: "client_stale_id" },
        relay: { tailDelta: { mode: "create" } },
    }));
    assert.equal(body.previous_response_id, undefined, "delta CREATE never carries a previous_response_id");
});

// --- nudge rides on top of the delta ---------------------------------------

test("nudge is appended after the delta on a continue", () => {
    const body = adapter.toWire(baseArgs({
        core: CORE as never,
        nudgeText: "continue please",
        relay: { tailDelta: { mode: "continue", previousResponseId: "resp_tail", tailFrom: 2 } },
    }));
    const input = inputOf(body);
    assert.equal(input.length, 3, "2 delta items + 1 nudge");
    assert.equal(input[input.length - 1]?.role, "user");
    assert.equal(input[input.length - 1]?.content, "continue please");
});

// --- egress plane forces store=true so delta-lane chaining persists (#9404) --

test("egress plane forces store=true so upstream persists responses for delta-lane chaining", () => {
    // #9404: the delta lane chains on previous_response_id, which requires the
    // upstream to persist the referenced response. codex sends store=false;
    // sglang does not persist under store=false, so the next CONTINUE 404s with
    // "Response with id '...' not found". The responses adapter forces store=true
    // under the egress plane (also the Responses API default). Pin both directions.
    const prev = process.env.BILI_ROLLOUT_EGRESS_PLANE;
    try {
        // gate ON: store forced true regardless of the client's value
        process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
        const on = adapter.toWire(baseArgs({ core: CORE as never, parsed: { model: "gpt-test", store: false } }));
        assert.equal(on.store, true, "gate on forces store=true even when the client asked for false");

        // gate OFF: store untouched — the client's value is preserved (old full protocol)
        process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
        const off = adapter.toWire(baseArgs({ core: CORE as never, parsed: { model: "gpt-test", store: false } }));
        assert.equal(off.store, false, "gate off leaves the client's store untouched");
    } finally {
        if (prev === undefined) delete process.env.BILI_ROLLOUT_EGRESS_PLANE;
        else process.env.BILI_ROLLOUT_EGRESS_PLANE = prev;
    }
});
