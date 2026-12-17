/**
 * Egress-plane protocol guard (#8530 follow-up): when the egress plane is on,
 * a plugin-lane request must speak the x-bili-env envelope protocol and carry
 * nothing but allowlisted headers. This suite pins both directions (#3617):
 *
 *   - a request carrying non-protocol headers (W3C/B3 tracing junk, opencode's
 *     x-opencode-client/-project, or a legacy x-bili-* transport carrier) is
 *     flagged for rejection, with the offending names surfaced;
 *   - a request whose headers are all on-protocol is NOT flagged;
 *   - the guard does not apply at all when the egress plane is off or the
 *     request is not on the plugin lane (no x-bili-plugin).
 *
 * The header fixture below is the real opencode title-sidecar request the owner
 * pasted when asking for the guard — the four rejected names are exactly the
 * injected junk; everything else on that request is legitimate protocol.
 */
import { strict as assert } from "node:assert";
import test from "node:test";

import {
    PROTOCOL_HEADER_ALLOWLIST,
    inspectProtocolHeaders,
    protocolGuardApplies,
} from "../src/server/protocol-guard.ts";

const EG_ON = "1";
const EG_OFF = "0";

test("Pi и ZCode: заголовки авторизации и атрибуции разрешены только на своём канале", () => {
    const memory = { "x-zcode-query-source": "project_memory_extract", "x-zcode-session-type": "other", "x-query-id": "q1" };
    const headers = { ...memory, "x-api-key": "test", "x-request-id": "r1", "x-bili-pf-count": "4" };
    assert.deepEqual(inspectProtocolHeaders({ ...headers, "x-bili-plugin": "zcode" }), ["x-api-key", "x-bili-pf-count", "x-request-id"]);
    assert.deepEqual(inspectProtocolHeaders({ ...headers, "x-bili-plugin": "pi" }), ["x-bili-pf-count", ...Object.keys(memory), "x-request-id"].sort());
    assert.deepEqual(inspectProtocolHeaders({ ...headers, "x-bili-plugin": "opencode" }), Object.keys(headers).sort());
});

test("DSH: заголовки Anthropic Messages не расширяют разрешения других клиентов", () => {
    const sdk = { "anthropic-dangerous-direct-browser-access": "true", "anthropic-version": "2023-06-01", "x-api-key": "test", "x-stainless-timeout": "60" };
    assert.deepEqual(inspectProtocolHeaders({ ...sdk, "x-bili-plugin": "dsh", traceparent: "test" }), ["traceparent"]);
    assert.deepEqual(inspectProtocolHeaders({ ...sdk, "x-bili-plugin": "opencode" }), Object.keys(sdk).sort());
});

/** The exact header set of the owner's real opencode title-sidecar request.
 *  b3 / traceparent / x-opencode-client / x-opencode-project are injected
 *  junk; the rest is the legitimate envelope-protocol surface. */
const OWNER_DUMP_HEADERS: Record<string, string> = {
    authorization: "Bearer x",
    "content-type": "application/json",
    "user-agent": "opencode/latest/2.4.3/cli",
    b3: "d9c7ebec3c92d36d75db4779e5ef7337-419dec9e582bc0b4-1-a67e349ba6daa433",
    traceparent: "00-d9c7ebec3c92d36d75db4779e5ef7337-419dec9e582bc0b4-01",
    "x-bili-plugin": "opencode",
    "x-bili-plugin-agent": "title",
    "x-bili-plugin-context-window": "262144",
    "x-bili-plugin-conversation": "ses_d9fab80fdffesttBd6FhACBfI1",
    "x-bili-plugin-instructions-mutable": "1",
    "x-bili-plugin-max-output": "49152",
    "x-bili-plugin-model": "qwen4-35b-a3b",
    "x-opencode-client": "cli",
    "x-opencode-project": "f3fe5465da6604131293d3953972c7cc7017baf6",
    "x-opencode-session": "ses_d9fab80fdffesttBd6FhACBfI1",
    "x-opencode-session-id": "ses_d9fab80fdffesttBd6FhACBfI1",
    "x-session-affinity": "ses_d9fab80fdffesttBd6FhACBfI1",
    "x-session-id": "ses_d9fab80fdffesttBd6FhACBfI1",
    connection: "keep-alive",
    accept: "*/*",
    host: "127.0.0.1:18788",
    "accept-encoding": "gzip, deflate, br, zstd",
    "content-length": "2225",
};

test("inspectProtocolHeaders flags the injected junk on the owner's real request", () => {
    const rejected = inspectProtocolHeaders(OWNER_DUMP_HEADERS);
    assert.deepEqual(rejected, ["b3", "traceparent", "x-opencode-client", "x-opencode-project"]);
});

test("inspectProtocolHeaders rejects every legacy x-bili transport carrier", () => {
    // Each of these is a superseded transport / id channel, not the envelope.
    const carriers = [
        "x-bili-msg-ids",
        "x-bili-pf-count",
        "x-bili-pf-seq",
        "x-bili-pf-tail-ids",
        "x-bili-pf-delta",
        "x-bili-plugin-turn",
        "x-bili-turn-id",
        "x-bili-msgid-mode",
    ];
    for (const carrier of carriers) {
        assert.ok(
            !PROTOCOL_HEADER_ALLOWLIST.has(carrier),
            `${carrier} must not be on the allowlist`,
        );
        assert.deepEqual(
            inspectProtocolHeaders({ [carrier]: "v" }),
            [carrier],
            `${carrier} alone must be flagged`,
        );
    }
});

test("inspectProtocolHeaders passes a fully on-protocol header set", () => {
    // The owner's dump minus the four junk headers is clean.
    const clean: Record<string, string> = { ...OWNER_DUMP_HEADERS };
    delete clean.b3;
    delete clean.traceparent;
    delete clean["x-opencode-client"];
    delete clean["x-opencode-project"];
    assert.deepEqual(inspectProtocolHeaders(clean), []);
});

test("inspectProtocolHeaders is case-insensitive and surfaces every offender", () => {
    // Header names are case-insensitive on the wire; the guard lowercases them.
    assert.deepEqual(
        inspectProtocolHeaders({ B3: "a", Traceparent: "b", Accept: "*/*" }),
        ["b3", "traceparent"],
    );
});

test("inspectProtocolHeaders returns a sorted, de-duplicated-by-name list", () => {
    const rejected = inspectProtocolHeaders({
        "x-opencode-project": "p",
        b3: "t",
        tracestate: "s",
        "x-opencode-client": "c",
    });
    assert.deepEqual(rejected, ["b3", "tracestate", "x-opencode-client", "x-opencode-project"]);
});

test("DSH: заголовки pi-ai и Node не открывают старые каналы передачи истории", () => {
    assert.deepEqual(inspectProtocolHeaders({ "x-bili-plugin": "1", "sec-fetch-mode": "cors" }), []);
    const headers = { originator: "pi", "openai-beta": "responses=experimental", "chatgpt-account-id": "test", "x-client-request-id": "test", "content-encoding": "zstd",
        "x-stainless-arch": "x64", "x-stainless-lang": "js", "x-stainless-os": "Windows", "x-stainless-package-version": "7.19.0",
        "x-stainless-retry-count": "0", "x-stainless-runtime": "node", "x-stainless-runtime-version": "24" };
    assert.deepEqual(inspectProtocolHeaders({ "x-bili-plugin": "dsh", ...headers, "x-bili-msg-ids": "test", b3: "x" }), ["b3", "x-bili-msg-ids"]);
    assert.deepEqual(inspectProtocolHeaders({ "x-bili-plugin": "other", ...headers }), Object.keys(headers).sort());
});

test("protocolGuardApplies: fires only for plugin-lane traffic with egress on", () => {
    const prev = process.env.BILI_ROLLOUT_EGRESS_PLANE;
    try {
        // Egress on + plugin lane → guard applies.
        process.env.BILI_ROLLOUT_EGRESS_PLANE = EG_ON;
        assert.equal(protocolGuardApplies({ "x-bili-plugin": "opencode" }), true);
        // Egress on + no plugin announcement → guard does NOT apply.
        assert.equal(protocolGuardApplies({ "x-session-id": "s" }), false);
        // Egress off + plugin lane → guard does NOT apply.
        process.env.BILI_ROLLOUT_EGRESS_PLANE = EG_OFF;
        assert.equal(protocolGuardApplies({ "x-bili-plugin": "opencode" }), false);
    } finally {
        if (prev === undefined) delete process.env.BILI_ROLLOUT_EGRESS_PLANE;
        else process.env.BILI_ROLLOUT_EGRESS_PLANE = prev;
    }
});

test("allowlist keeps the consumed identity + plugin surfaces", () => {
    // Regression guard: these are all genuinely consumed downstream; if one is
    // ever dropped from the allowlist, real plugin traffic would 400.
    const mustKeep = [
        "x-bili-plugin",
        "x-bili-plugin-conversation",
        "x-bili-plugin-agent",
        "x-session-id",
        "x-session-affinity",
        "x-opencode-session",
        "x-opencode-session-id",
        "x-acp-session",
        "x-claude-code-session-id",
        "anthropic-beta",
        "authorization",
        "user-agent",
    ];
    for (const h of mustKeep) {
        assert.ok(PROTOCOL_HEADER_ALLOWLIST.has(h), `${h} must stay allowlisted`);
    }
});