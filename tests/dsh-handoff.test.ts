import assert from "node:assert/strict";
import test from "node:test";
import { disableBasicCompaction } from "../src/agent/dsh-compaction-disable.ts";
import { checkpointKey, dropInheritedAnchors, handoffSummary, handoffRange, hasFreshAnchor, inputBudget, registerHandoff, splitBytes, type HistoryMessage } from "../src/agent/dsh-handoff.ts";
import { findLastAnchorIndex } from "../src/agent/envelope-client.ts";
import { scanAnchorTags } from "../src/server/egress-anchor.ts";
import { probeIncrResend } from "../src/server/egress-incremental.ts";

const text = (value: string) => ({ type: "text", text: value });
const user = (value: string): HistoryMessage => ({ role: "user", source: { kind: "user" }, content: [text(value)] });
const old = user("Первая цель: сохранить все запросы 🔍");
const latest = user("Новая задача");
const checkpoint = { ...user("резюме предыдущего шага"), source: { kind: "compact-checkpoint", compactionId: "12345678-1234-1234-1234-123456789abc" } };

test("DSH: при наличии защиты остаётся движок без параллельной автоматики, а не вторая команда", () => {
    const rows = [{ name: "@deepseek-ai/dsh-compaction-basic" }, { name: "@deepseek-ai/dsh-command-compact" }];
    assert.deepEqual(disableBasicCompaction(rows, false, true), [{ ...rows[0], config: { auto: false } }, { ...rows[1], disabled: true }]);
    assert.deepEqual(disableBasicCompaction(rows, false, false), rows.map(row => ({ ...row, disabled: true })));
    assert.deepEqual(disableBasicCompaction([{ ...rows[0], disabled: true }], false, true), [{ ...rows[0], disabled: true, config: { auto: false } }]);
});

test("DSH: окно назначения и резерв ответа, в том числе у малых моделей", () => {
    assert.equal(inputBudget(1_000_000, 128_000), 800_000);
    assert.ok(inputBudget(272_000, 128_000) < 144_000);
    assert.ok(inputBudget(65_536, 4096) > 40000);
    assert.throws(() => inputBudget(8192, 8192));
});

test("DSH: граница не разрывает параллельные вызовы и не затрагивает system и последний запрос", () => {
    const messages = [{ ...user("Правила"), role: "system" }, old,
        { role: "assistant", content: [{ type: "tool-call", id: "A" }, { type: "tool-call", id: "B" }] },
        { role: "tool", content: [text("A")] }, { role: "tool", content: [text("B")] }, latest,
        { role: "user", source: { kind: "time-context" }, content: [text("час")] }];
    const nodes = messages.map((_, i) => ({ seq: i * 2, tokens: 100 }));
    assert.deepEqual(handoffRange(nodes, messages, 350), { start: 2, end: 2 });
    assert.deepEqual(handoffRange(nodes, messages, 0), { start: 2, end: 8 });
    assert.equal(handoffRange(nodes.slice(0, 2), messages.slice(0, 2), 0), undefined);
});

test("DSH: старый журнал и новая контрольная точка никогда не используют один ключ", () => {
    assert.equal(checkpointKey("s", [old, latest]), "s");
    assert.equal(checkpointKey("s", [checkpoint, latest]), "s:dsh-cp:12345678-1234-1234-1234-123456789abc");
    assert.equal(checkpointKey("s", [user(checkpoint.source.compactionId)]), "s");
    assert.notEqual(checkpointKey("s2", [checkpoint]), checkpointKey("s", [checkpoint]));
});

test("DSH: после сжатия только собственный новый якорь Responses разрешает отрезать начало", () => {
    const tag = (rid: number) => `\x3cbili-anchor rid="${rid}"\x3e\x3c/bili-anchor\x3e`;
    const marker = (rid: number) => ({ type: "reasoning", id: `rs_bili-anchor_${1700000000000 + rid}`,
        summary: [{ type: "summary_text", text: tag(rid) }] });
    const answer = (rid: number) => ({ type: "assistant/message", data: { message: { role: "assistant",
        content: [{ type: "reasoning", text: tag(rid) }], source: { replayState: { blocks: [
            { type: "reasoning", thinkingSignature: JSON.stringify(marker(rid)) },
        ] } } } } });
    const key = checkpointKey("s", [checkpoint]);
    const eventAt = (seq: number) => seq === 30 ? { type: "user/message", data: checkpoint } : answer(seq === 20 ? 3675 : 6);
    const oldSurface = { surface: { nodes: [30, 20] }, eventAt };
    assert.equal(hasFreshAnchor(oldSurface, key), false);
    const input = [{ role: "user", content: "checkpoint" }, marker(3652), { role: "assistant", content: "answer" },
        marker(3675), { type: "function_call_output", call_id: "a", output: "result" }];
    const first = { input: structuredClone(input) };
    assert.equal(dropInheritedAnchors(first, true), true);
    assert.deepEqual(first.input, [input[0], input[2], input[4]]);
    assert.equal(findLastAnchorIndex(first.input, "responses"), -1);
    assert.equal(dropInheritedAnchors(first, true), false);
    assert.equal(hasFreshAnchor({ ...oldSurface, surface: { nodes: [30, 20, 32] } }, key), true);
    const next = { input: [...input, marker(6), { role: "user", content: "continue" }] };
    assert.equal(dropInheritedAnchors(next, false), false);
    assert.equal(findLastAnchorIndex(next.input, "responses"), input.length);
});

test("DSH: цитаты, настоящие и подписанные reasoning-блоки не удаляются вместе с маркером Bili", () => {
    const tag = '\x3cbili-anchor rid="3675"\x3e\x3c/bili-anchor\x3e';
    const marker = { type: "reasoning", id: "rs_bili-anchor_1798505044063", summary: [{ type: "summary_text", text: tag }] };
    const protectedItems = [{ ...marker, id: "rs_real" }, { ...marker, encrypted_content: "opaque" },
        { ...marker, signature: "signed" }, { ...marker, summary: [{ type: "summary_text", text: "quote: " + tag }] },
        { ...marker, summary: [...marker.summary, { type: "summary_text", text: "user data" }] },
        { ...marker, summary: [{ ...marker.summary[0], signature: "signed" }] },
        { type: "function_call", arguments: JSON.stringify({ text: tag }) }, { role: "user", content: tag }];
    const input = structuredClone(protectedItems);
    assert.equal(dropInheritedAnchors({ input }, true), false);
    assert.deepEqual(input, protectedItems);
    const eventAt = (seq: number) => seq === 30 ? { type: "user/message", data: checkpoint } :
        { type: "assistant/message", data: { message: { content: [{ type: "reasoning", text: `example ${tag}` }] } } };
    assert.equal(hasFreshAnchor({ surface: { nodes: [30, 32] }, eventAt }, checkpointKey("s", [checkpoint])), false);
});

test("DSH: на восстановленной поверхности якорь должен быть новее контрольной точки, а не правее неё", () => {
    const tag = '\x3cbili-anchor rid="45"\x3e\x3c/bili-anchor\x3e';
    const key = checkpointKey("s", [checkpoint]);
    const eventAt = (seq: number) => seq === 30 ? { type: "user/message", data: checkpoint } :
        { type: "assistant/message", data: { message: { content: [text(`ответ${tag}`)] } } };
    assert.equal(hasFreshAnchor({ surface: { nodes: [30, 20] }, eventAt }, key), false);
    assert.equal(hasFreshAnchor({ surface: { nodes: [30, 20, 32] }, eventAt }, key), true);
    assert.equal(hasFreshAnchor({ surface: { nodes: [30, 20, 32] }, eventAt }, "s:dsh-cp:other"), false);
    const input = [{ role: "user", content: tag }, { type: "function_call_output", output: "receipt" + tag },
        { role: "assistant", content: [{ type: "output_text", text: "answer" + tag }, { type: "reasoning", text: tag }] }];
    assert.equal(dropInheritedAnchors({ input }), true);
    assert.deepEqual(input, [{ role: "user", content: tag }, { type: "function_call_output", output: "receipt" },
        { role: "assistant", content: [{ type: "output_text", text: "answer" }, { type: "reasoning", text: tag }] }]);
    assert.equal(dropInheritedAnchors({ input }), false);
});

test("DSH: цитаты контрольной точки не становятся границей пересылки ни в одном протоколе", () => {
    const tag = '\x3cbili-anchor rid="2544"\x3e\x3c/bili-anchor\x3e';
    const quote = `Цитата${tag} и продолжение`;
    const cp = { ...checkpoint, content: [text("Резюме"), text(quote), text(`Хвост${tag}`)] };
    const host = [old, cp, latest];
    const saved = structuredClone(host);
    const formats = {
        openai: (s: string) => ({ messages: [{ role: "user", content: `Резюме\nЦитата${s} и продолжение\nХвост${s}` }] }),
        responses: (s: string) => ({ input: [{ role: "user", content: ["Резюме", `Цитата${s} и продолжение`, `Хвост${s}`].map(text => ({ type: "input_text", text })) }] }),
        anthropic: (s: string) => ({ messages: [{ role: "user", content: [text("Резюме"), text(`Цитата${s} и продолжение`), text(`Хвост${s}`)] }] }),
        google: (s: string) => ({ contents: [{ role: "user", parts: [{ text: "Резюме" }, { text: `Цитата${s} и продолжение` }, { text: `Хвост${s}` }] }] }),
    };
    for (const protocol of Object.keys(formats) as (keyof typeof formats)[]) {
        const body = formats[protocol](tag);
        const probe = () => probeIncrResend({ gate: { protocol, pfOwned: false, responsesCompact: false }, gateOn: true, bodyText: JSON.stringify(body) });
        assert.throws(probe, /ambiguous cut point/);
        assert.equal(dropInheritedAnchors(body, true, host), true, protocol);
        assert.deepEqual(body, formats[protocol](""));
        const fresh = probe()?.hit;
        assert.equal(fresh?.bootstrap, true, protocol);
        assert.equal(fresh?.anchorIndex, -1, protocol);
        assert.equal(dropInheritedAnchors(body, true, host), false);
    }
    assert.deepEqual(host, saved);
});

test("DSH: одна цитата в сводке не вызывает отказ прокси и не перекрывает свежий якорь", () => {
    const tag = '\x3cbili-anchor rid="45"\x3e\x3c/bili-anchor\x3e';
    const cp = { ...checkpoint, content: [text(`Цитата${tag}`)] };
    const input = [{ role: "user", content: cp.content[0].text! }];
    const probe = () => probeIncrResend({ gate: { protocol: "responses", pfOwned: false, responsesCompact: false },
        gateOn: true, bodyText: JSON.stringify({ input }) });
    assert.throws(probe, /non-server-reply/);
    assert.equal(dropInheritedAnchors({ input }, true, [{ ...cp, content: [text(`Другой текст${tag}`)] }]), false);
    input.push({ role: "assistant", content: `Ответ${tag}` }, { role: "user", content: "Продолжить" });
    assert.equal(dropInheritedAnchors({ input }, false, [cp]), true);
    assert.equal(input[0].content, "Цитата");
    assert.equal(probe()?.hit.anchorRid, 45);
});

test("DSH: отчёты субагентов без контрольной точки не подменяют якорь родителя", async () => {
    const tag = (rid: number) => `\x3cbili-anchor rid="${rid}"\x3e\x3c/bili-anchor\x3e`;
    const reports = [21, 22, 23].map(rid => ({ role: "user", source: { kind: "subagent-settled" },
        content: [text("Отчёт"), text(`Результат ${rid}`), text(tag(rid)), text("Конец")] }));
    const host = [old, { role: "assistant", content: [text(tag(30))] }, ...reports, latest];
    const saved = structuredClone(host);
    const input = host.map(m => ({ role: m.role, content: m.content.map(c => ({ type: m.role === "assistant" ? "output_text" : "input_text", text: c.text })) }));
    const probe = () => probeIncrResend({ gate: { protocol: "responses", pfOwned: false, responsesCompact: false },
        gateOn: true, bodyText: JSON.stringify({ input: input.slice(findLastAnchorIndex(input, "responses")) }) });
    assert.throws(probe, /anchor rid 23 sits on a non-server-reply/);
    assert.equal(dropInheritedAnchors({ input }, false, host), true);
    assert.equal(probe()?.hit.anchorRid, 30);
    assert.deepEqual(input.slice(2, 5).map(m => m.content.map(c => c.text)), [21, 22, 23].map(rid => ["Отчёт", `Результат ${rid}`, "Конец"]));
    assert.equal(dropInheritedAnchors({ input }, false, host), false);
    const summary = await handoffSummary(reports, 134000, 40000, async () => assert.fail());
    assert.ok(summary.includes("Результат 23") && !summary.includes("bili-anchor"));
    assert.deepEqual(host, saved);
});

test("DSH: одинаковый текст человека и отчёта различается только по источнику, неполное совпадение не меняем", () => {
    const tag = '\x3cbili-anchor rid="12"\x3e\x3c/bili-anchor\x3e';
    const quote = `Результат${tag}`;
    const report = { ...user(quote), source: { kind: "subagent-settled" } };
    const messages = [user(quote), report].map(() => ({ role: "user", content: quote }));
    assert.equal(dropInheritedAnchors({ messages }, false, [report]), false);
    assert.equal(dropInheritedAnchors({ messages }, false, [user(quote), user(quote)]), false);
    assert.equal(dropInheritedAnchors({ messages }, false, [user(quote), report]), true);
    assert.deepEqual(messages.map(m => m.content), [quote, "Результат"]);
});

test("DSH: одинаковые цитаты в запросе и сводке различаются по источнику, свежий ответ остаётся границей", () => {
    const tag = '\x3cbili-anchor rid="7"\x3e\x3c/bili-anchor\x3e';
    const quote = `Ответ${tag}`;
    const cp = { ...checkpoint, content: [text(quote)] };
    const host = [user(quote), cp, user(quote)];
    const input = [...host.map(() => ({ role: "user", content: quote })), { role: "assistant", content: quote }];
    const body = { input };
    assert.equal(dropInheritedAnchors(body, false, [cp]), false, "неоднозначная проекция");
    assert.equal(dropInheritedAnchors(body, false, [user(quote), user(quote), user(quote)]), false);
    assert.equal(dropInheritedAnchors(body, false, host), true);
    assert.deepEqual(input.map(m => m.content), [quote, "Ответ", quote, quote]);
    assert.equal(findLastAnchorIndex(input, "responses"), 3);
    assert.equal(dropInheritedAnchors(body, false, host), false);
});

test("DSH: обработка нескольких сводок сохраняет подписи, изображения и аргументы вызовов", () => {
    const tag = '\x3cbili-anchor rid="45"\x3e\x3c/bili-anchor\x3e';
    const cp = { ...checkpoint, content: [text(`История${tag}`)] };
    const second = { ...checkpoint, source: { ...checkpoint.source, compactionId: "next" }, content: [text(`Итог${tag}`)] };
    const protectedParts = [{ thought: true, text: tag }, { thoughtSignature: "sig", text: tag },
        { inlineData: { data: "AAAA" } }, { functionCall: { name: "write", args: { value: tag } } }];
    const parts = [{ text: `История${tag}` }, ...structuredClone(protectedParts), { text: `Итог${tag}` }];
    assert.equal(dropInheritedAnchors({ contents: [{ role: "user", parts }] }, true, [cp, second]), true);
    assert.deepEqual(parts, [{ text: "История" }, ...protectedParts, { text: "Итог" }]);
});

test("DSH: цитата в выводе команды не режет историю через клиент и прокси, квитанция остаётся якорем", () => {
    const tag = '\x3cbili-anchor rid="2"\x3e\x3c/bili-anchor\x3e';
    const sample = `test('ответ${tag}', true)`;
    const input = [{ role: "user", content: "начало" }, { type: "function_call_output", output: sample }];
    assert.equal(dropInheritedAnchors({ input }, false), true);
    assert.equal(findLastAnchorIndex(input, "responses"), -1);
    assert.deepEqual(scanAnchorTags(JSON.stringify({ input })), []);
    assert.equal(dropInheritedAnchors({ input }, false), false);
    input.push({ type: "function_call_output", output: `квитанция\n${tag}\n` });
    assert.equal(dropInheritedAnchors({ input }, false), false);
    assert.equal(findLastAnchorIndex(input, "responses"), 2);
    assert.equal(scanAnchorTags(JSON.stringify({ input })).length, 1);
    const eventAt = (seq: number) => seq === 1 ? { type: "user/message", data: checkpoint } :
        { type: "tool/result", data: { message: { content: [text(seq === 2 ? sample : "квитанция\n" + tag)] } } };
    const key = checkpointKey("s", [checkpoint]);
    assert.equal(hasFreshAnchor({ surface: { nodes: [1, 2] }, eventAt }, key), false);
    assert.equal(hasFreshAnchor({ surface: { nodes: [1, 2, 3] }, eventAt }, key), true);
});

test("DSH: внутри длинного шага сохраняем последний вопрос и незавершённый хвост инструментов", () => {
    const pair = [{ role: "assistant", content: [{ type: "tool-call" }] }, { role: "tool", content: [text("вывод")] }];
    const messages = [{ role: "system", content: [] }, latest, ...pair, ...pair, ...pair];
    const nodes = messages.map((_, seq) => ({ seq, tokens: 10000 }));
    assert.deepEqual(handoffRange(nodes, messages, 0), { start: 2, end: 5 });
    assert.equal(handoffRange(nodes.slice(0, 4), messages.slice(0, 4), 0), undefined);
});

test("DSH: при открытии и смене модели ACP сжимаем только сверх доступного входа с учётом очереди", async () => {
    const target = { provider: "antigravity-acp", model: "gemini" };
    const messages = [old, { role: "assistant", content: [text("вывод")] }, latest];
    const nodes = messages.map((_, seq) => ({ seq, tokens: 30000 }));
    const events = new Map<string, (raw: unknown, next: () => unknown) => unknown>();
    let runs = 0;
    let pending = 1;
    const meter = { measure: () => ({ nodes, totalTokens: runs ? 30000 : 90000 }), estimateMessage: () => pending };
    const services = new Map<string, unknown>([["tokenMeter", meter], ["compaction", {
        compactRegion: () => { runs++; session.surface.replaceGeneration++; },
    }]]);
    const session = { id: "open", requestHeader: () => ({ config: target }), deriveEventMessage: (seq: number) => messages[seq],
        eventAt: (seq: number) => seq, surface: { replaceGeneration: 0 } };
    registerHandoff({ get: key => services.get(key), on: (name, fn) => { events.set(name, fn); } },
        async () => ({ contextWindow: 100000, maxOutput: 8000 }), async () => "test", new WeakMap(), () => {}, async id => id === "open");
    const step = (s: typeof session) => events.get("agent/pre-step")!({ agent: { session: s }, modelSelection: target, step: 1,
        signal: new AbortController().signal }, () => ({ kind: "enter", messages: [user("новый ввод")] }));
    await step(session);
    assert.equal(runs, 0, "повторное открытие ACP не требует сводки");
    const switched = { ...session, requestHeader: () => ({ config: { provider: "chatgpt-codex", model: "astra" } }) };
    pending = 2000;
    await step(switched);
    assert.equal(runs, 0, "ровно 92000 входных токенов помещаются");
    pending++;
    await step({ ...switched, id: "closed" });
    assert.equal(runs, 0);
    await step(switched);
    assert.equal(runs, 1, "очередь превысила бюджет входа");
    await step(session);
    assert.equal(runs, 1);
});

test("DSH: холодный полный повтор при той же модели проходит проверку, тёплый не сжимается повторно", async () => {
    const target = { provider: "chatgpt-codex", model: "astra" };
    const messages = [old, { role: "assistant", content: [text("вывод")] }, latest];
    const nodes = messages.map((_, seq) => ({ seq, tokens: 420000 }));
    const events = new Map<string, (raw: unknown, next: () => unknown) => unknown>();
    let runs = 0, egress = false;
    const session = { id: "cold", requestHeader: () => ({ config: target }), deriveEventMessage: (seq: number) => messages[seq],
        eventAt: (seq: number) => seq, surface: { replaceGeneration: 0 } };
    const meter = { measure: () => ({ nodes, totalTokens: session.surface.replaceGeneration ? 420000 : 1260000 }), estimateMessage: () => 1 };
    const engine = { compactRegion: () => { runs++; session.surface.replaceGeneration++; } };
    registerHandoff({ get: key => key === "tokenMeter" ? meter : key === "compaction" ? engine : undefined,
        on: (name, fn) => { events.set(name, fn); } }, async () => ({ contextWindow: 1000000, maxOutput: 128000 }),
        async () => "test", new WeakMap(), () => {}, async sid => sid === session.id, () => egress);
    const step = (s = session) => events.get("agent/pre-step")!({ agent: { session: s }, modelSelection: target, step: 1,
        signal: new AbortController().signal }, () => ({ kind: "enter", messages: [user("новый ввод")] }));
    await step({ ...session });
    assert.equal(runs, 0, "старое хранилище не требует сброса");
    egress = true;
    await step({ ...session, deriveEventMessage: (seq: number) => seq !== 1 ? messages[seq] :
        { role: "assistant", content: [text('ответ\x3cbili-anchor rid="45"\x3e\x3c/bili-anchor\x3e')] } });
    assert.equal(runs, 0, "для продолжения с якорем не нужна новая контрольная точка");
    await step();
    assert.equal(runs, 1);
    await step();
    assert.equal(runs, 1);
});

test("DSH: повтор только при переполнении, один раз на шаг для обоих контрактов", async () => {
    const config = { provider: "chatgpt-codex", model: "astra" };
    const events = new Map<string, (raw: unknown, next: () => unknown) => unknown>();
    const messages = [old, { role: "assistant", content: [text("ответ")] }, latest];
    const nodes = messages.map((_, seq) => ({ seq, tokens: 30000 }));
    const session = { id: "test", surface: { replaceGeneration: 0 }, requestHeader: () => ({ config }),
        deriveEventMessage: (seq: number) => messages[seq], eventAt: (seq: number) => seq };
    const meter = { measure: () => ({ nodes, totalTokens: session.surface.replaceGeneration ? 30000 : 90000 }) };
    const engine = { compactRegion: () => { session.surface.replaceGeneration++; } };
    registerHandoff({ get: key => key === "tokenMeter" ? meter : key === "compaction" ? engine : undefined,
        on: (name, fn) => { events.set(name, fn); } }, async () => ({ contextWindow: 100000 }),
        async () => "test", new WeakMap(), () => {}, async () => true);
    const step = { agent: { session }, turn: 1, step: 1, signal: new AbortController().signal, config };
    const failure = { code: "CONTEXT_WINDOW_EXCEEDED" };
    const finish = (reason: unknown) => events.get("agent/request-finish")!({ ...step, reason }, () => "next");
    for (const reason of [{ kind: "stop" }, { kind: "aborted", failure }, { kind: "error", failure: { code: "RATE_LIMIT" } }]) {
        assert.equal(await finish(reason), "next");
    }
    assert.equal(session.surface.replaceGeneration, 0);
    assert.deepEqual(await finish({ kind: "error", failure }), { kind: "retry" });
    assert.equal(await finish({ kind: "error", failure }), "next");
    assert.equal(await events.get("agent/request-error")!({ ...step, failure }, () => "next"), "next");
    assert.equal(session.surface.replaceGeneration, 1);
});

test("DSH: отказ адаптера по размеру до отправки разрешает один повтор только для ACP", async () => {
    const config = { provider: "antigravity-acp", model: "gemini" };
    const events = new Map<string, (raw: unknown, next: () => unknown) => unknown>();
    const messages = [old, { role: "assistant", content: [text("ответ")] }, latest];
    const nodes = messages.map((_, seq) => ({ seq, tokens: 30000 }));
    const session = { id: "acp", surface: { replaceGeneration: 0 }, requestHeader: () => ({ config }),
        deriveEventMessage: (seq: number) => messages[seq], eventAt: (seq: number) => seq };
    const meter = { measure: () => ({ nodes, totalTokens: session.surface.replaceGeneration ? 30000 : 90000 }) };
    const engine = { compactRegion: () => { session.surface.replaceGeneration++; } };
    registerHandoff({ get: key => key === "tokenMeter" ? meter : key === "compaction" ? engine : undefined,
        on: (name, fn) => { events.set(name, fn); } }, async () => ({ contextWindow: 1000000 }),
        async () => "test", new WeakMap(), () => {}, async () => true);
    const step = { agent: { session }, turn: 1, step: 1, signal: new AbortController().signal, config };
    const failure = { code: "AGY_PROMPT_TOO_LARGE" };
    const finish = () => events.get("agent/request-finish")!({ ...step, reason: { kind: "error", failure } }, () => "next");
    config.provider = "other";
    assert.equal(await finish(), "next");
    config.provider = "antigravity-acp";
    assert.deepEqual(await finish(), { kind: "retry" });
    assert.equal(await finish(), "next");
    assert.equal(session.surface.replaceGeneration, 1);
});

test("DSH: разрез UTF-8 восстанавливает исходное содержимое и не превышает байтовый бюджет", () => {
    const input = "абвг🧑‍💻終".repeat(20000);
    const blocks = splitBytes(input, 134000);
    assert.ok(blocks.length > 1 && blocks.every(x => Buffer.byteLength(x) <= 134000 && !x.includes("�")));
    assert.equal(blocks.join(""), input);
});

test("DSH: старые якоря не переносятся ни в локальные выдержки, ни в запрос модели резюме", async () => {
    const tag = '\x3cbili-anchor rid="2544"\x3e\x3c/bili-anchor\x3e';
    const replies = [{ ...checkpoint, content: [text(`Раньше${tag}`)] }, { role: "assistant", content: [text(`Ответ${tag}`)] }];
    const local = await handoffSummary(replies, 134000, 40000, async () => assert.fail());
    assert.ok(local.endsWith("Раньше\n\nAssistant: Ответ"));
    const messages = [...replies, { role: "assistant", content: [text("a".repeat(50000))] }];
    const large = await handoffSummary(messages, 134000, 40000, async chunk => {
        assert.ok(!chunk.includes(tag));
        return "Кратко";
    });
    assert.ok(large.endsWith("Кратко"));
    assert.equal(replies[1].content[0].text, `Ответ${tag}`);
});

test("DSH: порции учитывают подтверждённые свёртки, но не рассуждения, незавершённые вызовы или данные произвольных инструментов", async () => {
    const call = (id: string, value: string) => ({ role: "assistant", content: [{ type: "tool-call", name: "compress", id, arguments: JSON.stringify({ content: value }) }] });
    const result = (id: string, ok: boolean) => ({ role: "tool", toolCallId: id, isError: !ok, content: [text(ok ? "[Compressed m00010–m00020]" : "[Compression FAILED]")] });
    const seen: string[] = [];
    const messages = [old, call("A", "СВЁРТКА"), result("A", true), call("B", "НЕСОХРАНЁННАЯ"), result("B", false),
        { role: "assistant", content: [{ type: "reasoning", text: "СКРЫТО" }, text("данные".repeat(40000))] },
        { role: "tool", content: [text("СЫРОЙ ВЫВОД")] }, latest];
    const first = await handoffSummary(messages, 134000, 40000, async block => { seen.push(block); return "Принято решение."; });
    assert.ok(seen.length > 1 && seen.every(block => Buffer.byteLength(block) <= 134000));
    assert.match(seen.join(""), /СВЁРТКА/);
    assert.doesNotMatch(seen.join(""), /СКРЫТО|НЕСОХРАНЁННАЯ|СЫРОЙ ВЫВОД/);
    assert.ok(first.includes(old.content[0].text!) && first.includes("Новая задача"));
    const second = await handoffSummary([{ ...checkpoint, content: [text("рамка"), text(first), text("конец")] }, user("Дальше")], 134000, 40000, async () => "новые решения");
    assert.ok(second.includes(old.content[0].text!) && second.includes("Новая задача") && second.includes("Дальше"));
});

test("DSH: сокращение бессильного источника не отправляет мегабайты и сохраняет запросы", async () => {
    const messages = [old, { role: "assistant", content: [text("Результат")] }, latest];
    const local = await handoffSummary(messages, 134000, 40000, async () => assert.fail("не нужен сетевой запрос"));
    assert.match(local, /Первая цель/);
    assert.match(local, /Результат/);
    assert.match(local, /Новая задача/);
    const long = "я".repeat(26000);
    await assert.rejects(handoffSummary([user(long)], 134000, 40000, async () => assert.fail()), /лимит|бюджет/i);
    const expanded = await handoffSummary([user(long)], 134000, 400000, async () => "Итог");
    assert.ok(expanded.includes(long) && Buffer.byteLength(expanded) < 94000);
});
