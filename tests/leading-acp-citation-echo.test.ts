// Регрессионные тесты для exact-grammar очистки строго ведущих (позиция 0)
// канонических цитатных эхо-меток ACP при дефолтном egressPlane ON (#9484 disarmed).
// Правило AGENTS.md §2: все угловые скобки XML-тегов записаны через \x3c и \x3e.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import type http from "node:http";
import type { CompressionCore, Config, CoreMessage } from "acp-kernel";
import type { Session } from "../src/session.ts";
import type { RewriteCtx } from "../src/stream.ts";
import type { HandoffReply } from "../src/server/handoff-response.ts";
import {
    createBiliArtifactFilter,
    createLeadingAcpCitationFilter,
    containsBiliInternalText,
    containsLeadingAcpCitationText,
    mayStartBiliInternal,
    stripAnthropicText,
    stripBiliArtifacts,
    stripLeadingAcpCitations,
    tagEchoStripArmed,
    type TagEchoFilter,
} from "../src/loop/tag-echo-filter.ts";
import { rewriteOpenaiJsonResponse } from "../src/stream-openai.ts";
import { rewriteResponsesJsonResponse } from "../src/stream-responses.ts";
import {
    pipePluginChatWithStrip,
    pipePluginJson,
    pipePluginJsonlWithStrip,
    pipePluginResponsesWithStrip,
} from "../src/plugin.ts";
import { createOpenaiAdapter, runCompressLoop } from "../src/loop/index.ts";
import { createSession } from "../src/session.ts";
import { buildCompressSystemPrompt } from "../src/compress-tool.ts";

const PLANE = "BILI_ROLLOUT_EGRESS_PLANE";
const SWITCH = "BILI_ROLLOUT_TAG_ECHO_IN_EGRESS";
const NON_EXISTENT_CFG = path.join(mkdtempSync(path.join(tmpdir(), "bili-lead-acp-")), "no-config.json");

const L = "\x3c";
const R = "\x3e";
const TAG_RES = `${L}acp dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}`;
const TAG_RES_REASON = `${L}acp dir="res" tokens="2" type="reasoning"${R}m00885${L}/acp${R}`;
const TAG_REQ = `${L}acp dir="req" tokens="41" type="text"${R}m00006${L}/acp${R}`;
const TAG_AFTER_TYPE_RES = `${L}acp tokens="1.5K" type="reasoning" dir="res"${R}m00042${L}/acp${R}`;
const TAG_AFTER_TYPE_REQ_TIME = `${L}acp tokens="12K" type="tool:acp_cache" dir="req" time="2027-01-02 04:12:13"${R}m123456789012345${L}/acp${R}`;
const TAG_WITH_TIME = `${L}acp dir="res" tokens="999" type="text" time="2027-01-02 04:12:13"${R}m7${L}/acp${R}`;
const SERVER_TAG = `${L}acp dir="res" tokens="5" type="text"${R}m00999${L}/acp${R}\n`;
const NON_CANON_ECHO = `${L}acp a=b${R}hello from the model${L}/acp a=b${R} tail prose`;

// Выполняет синхронный блок в режиме egressPlane ON и выключенного tagEchoInEgress.
function withEgressDefault<T>(fn: () => T): T {
    const saved: [string, string | undefined][] = [
        [PLANE, process.env[PLANE]],
        [SWITCH, process.env[SWITCH]],
        ["BILI_CONFIG_FILE", process.env.BILI_CONFIG_FILE],
    ];
    process.env[PLANE] = "1";
    delete process.env[SWITCH];
    process.env.BILI_CONFIG_FILE = NON_EXISTENT_CFG;
    try {
        assert.equal(tagEchoStripArmed(), false, "shape-guessing машина должна быть disarmed при egressPlane ON");
        return fn();
    } finally {
        for (const [k, v] of saved) {
            if (v === undefined) delete process.env[k];
            else process.env[k] = v;
        }
    }
}

// Выполняет асинхронный блок в режиме egressPlane ON и выключенного tagEchoInEgress.
async function withEgressDefaultAsync<T>(fn: () => Promise<T>): Promise<T> {
    const saved: [string, string | undefined][] = [
        [PLANE, process.env[PLANE]],
        [SWITCH, process.env[SWITCH]],
        ["BILI_CONFIG_FILE", process.env.BILI_CONFIG_FILE],
    ];
    process.env[PLANE] = "1";
    delete process.env[SWITCH];
    process.env.BILI_CONFIG_FILE = NON_EXISTENT_CFG;
    try {
        assert.equal(tagEchoStripArmed(), false, "shape-guessing машина должна быть disarmed при egressPlane ON");
        return await fn();
    } finally {
        for (const [k, v] of saved) {
            if (v === undefined) delete process.env[k];
            else process.env[k] = v;
        }
    }
}

// Прогоняет строку через фильтр чанками фиксированного размера и собирает результат.
function streamFixed(input: string, chunkSize: number, filter: TagEchoFilter): string {
    let out = "";
    for (let i = 0; i < input.length; i += chunkSize) {
        out += filter.push(input.slice(i, i + chunkSize));
    }
    out += filter.flush();
    return out;
}

// Прогоняет произвольный массив чанков через фильтр и вызывает flush().
function streamChunks(chunks: string[], filter: TagEchoFilter): string {
    let out = "";
    for (const c of chunks) out += filter.push(c);
    out += filter.flush();
    return out;
}

// Создаёт ReadableStream из массива текстовых SSE/JSONL чанков.
function streamOf(parts: string[]): ReadableStream<Uint8Array> {
    const enc = new TextEncoder();
    let idx = 0;
    return new ReadableStream<Uint8Array>({
        pull(controller) {
            if (idx < parts.length) controller.enqueue(enc.encode(parts[idx++]));
            else controller.close();
        },
    });
}

// Создаёт минимальный буферизующий mock ServerResponse для проверки пайпов plugin.ts.
function makeMockRes(): { res: http.ServerResponse; text: () => string } {
    const chunks: Buffer[] = [];
    const res = {
        destroyed: false,
        writableEnded: false,
        headersSent: true,
        write(chunk: Uint8Array | string): boolean {
            chunks.push(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : Buffer.from(chunk));
            return true;
        },
        end(chunk?: Uint8Array | string): void {
            if (chunk !== undefined) {
                chunks.push(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : Buffer.from(chunk));
            }
            this.writableEnded = true;
        },
        once(): void { /* drain mock */ },
    };
    return {
        res: res as unknown as http.ServerResponse,
        text: () => Buffer.concat(chunks).toString("utf8"),
    };
}

// Создаёт mock HandoffReply с записью текста и выдачей фиксированной серверной метки.
function makeMockReply(serverTag: string): {
    reply: HandoffReply;
    appended: string[];
    setTexts: string[];
    mintCount: () => number;
} {
    const appended: string[] = [];
    const setTexts: string[] = [];
    let mints = 0;
    let saved = false;
    const reply = {
        discarded: false,
        append(_key: string, _type: string, text: string) {
            appended.push(text);
        },
        setText(_key: string, text: string) {
            setTexts.push(text);
        },
        tool() {},
        replace() {},
        discard() {
            this.discarded = true;
        },
        save() {
            saved = true;
            return 1;
        },
        citation() {
            return serverTag;
        },
        mintEarly() {
            mints++;
            return serverTag;
        },
        foldEarly() {},
        anchorTag() {
            return null;
        },
        isSaved() {
            return saved;
        },
    };
    return { reply: reply as unknown as HandoffReply, appended, setTexts, mintCount: () => mints };
}

// Извлекает все JSON-события из сериализованного SSE-потока.
function parseSseJson(wire: string): Array<Record<string, unknown>> {
    const out: Array<Record<string, unknown>> = [];
    for (const block of wire.split("\n\n")) {
        const dataLines = block.split("\n").filter((l) => l.startsWith("data:"));
        if (dataLines.length === 0) continue;
        const payload = dataLines.map((l) => l.slice(5).replace(/^ /, "")).join("\n").trim();
        if (!payload || payload === "[DONE]") continue;
        out.push(JSON.parse(payload) as Record<string, unknown>);
    }
    return out;
}

// Создаёт минимальный RewriteCtx для проверки rewriteOpenaiJsonResponse и rewriteResponsesJsonResponse.
function fakeRewriteCtx(logs: string[]): RewriteCtx {
    return {
        core: {} as CompressionCore,
        session: createSession("s-lead-acp"),
        messages: [] as CoreMessage[],
        config: {} as unknown as Config,
        log: (m: string) => logs.push(m),
    };
}

// ===========================================================================
// 1. Посимвольный и потокенный стриминг канонических ведущих меток
// ===========================================================================

test("стриминг: реальная нарезка чанков gpt-6.3-astra на позиции 0 очищается чисто", () => {
    const chunks = [
        `${L}ac`,
        "p",
        ` dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}\n`,
        "В `desktop` включён режим",
    ];
    for (const mk of [() => createLeadingAcpCitationFilter(), () => createBiliArtifactFilter()]) {
        const drops: string[] = [];
        const f = mk === createLeadingAcpCitationFilter ? createLeadingAcpCitationFilter((s) => drops.push(s)) : createBiliArtifactFilter((s) => drops.push(s));
        const out = streamChunks(chunks, f);
        assert.equal(out, "В `desktop` включён режим");
        assert.equal(f.dropped(), true);
        assert.equal(f.stats().dropCount, 1);
        assert.equal(f.pending(), false);
        assert.equal(drops.length, 1);
    }
});

test("стриминг: посимвольный и произвольный чанкинг для всех канонических вариантов грамматики", () => {
    const variants = [
        `${TAG_RES}\nОтвет`,
        `${TAG_RES}\r\nОтвет`,
        `${TAG_REQ}Ответ`,
        `${TAG_AFTER_TYPE_RES}\nОтвет`,
        `${TAG_AFTER_TYPE_REQ_TIME}\r\nОтвет`,
        `${TAG_WITH_TIME}\nОтвет`,
        `${L}acp tokens="0" type="text"${R}m1${L}/acp${R}\nОтвет`,
    ];
    for (const sample of variants) {
        assert.equal(stripLeadingAcpCitations(sample), "Ответ", `whole-text для ${JSON.stringify(sample)}`);
        assert.equal(stripBiliArtifacts(sample), "Ответ", `stripBiliArtifacts для ${JSON.stringify(sample)}`);
        for (const step of [1, 2, 3, 5, 7]) {
            const f1 = createLeadingAcpCitationFilter();
            assert.equal(streamFixed(sample, step, f1), "Ответ", `leading step=${step}`);
            assert.equal(f1.dropped(), true);
            const f2 = createBiliArtifactFilter();
            assert.equal(streamFixed(sample, step, f2), "Ответ", `bili step=${step}`);
            assert.equal(f2.dropped(), true);
        }
    }
});

test("стриминг: разрез на границе закрывающего тега и перевода строки (LF, CRLF, одиночный CR, двойной LF, EOF)", () => {
    // Разрез ровно между \x3c/acp\x3e и \n
    {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(TAG_RES), "");
        assert.equal(f.pending(), true, "после полного тега фильтр ожидает опциональный \\r?\\n");
        assert.equal(f.push("\nТекст"), "Текст");
        assert.equal(f.flush(), "");
        assert.equal(f.dropped(), true);
    }
    // Разрез ровно между \x3c/acp\x3e\r и \n
    {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(`${TAG_RES}\r`), "");
        assert.equal(f.pending(), true);
        assert.equal(f.push("\nТекст"), "Текст");
        assert.equal(f.flush(), "");
        assert.equal(f.dropped(), true);
    }
    // Одиночный \r БЕЗ \n не относится к (?:\r?\n)? и обязан сохраниться
    {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(`${TAG_RES}\r`), "");
        assert.equal(f.push("Текст"), "\rТекст");
        assert.equal(f.flush(), "");
        assert.equal(stripLeadingAcpCitations(`${TAG_RES}\rТекст`), "\rТекст");
    }
    // Двойной \n\n: поглощается строго один \n, второй сохраняется
    {
        const f = createBiliArtifactFilter();
        const out = streamChunks([TAG_RES, "\n", "\nТекст"], f);
        assert.equal(out, "\nТекст");
        assert.equal(stripLeadingAcpCitations(`${TAG_RES}\n\nТекст`), "\nТекст");
    }
    // Поток закончился ровно на закрывающем теге (без перевода строки)
    {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(TAG_RES), "");
        assert.equal(f.flush(), "");
        assert.equal(f.dropped(), true);
        assert.equal(f.stats().dropCount, 1);
        assert.equal(f.stats().outputChars, 0);
    }
    // Поток закончился на одиночном \r после закрывающего тега
    {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(`${TAG_RES}\r`), "");
        assert.equal(f.flush(), "\r");
        assert.equal(f.dropped(), true);
        assert.equal(stripLeadingAcpCitations(`${TAG_RES}\r`), "\r");
    }
});

test("стриминг: непрерывная ведущая цепочка из двух и трёх канонических меток подряд", () => {
    const chain1 = `${TAG_RES_REASON}\n${TAG_RES}\nПолезный текст`;
    const chain2 = `${TAG_REQ}${TAG_AFTER_TYPE_RES}\r\n${TAG_WITH_TIME}\nПолезный текст`;
    for (const [sample, expectedDrops] of [[chain1, 2], [chain2, 3]] as const) {
        assert.equal(stripLeadingAcpCitations(sample), "Полезный текст");
        for (const step of [1, 2, 4]) {
            const f = createBiliArtifactFilter();
            assert.equal(streamFixed(sample, step, f), "Полезный текст", `step=${step}`);
            assert.equal(f.stats().dropCount, expectedDrops);
        }
    }
    // Разрез прямо между первой меткой, её \n и началом второй метки
    const f = createBiliArtifactFilter();
    const out = streamChunks([TAG_RES_REASON, "\n", `${L}ac`, "p", ` dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}`, "\nГотово"], f);
    assert.equal(out, "Готово");
    assert.equal(f.stats().dropCount, 2);
});

// ===========================================================================
// 2. Негативные кейсы: позиция > 0, неканонические теги, HTML, content preservation
// ===========================================================================

test("негативный: неканонические теги, HTML и невалидные канонико-подобные теги на позиции 0 не трогаются", () => {
    const longType = "a".repeat(65);
    const untouched = [
        NON_CANON_ECHO,
        `${L}div${R}Текст${L}/div${R}`,
        `${L}p${R}Абзац${L}/p${R}`,
        `${L}acp dir="other" tokens="1" type="text"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="abc" type="text"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1.K" type="text"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type=""${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="${longType}"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="text" extra="1"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="text" time="bad-date"${R}m00884${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="text"${R}m1234567890123456${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="text"${R}hello${L}/acp${R}\nТекст`,
        `${L}acp dir="res" tokens="1" type="text"${R}m00884${L}/acip${R}\nТекст`,
    ];
    for (const sample of untouched) {
        assert.equal(stripLeadingAcpCitations(sample), sample, `whole-text не должен менять: ${sample}`);
        assert.equal(containsLeadingAcpCitationText(sample), false, `containsLeadingAcpCitationText должен вернуть false: ${sample}`);
        for (const step of [1, 3]) {
            const f = createBiliArtifactFilter();
            assert.equal(streamFixed(sample, step, f), sample, `stream step=${step} не должен менять: ${sample}`);
            assert.equal(f.dropped(), false);
            assert.equal(f.stats().dropCount, 0);
        }
    }
});

test("негативный: позиция > 0 неприкосновенна — каноническая метка внутри текста, после пробела/кавычки/строки сохраняется байт-в-байт", () => {
    const midSamples = [
        ` ${TAG_RES}\nТекст`,
        `\`${TAG_RES}\``,
        `\n${TAG_RES}\nТекст`,
        `Первая строка\n${TAG_RES}\nВторая строка`,
        `| колонка | ${TAG_RES} |`,
        `Смотрите пример: ${TAG_RES} и далее`,
    ];
    for (const sample of midSamples) {
        assert.equal(stripLeadingAcpCitations(sample), sample, `whole-text сохраняет позицию > 0: ${sample}`);
        assert.equal(containsLeadingAcpCitationText(sample), false, `containsLeadingAcpCitationText false для позиции > 0: ${sample}`);
        for (const step of [1, 4]) {
            const f = createBiliArtifactFilter();
            assert.equal(streamFixed(sample, step, f), sample, `stream step=${step} сохраняет позицию > 0`);
            assert.equal(f.dropped(), false);
        }
    }
    // Ведущая метка на позиции 0 срезается, а точно такая же метка внутри текста остаётся байт-в-байт
    const combined = `${TAG_RES}\nПример в тексте: ${TAG_RES} конец`;
    assert.equal(stripLeadingAcpCitations(combined), `Пример в тексте: ${TAG_RES} конец`);
    const f = createBiliArtifactFilter();
    assert.equal(streamFixed(combined, 1, f), `Пример в тексте: ${TAG_RES} конец`);
    assert.equal(f.stats().dropCount, 1);
});

test("негативный: content preservation при обрыве потока на незавершённом префиксе", () => {
    const truncatedSamples = [
        `${L}`,
        `${L}ac`,
        `${L}acp dir="res"`,
        `${L}acp dir="res" tokens="1" type="text"${R}m00884${L}/ac`,
    ];
    for (const sample of truncatedSamples) {
        const f = createBiliArtifactFilter();
        assert.equal(f.push(sample), "", `незавершённый префикс удерживается: ${sample}`);
        assert.equal(f.pending(), true);
        assert.equal(f.flush(), sample, `flush() обязан вернуть незавершённые байты: ${sample}`);
        assert.equal(f.dropped(), false);
        assert.equal(f.pending(), false);
        assert.equal(f.stats().outputChars, sample.length);
    }
    // Полный ведущий тег + незавершённый второй тег на EOF: первый сброшен, второй сохранён
    const f = createBiliArtifactFilter();
    const partialSecond = `${L}acp dir="res"`;
    assert.equal(f.push(`${TAG_RES}\n${partialSecond}`), "");
    assert.equal(f.flush(), partialSecond);
    assert.equal(f.dropped(), true);
    assert.equal(f.stats().dropCount, 1);
    assert.equal(stripLeadingAcpCitations(`${TAG_RES}\n${partialSecond}`), partialSecond);
});

test("предикаты fast-path: mayStartBiliInternal и containsBiliInternalText корректно разделяют ведущие цитаты и прозу", () => {
    assert.equal(mayStartBiliInternal(`${L}`), true);
    assert.equal(mayStartBiliInternal(`${L}ac`), true);
    assert.equal(mayStartBiliInternal(`${L}acp`), true);
    assert.equal(mayStartBiliInternal(`${L}acp dir="res"`), true);
    assert.equal(containsBiliInternalText(`${TAG_RES}\nТекст`), true);
    assert.equal(containsBiliInternalText(JSON.stringify({ text: `${TAG_RES}\nТекст` })), true);
    assert.equal(containsBiliInternalText(NON_CANON_ECHO), false);
    assert.equal(containsBiliInternalText(JSON.stringify({ text: NON_CANON_ECHO })), false);
    assert.equal(containsBiliInternalText(`Внутри ${TAG_RES}`), false);
    assert.equal(containsBiliInternalText(JSON.stringify({ text: `Внутри ${TAG_RES}` })), false);
    assert.equal(mayStartBiliInternal("обычная проза"), false);
});

// ===========================================================================
// 3. Полный прогон через pipePluginResponsesWithStrip (Responses SSE + mintEarly)
// ===========================================================================

test("pipePluginResponsesWithStrip (disarmed): реальная нарезка delta и done/completed — ровно одна серверная метка, эхо модели удалено", async () => {
    await withEgressDefaultAsync(async () => {
        const rawTextWithEcho = `${TAG_RES}\nВ \`desktop\` включён режим.`;
        const sse = (type: string, data: unknown) => `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
        const events = [
            sse("response.created", { type: "response.created", response: { id: "resp_1", status: "in_progress" } }),
            sse("response.output_item.added", { type: "response.output_item.added", output_index: 0, item: { id: "msg_1", type: "message", role: "assistant", content: [] } }),
            sse("response.content_part.added", { type: "response.content_part.added", item_id: "msg_1", output_index: 0, content_index: 0, part: { type: "output_text", text: "" } }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_1", output_index: 0, content_index: 0, delta: `${L}ac` }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_1", output_index: 0, content_index: 0, delta: "p" }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_1", output_index: 0, content_index: 0, delta: ` dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}\n` }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_1", output_index: 0, content_index: 0, delta: "В `desktop` включён режим." }),
            sse("response.output_text.done", { type: "response.output_text.done", item_id: "msg_1", output_index: 0, content_index: 0, text: rawTextWithEcho }),
            sse("response.content_part.done", { type: "response.content_part.done", item_id: "msg_1", output_index: 0, content_index: 0, part: { type: "output_text", text: rawTextWithEcho } }),
            sse("response.output_item.done", { type: "response.output_item.done", output_index: 0, item: { id: "msg_1", type: "message", role: "assistant", content: [{ type: "output_text", text: rawTextWithEcho }] } }),
            sse("response.completed", { type: "response.completed", response: { id: "resp_1", status: "completed", output: [{ id: "msg_1", type: "message", role: "assistant", content: [{ type: "output_text", text: rawTextWithEcho }] }] } }),
        ];

        const { res, text } = makeMockRes();
        const mockReply = makeMockReply(SERVER_TAG);
        await pipePluginResponsesWithStrip(
            streamOf(events),
            res,
            undefined,
            undefined,
            undefined,
            undefined,
            undefined,
            undefined,
            undefined,
            mockReply.reply,
        );

        const wire = text();
        const frames = parseSseJson(wire);
        const deltas = frames.filter((f) => f.type === "response.output_text.delta").map((f) => String(f.delta ?? "")).join("");
        const expected = `${SERVER_TAG}В \`desktop\` включён режим.`;

        assert.equal(deltas, expected, "поток delta обязан содержать ровно одну серверную метку без эхо-метки модели");
        assert.ok(!wire.includes("m00884"), "эхо-метка m00884 не должна попадать на провод ни в одном фрейме");
        assert.equal(mockReply.mintCount(), 1, "mintEarly вызывается ровно один раз");
        assert.equal(mockReply.appended.join(""), "В `desktop` включён режим.", "reply.append получает чистый текст без эхо-метки");

        const textDone = frames.find((f) => f.type === "response.output_text.done");
        assert.equal(textDone?.text, expected, "response.output_text.done очищен до citeEvent и несёт ровно одну серверную метку");

        const partDone = frames.find((f) => f.type === "response.content_part.done");
        assert.equal((partDone?.part as Record<string, unknown> | undefined)?.text, expected, "response.content_part.done несёт ровно одну серверную метку");

        const itemDone = frames.find((f) => f.type === "response.output_item.done");
        const itemContent = ((itemDone?.item as Record<string, unknown> | undefined)?.content as Array<Record<string, unknown>> | undefined)?.[0];
        assert.equal(itemContent?.text, expected, "response.output_item.done несёт ровно одну серверную метку");

        const completed = frames.find((f) => f.type === "response.completed");
        const completedOutput = ((completed?.response as Record<string, unknown> | undefined)?.output as Array<Record<string, unknown>> | undefined)?.[0];
        const completedText = ((completedOutput?.content as Array<Record<string, unknown>> | undefined)?.[0])?.text;
        assert.equal(completedText, expected, "response.completed несёт ровно одну серверную метку");
    });
});

test("pipePluginResponsesWithStrip (disarmed): разрез между закрывающим тегом и \\n + две ведущие метки подряд", async () => {
    await withEgressDefaultAsync(async () => {
        const rawTextWithDoubleEcho = `${TAG_RES_REASON}\n${TAG_RES}\nФинальный ответ.`;
        const sse = (type: string, data: unknown) => `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
        const events = [
            sse("response.created", { type: "response.created", response: { id: "resp_2", status: "in_progress" } }),
            sse("response.output_item.added", { type: "response.output_item.added", output_index: 0, item: { id: "msg_2", type: "message", role: "assistant", content: [] } }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_2", output_index: 0, content_index: 0, delta: TAG_RES_REASON }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_2", output_index: 0, content_index: 0, delta: `\n${L}ac` }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_2", output_index: 0, content_index: 0, delta: `p dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}` }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_2", output_index: 0, content_index: 0, delta: "\nФинальный ответ." }),
            sse("response.output_text.done", { type: "response.output_text.done", item_id: "msg_2", output_index: 0, content_index: 0, text: rawTextWithDoubleEcho }),
            sse("response.completed", { type: "response.completed", response: { id: "resp_2", status: "completed", output: [{ id: "msg_2", type: "message", role: "assistant", content: [{ type: "output_text", text: rawTextWithDoubleEcho }] }] } }),
        ];
        const { res, text } = makeMockRes();
        const mockReply = makeMockReply(SERVER_TAG);
        await pipePluginResponsesWithStrip(streamOf(events), res, undefined, undefined, undefined, undefined, undefined, undefined, undefined, mockReply.reply);
        const wire = text();
        const frames = parseSseJson(wire);
        const deltas = frames.filter((f) => f.type === "response.output_text.delta").map((f) => String(f.delta ?? "")).join("");
        assert.equal(deltas, `${SERVER_TAG}Финальный ответ.`);
        assert.equal(frames.find((f) => f.type === "response.output_text.done")?.text, `${SERVER_TAG}Финальный ответ.`);
        assert.ok(!wire.includes("m00884") && !wire.includes("m00885"));
    });
});

test("pipePluginResponsesWithStrip (disarmed): защита fast-path — метка внутри текста после обычного первого чанка сохраняется байт-в-байт", async () => {
    await withEgressDefaultAsync(async () => {
        const fullText = `Смотрите пример: ${TAG_RES} — конец.`;
        const sse = (type: string, data: unknown) => `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
        const events = [
            sse("response.created", { type: "response.created", response: { id: "resp_mid", status: "in_progress" } }),
            sse("response.output_item.added", { type: "response.output_item.added", output_index: 0, item: { id: "msg_mid", type: "message", role: "assistant", content: [] } }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_mid", output_index: 0, content_index: 0, delta: "Смотрите пример: " }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_mid", output_index: 0, content_index: 0, delta: TAG_RES }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_mid", output_index: 0, content_index: 0, delta: " — конец." }),
            sse("response.output_text.done", { type: "response.output_text.done", item_id: "msg_mid", output_index: 0, content_index: 0, text: fullText }),
            sse("response.completed", { type: "response.completed", response: { id: "resp_mid", status: "completed", output: [{ id: "msg_mid", type: "message", role: "assistant", content: [{ type: "output_text", text: fullText }] }] } }),
        ];

        const { res, text } = makeMockRes();
        const mockReply = makeMockReply(SERVER_TAG);
        await pipePluginResponsesWithStrip(streamOf(events), res, undefined, undefined, undefined, undefined, undefined, undefined, undefined, mockReply.reply);

        const frames = parseSseJson(text());
        const deltas = frames.filter((f) => f.type === "response.output_text.delta").map((f) => String(f.delta ?? "")).join("");
        const expected = `${SERVER_TAG}${fullText}`;
        assert.equal(deltas, expected, "каноническая метка на позиции > 0 должна сохраниться в delta-потоке");
        const textDone = frames.find((f) => f.type === "response.output_text.done");
        assert.equal(textDone?.text, expected, "каноническая метка на позиции > 0 должна сохраниться в output_text.done");
    });
});

test("pipePluginResponsesWithStrip (disarmed): неканонический тег на позиции 0 сохраняется байт-в-байт", async () => {
    await withEgressDefaultAsync(async () => {
        const sse = (type: string, data: unknown) => `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
        const events = [
            sse("response.created", { type: "response.created", response: { id: "resp_nc", status: "in_progress" } }),
            sse("response.output_text.delta", { type: "response.output_text.delta", item_id: "msg_nc", output_index: 0, content_index: 0, delta: NON_CANON_ECHO }),
            sse("response.output_text.done", { type: "response.output_text.done", item_id: "msg_nc", output_index: 0, content_index: 0, text: NON_CANON_ECHO }),
            sse("response.completed", { type: "response.completed", response: { id: "resp_nc", status: "completed", output: [{ id: "msg_nc", type: "message", role: "assistant", content: [{ type: "output_text", text: NON_CANON_ECHO }] }] } }),
        ];

        const { res, text } = makeMockRes();
        await pipePluginResponsesWithStrip(streamOf(events), res);
        const frames = parseSseJson(text());
        const deltas = frames.filter((f) => f.type === "response.output_text.delta").map((f) => String(f.delta ?? "")).join("");
        assert.equal(deltas, NON_CANON_ECHO);
        assert.equal(frames.find((f) => f.type === "response.output_text.done")?.text, NON_CANON_ECHO);
    });
});

// ===========================================================================
// 4. Другие потоковые пайпы (chat SSE, JSONL commandcode, compress-loop)
// ===========================================================================

test("pipePluginChatWithStrip (openai, disarmed): ведущая метка срезается, метка в середине после fast-path сохраняется", async () => {
    await withEgressDefaultAsync(async () => {
        // Позитивный: ведущая эхо-метка по чанкам
        {
            const events = [
                `data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: { content: `${L}ac` } }] })}\n\n`,
                `data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: { content: `p dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}` } }] })}\n\n`,
                `data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: { content: "\nПривет" } }] })}\n\n`,
                `data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
                "data: [DONE]\n\n",
            ];
            const { res, text } = makeMockRes();
            await pipePluginChatWithStrip(streamOf(events), res, "openai");
            const out = parseSseJson(text())
                .map((f) => String(((f.choices as Array<Record<string, unknown>>)?.[0]?.delta as Record<string, unknown>)?.content ?? ""))
                .join("");
            assert.equal(out, "Привет");
        }
        // Негативный: обычный первый чанк + каноническая метка во втором чанке
        {
            const events = [
                `data: ${JSON.stringify({ id: "c2", choices: [{ index: 0, delta: { content: "Пример: " } }] })}\n\n`,
                `data: ${JSON.stringify({ id: "c2", choices: [{ index: 0, delta: { content: TAG_RES } }] })}\n\n`,
                `data: ${JSON.stringify({ id: "c2", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
                "data: [DONE]\n\n",
            ];
            const { res, text } = makeMockRes();
            await pipePluginChatWithStrip(streamOf(events), res, "openai");
            const out = parseSseJson(text())
                .map((f) => String(((f.choices as Array<Record<string, unknown>>)?.[0]?.delta as Record<string, unknown>)?.content ?? ""))
                .join("");
            assert.equal(out, `Пример: ${TAG_RES}`);
        }
    });
});

test("pipePluginChatWithStrip (anthropic и google, disarmed): ведущая метка срезается, метка на позиции > 0 сохраняется", async () => {
    await withEgressDefaultAsync(async () => {
        // Anthropic: ведущая метка + позитивный/негативный
        const anthEv = (type: string, data: unknown) => `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
        const anthPos = [
            anthEv("content_block_start", { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } }),
            anthEv("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: `${L}ac` } }),
            anthEv("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: `p dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}\nАнтропик` } }),
            anthEv("content_block_stop", { type: "content_block_stop", index: 0 }),
            anthEv("message_stop", { type: "message_stop" }),
        ];
        const rAnthPos = makeMockRes();
        await pipePluginChatWithStrip(streamOf(anthPos), rAnthPos.res, "anthropic");
        const anthPosText = parseSseJson(rAnthPos.text())
            .filter((f) => f.type === "content_block_delta")
            .map((f) => String((f.delta as Record<string, unknown> | undefined)?.text ?? ""))
            .join("");
        assert.equal(anthPosText, "Антропик");

        const anthNeg = [
            anthEv("content_block_start", { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } }),
            anthEv("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "Префикс " } }),
            anthEv("content_block_delta", { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: TAG_RES } }),
            anthEv("content_block_stop", { type: "content_block_stop", index: 0 }),
            anthEv("message_stop", { type: "message_stop" }),
        ];
        const rAnthNeg = makeMockRes();
        await pipePluginChatWithStrip(streamOf(anthNeg), rAnthNeg.res, "anthropic");
        const anthNegText = parseSseJson(rAnthNeg.text())
            .filter((f) => f.type === "content_block_delta")
            .map((f) => String((f.delta as Record<string, unknown> | undefined)?.text ?? ""))
            .join("");
        assert.equal(anthNegText, `Префикс ${TAG_RES}`);

        // Google: ведущая метка + защита fast-path на позиции > 0
        const gPos = [
            `data: ${JSON.stringify({ candidates: [{ index: 0, content: { role: "model", parts: [{ text: `${L}acp dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}` }] } }] })}\n\n`,
            `data: ${JSON.stringify({ candidates: [{ index: 0, content: { role: "model", parts: [{ text: "\nДжемини" }] }, finishReason: "STOP" }] })}\n\n`,
        ];
        const rGPos = makeMockRes();
        await pipePluginChatWithStrip(streamOf(gPos), rGPos.res, "google");
        const gPosText = parseSseJson(rGPos.text())
            .map((f) => String((((f.candidates as Array<Record<string, unknown>>)?.[0]?.content as Record<string, unknown>)?.parts as Array<Record<string, unknown>>)?.[0]?.text ?? ""))
            .join("");
        assert.equal(gPosText, "Джемини");

        const gNeg = [
            `data: ${JSON.stringify({ candidates: [{ index: 0, content: { role: "model", parts: [{ text: "Префикс " }] } }] })}\n\n`,
            `data: ${JSON.stringify({ candidates: [{ index: 0, content: { role: "model", parts: [{ text: TAG_RES }] }, finishReason: "STOP" }] })}\n\n`,
        ];
        const rGNeg = makeMockRes();
        await pipePluginChatWithStrip(streamOf(gNeg), rGNeg.res, "google");
        const gNegText = parseSseJson(rGNeg.text())
            .map((f) => String((((f.candidates as Array<Record<string, unknown>>)?.[0]?.content as Record<string, unknown>)?.parts as Array<Record<string, unknown>>)?.[0]?.text ?? ""))
            .join("");
        assert.equal(gNegText, `Префикс ${TAG_RES}`);
    });
});

test("pipePluginJsonlWithStrip (commandcode, disarmed): ведущая метка срезается, метка внутри текста сохраняется", async () => {
    await withEgressDefaultAsync(async () => {
        const lines = [
            JSON.stringify({ type: "text-delta", text: `${L}ac` }) + "\n",
            JSON.stringify({ type: "text-delta", text: `p dir="res" tokens="1" type="text"${R}m00884${L}/acp${R}\n` }) + "\n",
            JSON.stringify({ type: "text-delta", text: `Текст и ${TAG_REQ}` }) + "\n",
            JSON.stringify({ type: "finish", finishReason: "stop" }) + "\n",
        ];
        const { res, text } = makeMockRes();
        await pipePluginJsonlWithStrip(streamOf(lines), res);
        const joined = text()
            .trim()
            .split("\n")
            .map((l) => JSON.parse(l) as Record<string, unknown>)
            .filter((ev) => ev.type === "text-delta")
            .map((ev) => String(ev.text ?? ""))
            .join("");
        assert.equal(joined, `Текст и ${TAG_REQ}`);
    });
});

test("runCompressLoop (disarmed, #8920-7 без BILI_ROLLOUT_TAG_ECHO_IN_EGRESS): ведущее эхо модели удалено, на проводе ровно одна серверная метка", async () => {
    await withEgressDefaultAsync(async () => {
        const session = createSession("s-lead-8920-disarmed");
        const mockReply = makeMockReply(SERVER_TAG);
        const ctx = {
            core: { compress: () => { throw new Error("unexpected compress"); } } as unknown as CompressionCore,
            session,
            messages: [] as CoreMessage[],
            config: { enabled: true } as unknown as Config,
            log: () => {},
            reply: mockReply.reply,
        };
        const sse = [
            `data: ${JSON.stringify({ id: "cmpl_1", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, delta: { role: "assistant", content: `${TAG_REQ}\nМир` }, finish_reason: null }] })}\n\n`,
            `data: ${JSON.stringify({ id: "cmpl_1", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`,
            "data: [DONE]\n\n",
        ];
        const adapter = createOpenaiAdapter({ model: "m", messages: [] }, undefined, "protocol", buildCompressSystemPrompt());
        const bufs: Buffer[] = [];
        for await (const chunk of runCompressLoop(streamOf(sse), ctx, { model: "m", messages: [] }, { url: "http://mock", headers: {} }, adapter)) {
            bufs.push(chunk);
        }
        const wire = Buffer.concat(bufs).toString("utf8");
        const content = parseSseJson(wire)
            .map((f) => String(((f.choices as Array<Record<string, unknown>>)?.[0]?.delta as Record<string, unknown>)?.content ?? ""))
            .join("");
        assert.equal(content, `${SERVER_TAG}Мир`);
        assert.ok(!wire.includes("m00006"), "эхо-метка модели m00006 не должна попадать на провод");
    });
});

// ===========================================================================
// 5. Non-stream JSON пути при egressPlane ON и выключенном tagEchoInEgress
// ===========================================================================

test("non-stream JSON (disarmed): rewriteOpenaiJsonResponse очищает ведущие цитаты и сохраняет позицию > 0 и неканонические теги", () => {
    type OpenaiBody = { choices: Array<{ message: { content: string }; finish_reason: string }> };
    const bodyOf = (content: string): OpenaiBody => ({ choices: [{ message: { content }, finish_reason: "stop" }] });

    withEgressDefault(() => {
        // Позитивный: одна и две ведущие канонические метки
        const logs1: string[] = [];
        const out1 = rewriteOpenaiJsonResponse(bodyOf(`${TAG_RES_REASON}\n${TAG_RES}\nОтвет OpenAI`), fakeRewriteCtx(logs1)) as OpenaiBody;
        assert.equal(out1.choices[0].message.content, "Ответ OpenAI");

        // Негативный: каноническая метка внутри текста (позиция > 0) не трогается и не логируется
        const logs2: string[] = [];
        const mid = `Префикс ${TAG_RES} суффикс`;
        const out2 = rewriteOpenaiJsonResponse(bodyOf(mid), fakeRewriteCtx(logs2)) as OpenaiBody;
        assert.equal(out2.choices[0].message.content, mid);
        assert.deepEqual(logs2, []);

        // Негативный (#9484): неканонический тег на позиции 0 не трогается и не логируется
        const logs3: string[] = [];
        const out3 = rewriteOpenaiJsonResponse(bodyOf(NON_CANON_ECHO), fakeRewriteCtx(logs3)) as OpenaiBody;
        assert.equal(out3.choices[0].message.content, NON_CANON_ECHO);
        assert.deepEqual(logs3, []);
    });
});

test("non-stream JSON (disarmed): rewriteResponsesJsonResponse очищает ведущие цитаты и сохраняет позицию > 0 и неканонические теги", () => {
    type RespBody = { output: Array<{ type: string; role: string; content: Array<{ type: string; text: string }> }> };
    const bodyOf = (text: string): RespBody => ({
        output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text }] }],
    });
    const textOf = (b: RespBody): string => b.output[0].content[0].text;

    withEgressDefault(() => {
        // Позитивный: ведущая каноническая метка в Responses JSON
        const logs1: string[] = [];
        const out1 = rewriteResponsesJsonResponse(bodyOf(`${TAG_RES}\nОтвет Responses`), fakeRewriteCtx(logs1)) as RespBody;
        assert.equal(textOf(out1), "Ответ Responses");

        // Негативный: каноническая метка внутри текста сохраняется байт-в-байт и не логируется
        const logs2: string[] = [];
        const mid = `Внутри ответа: ${TAG_RES}`;
        const out2 = rewriteResponsesJsonResponse(bodyOf(mid), fakeRewriteCtx(logs2)) as RespBody;
        assert.equal(textOf(out2), mid);
        assert.deepEqual(logs2, []);

        // Негативный (#9484): неканонический тег сохраняется байт-в-байт и не логируется
        const logs3: string[] = [];
        const out3 = rewriteResponsesJsonResponse(bodyOf(NON_CANON_ECHO), fakeRewriteCtx(logs3)) as RespBody;
        assert.equal(textOf(out3), NON_CANON_ECHO);
        assert.deepEqual(logs3, []);
    });
});

test("non-stream JSON (disarmed): stripAnthropicText (exactOnly=true) и pipePluginJson очищают ведущие цитаты и сохраняют негативные случаи", async () => {
    withEgressDefault(() => {
        const anthPos = stripAnthropicText(
            { content: [{ type: "text", text: `${TAG_RES}\nОтвет Anthropic` }], delta: { text: `${TAG_REQ}\nДельта` } },
            false,
            undefined,
            true,
        );
        assert.equal(anthPos.content[0].text, "Ответ Anthropic");
        assert.equal(anthPos.delta.text, "Дельта");

        const anthNeg = stripAnthropicText(
            { content: [{ type: "text", text: `Внутри ${TAG_RES}` }], delta: { text: NON_CANON_ECHO } },
            false,
            undefined,
            true,
        );
        assert.equal(anthNeg.content[0].text, `Внутри ${TAG_RES}`);
        assert.equal(anthNeg.delta.text, NON_CANON_ECHO);
    });

    // pipePluginJson (responses) с reply: ведущая эхо-метка удалена, остаётся ровно одна серверная метка
    await withEgressDefaultAsync(async () => {
        const body = JSON.stringify({
            output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: `${TAG_RES}\nОтвет JSON` }] }],
        });
        const { res, text } = makeMockRes();
        const mockReply = makeMockReply(SERVER_TAG);
        await pipePluginJson(streamOf([body]), res, undefined, "responses", undefined, undefined, undefined, mockReply.reply);
        const parsed = JSON.parse(text()) as { output: Array<{ content: Array<{ text: string }> }> };
        assert.equal(parsed.output[0].content[0].text, `${SERVER_TAG}Ответ JSON`);
        assert.ok(!text().includes("m00884"));
    });
});
