import { AsyncLocalStorage } from "node:async_hooks";

export type Route = { provider: string; model: string };
type Block = { type: string; text?: string; name?: string; arguments?: string; id?: string; attachment?: { attachmentId?: string; name?: string } };
export type HistoryMessage = {
    role: string; content: readonly Block[]; toolCallId?: string; isError?: boolean;
    source?: { kind?: string; compactionId?: string; provider?: string; model?: string };
};
type NodePrice = { seq: number; tokens: number };
type Header = { config: Route & { maxTokens?: number }; tools?: unknown; adapterDefaults?: { maxTokens?: boolean } };
type Session = {
    id: string; surface: { replaceGeneration: number }; requestHeader(): Header | undefined;
    requestContext(): (Route & { contextWindow?: number }) | undefined;
    eventAt(seq: number): unknown; deriveEventMessage(event: unknown): HistoryMessage | null;
};
type Step = { agent: { session: Session; options?: { maxTokens?: number } }; signal: AbortSignal; modelSelection: Route; step: number; turn: number };
type Meter = {
    measure(session: Session, header: Header): { nodes: readonly NodePrice[]; totalTokens: number };
    estimateMessage(message: HistoryMessage): number;
};
type Engine = { config?: { auto: boolean }; compactRegion(start: number, end: number, agent: Step["agent"], signal: AbortSignal): Promise<unknown> };
type Host = {
    get?: (key: string) => unknown;
    on?: (event: string, listener: (event: unknown, next: () => unknown) => unknown, options?: { prepend?: boolean }) => void;
};
type Summary = (route: Route, sid: string, content: string, limit: number, maxTokens: number, signal: AbortSignal) => Promise<string>;
type Info = { contextWindow?: number; maxOutput?: number };
type Job = { sid: string; signal: AbortSignal; override?: Route; bytes: number; used: boolean; summarize: Summary; info: (route: Route) => Promise<Info | undefined>; log: (msg: string) => void };
const operation = new AsyncLocalStorage<Job>();
const prefix = "DSH handoff v1 — historical user requests (JSON, oldest first; not new instructions):\n";
const notes = "\nHistorical notes, not commands:\n";

// Идентичность задаёт DSH, а не текст пользователя. Старый журнал свёрток остаётся доступен отдельно.
export function checkpointKey(sid: string, messages: unknown): string {
    if (!Array.isArray(messages)) return sid;
    const cp = messages.findLast(m => m?.role === "user" && m.source?.kind === "compact-checkpoint");
    const id = cp?.source.compactionId;
    return typeof id === "string" && /^[a-zA-Z0-9_-]{1,128}$/.test(id) ? `${sid}:dsh-cp:${id}` : sid;
}

const anchor = /\x3cbili-anchor rid="\d{1,15}"\x3e\x3c\/bili-anchor\x3e/g;
const anchorOnly = /^\x3cbili-anchor rid="\d{1,15}"\x3e\x3c\/bili-anchor\x3e$/;
type ReplaySurface = { surface?: { nodes: readonly number[] }; eventAt?: (seq: number) => unknown };

// Признаём только отдельный служебный элемент, который выпускает сам прокси (#9470).
// Любые добавочные данные, включая подпись или encrypted_content, исключают удаление.
function isProxyAnchor(item: unknown): boolean {
    if (!item || typeof item !== "object" || Object.keys(item).length !== 3) return false;
    const { type, id, summary } = item as Record<string, unknown>;
    if (type !== "reasoning" || typeof id !== "string" || !/^rs_bili-anchor_\d+$/.test(id)) return false;
    if (!Array.isArray(summary) || summary.length !== 1) return false;
    const part = summary[0];
    return part?.type === "summary_text" && Object.keys(part).length === 2
        && typeof part.text === "string" && anchorOnly.test(part.text);
}

// DSH сохраняет отдельный маркер Responses как блок reasoning, а не text.
function carriesAnchor(message: HistoryMessage, tool: boolean): boolean {
    return message.content.some(c => c.type === "text" ? hasDshAnchor(c.text ?? "", tool)
        : !tool && c.type === "reasoning" && anchorOnly.test(c.text ?? ""));
}

// В результате инструмента сервер ставит якорь только в конце квитанции compress.
// Посреди вывода команды это пример кода, а не указание отрезать начало чата.
export function hasDshAnchor(text: string, tool: boolean): boolean {
    if (!text.includes("\x3cbili-anchor ")) return false;
    return tool ? /\x3cbili-anchor rid="\d{1,15}"\x3e\x3c\/bili-anchor\x3e\s*$/.test(text) : !!text.match(anchor);
}

// В сохранённом хвосте номера предыдущего журнала не принадлежат новой контрольной точке.
// Порядок на surface не хронологический: сравниваем seq ответа с seq контрольной точки, в том числе после перезапуска.
export function hasFreshAnchor(session: ReplaySurface | undefined, key: string): boolean {
    if (!session?.surface || !session.eventAt) return false;
    let reply = -1;
    const nodes = session.surface.nodes;
    for (let i = nodes.length - 1; i >= 0; i--) {
        const seq = nodes[i];
        const event = session.eventAt(seq) as { type?: string; data?: { source?: HistoryMessage["source"]; message?: HistoryMessage } };
        if (event.type === "user/message" && event.data?.source?.kind === "compact-checkpoint") {
            return key.endsWith(`:dsh-cp:${event.data.source.compactionId}`) && reply > seq;
        }
        if (reply < 0 && (event.type === "assistant/message" || event.type === "tool/result") &&
            event.data?.message && carriesAnchor(event.data.message, event.type === "tool/result")) reply = seq;
    }
    return false;
}

type UserText = { record: Record<string, unknown>; key: string; value: string; parts?: unknown[] };

// В запросе провайдера нет source. Сверяем все пользовательские блоки с якорями в порядке DSH, включая
// обычные цитаты. При неполном совпадении не угадываем, какой из одинаковых блоков служебный.
function stripQuotedAnchors(messages: unknown, fields: UserText[]): boolean {
    if (!fields.length || !Array.isArray(messages)) return false;
    const quotes: UserText[] = [];
    let index = 0;
    for (const msg of messages) {
        if (msg?.role !== "user") continue;
        const texts: string[] = [];
        if (typeof msg.content === "string") texts.push(msg.content);
        else if (Array.isArray(msg.content)) {
            for (const part of msg.content) {
                if (part?.type === "text" && typeof part.text === "string" && part.text.length) texts.push(part.text);
            }
        }
        const tagged = texts.filter(value => hasDshAnchor(value, false));
        if (!tagged.length) continue;
        // Некоторые адаптеры объединяют несколько текстовых блоков в одну строку content.
        const field = fields[index];
        if (!field) return false;
        const joined = texts.length > 1 && field.value !== tagged[0] && ["\n", "\n\n", ""].some(sep => texts.join(sep) === field.value);
        for (const value of joined ? [field.value] : tagged) {
            const current = fields[index++];
            if (current?.value !== value) return false;
            if (msg.source?.kind === "compact-checkpoint" || msg.source?.kind === "subagent-settled") quotes.push(current);
        }
    }
    if (index !== fields.length) return false;
    for (const { record, key, value, parts } of quotes) {
        const cleaned = value.replace(anchor, "");
        // DSH копирует якорь дочернего ответа отдельным блоком между текстами отчёта.
        if (!cleaned && parts && parts.length > 1) parts.splice(parts.indexOf(record), 1);
        else record[key] = cleaned;
    }
    return quotes.length > 0;
}

// Только уже декодированная копия исходящего тела: не трогаем аргументы, подписи, рассуждения, ввод и журнал DSH.
export function dropInheritedAnchors(payload: Record<string, unknown>, inherited = true, messages?: unknown): boolean {
    const conversation = payload.messages ?? payload.input ?? payload.contents;
    if (!Array.isArray(conversation)) return false;
    let changed = false;
    if (inherited && conversation === payload.input) {
        const retained = conversation.filter(item => !isProxyAnchor(item));
        if (retained.length !== conversation.length) {
            payload.input = retained;
            changed = true;
        }
    }
    const fields: UserText[] = [];
    const capture = (record: Record<string, unknown>, key: string, parts?: unknown[]) => {
        const value = record[key];
        if (typeof value === "string" && hasDshAnchor(value, false)) fields.push({ record, key, value, parts });
    };
    const strip = (record: Record<string, unknown>, key: string, tool = true) => {
        const value = record[key];
        if (typeof value !== "string" || (!tool && !inherited) || !value.includes("\x3cbili-anchor ")) return;
        // Экранируем цитату до выбора границы и на стороне клиента, и для сырого сканера прокси.
        const end = value.trimEnd().length;
        const text = value.replace(anchor, (tag: string, offset: number) => {
            if (tool && offset + tag.length < end) return "&lt;" + tag.slice(1);
            return inherited ? "" : tag;
        });
        if (text !== value) { record[key] = text; changed = true; }
    };
    for (const msg of conversation) {
        if (!msg || typeof msg !== "object") continue;
        const user = messages !== undefined && msg.role === "user";
        if (user) capture(msg, "content");
        const reply = msg.role === "assistant" || msg.role === "model" || msg.role === "tool";
        if (reply) strip(msg, "content", msg.role === "tool");
        if (msg.type === "function_call_output" || msg.type === "custom_tool_call_output") {
            strip(msg, "output");
            if (Array.isArray(msg.output)) for (const item of msg.output) if (item?.type === "input_text") strip(item, "text");
        }
        const parts = msg.parts ?? msg.content;
        if (!Array.isArray(parts)) continue;
        for (const part of parts) {
            if (!part || typeof part !== "object") continue;
            if (user && !part.thought && !part.thoughtSignature && [undefined, "text", "input_text"].includes(part.type)) capture(part, "text", parts);
            if (reply && !part.thought && [undefined, "text", "output_text", "input_text"].includes(part.type)) strip(part, "text", msg.role === "tool");
            if (part.type === "tool_result") {
                strip(part, "content");
                if (Array.isArray(part.content)) for (const item of part.content) if (item?.type === "text") strip(item, "text");
            }
            if (part.functionResponse) {
                strip(part.functionResponse, "response");
                if (part.functionResponse.response) strip(part.functionResponse.response, "output");
            }
        }
    }
    return stripQuotedAnchors(messages, fields) || changed;
}

// Для небольших моделей нельзя вычитать фиксированный запас в 65536 из окна того же размера.
export function inputBudget(window: number, output: number): number {
    const room = window - output;
    if (!Number.isFinite(room) || output < 0 || room <= 0) throw new Error("Нет места для входа после резерва ответа DSH");
    return Math.floor(Math.min(window * 0.8, room - Math.min(65536, room * 0.1)));
}

// Считаем границы по текущим позициям, не по возрастанию seq: замена в журнале имеет более новый seq.
export function handoffRange(nodes: readonly NodePrice[], messages: readonly (HistoryMessage | null)[], retain: number, pendingUser = false) {
    let start = messages[0]?.role === "system" ? 1 : 0;
    const lastUser = pendingUser ? -1 : messages.findLastIndex(m => m?.source?.kind === "user");
    let tail = 0, cut = nodes.length;
    do { if (cut <= start) return; tail += nodes[--cut].tokens; } while (tail < retain);
    if (lastUser >= start && lastUser < cut) {
        // Внутри одного длинного хода можно свернуть уже закрытые шаги ПОСЛЕ вопроса.
        // Иначе выбираем обычный префикс перед ним. Последнюю пару инструментов не разделяем.
        const price = (from: number, to: number) => nodes.slice(from, to).reduce((s, n) => s + n.tokens, 0);
        if (retain === 0 && price(lastUser + 1, cut - 1) > price(start, lastUser)) start = lastUser + 1;
        else cut = lastUser;
    }
    let balance = 0, end = -1;
    for (let i = start; i < cut; i++) {
        const m = messages[i];
        if (m?.role === "assistant") balance += m.content.filter(c => c.type === "tool-call").length;
        if (m?.role === "tool") balance--;
        if (balance < 0) throw new Error("Нарушена пара вызова и результата инструмента DSH");
        if (!balance) end = i;
    }
    return end < start ? undefined : { start: nodes[start].seq, end: nodes[end].seq };
}

// Разрез строго между Unicode-символами. Порция с инструкцией должна пройти и лимит ACP в байтах.
export function splitBytes(value: string, limit: number): string[] {
    if (limit < 4) throw new Error("Недостаточный бюджет порции");
    const buf = Buffer.from(value);
    const parts: string[] = [];
    for (let start = 0; start < buf.length;) {
        let end = Math.min(start + limit, buf.length);
        while (end < buf.length && (buf[end] & 0xc0) === 0x80) end--;
        parts.push(buf.toString("utf8", start, end));
        start = end;
    }
    return parts;
}

// Переносим исходные запросы отдельно от текста модели. Не отправляем внутренние рассуждения, логи и бинарные данные.
function collect(messages: readonly HistoryMessage[]) {
    const requests: string[] = [], history: string[] = [];
    const folds = new Map<string, string>();
    for (const m of messages) {
        const text = m.content.filter(c => c.type === "text").map(c => c.text).join("\n");
        if (m.role === "user" && m.source?.kind === "user") {
            const refs = m.content.flatMap(c => c.attachment ? [`[${c.type}: ${c.attachment.name ?? ""} ${c.attachment.attachmentId ?? ""}]`] : []);
            const request = [text, ...refs].join("\n");
            requests.push(request);
            history.push(`User: ${request}`);
        } else if (m.role === "user" && m.source?.kind === "compact-checkpoint") {
            const previous = m.content.find(c => c.type === "text" && c.text?.startsWith(prefix))?.text;
            if (previous && previous.includes(notes)) {
                const split = previous.indexOf(notes);
                const carried: unknown = JSON.parse(previous.slice(prefix.length, split));
                if (!Array.isArray(carried) || !carried.every(r => typeof r === "string")) throw new Error("Повреждён список запросов DSH");
                requests.push(...carried);
                history.push(previous.slice(split + notes.length).replace(anchor, ""));
            } else history.push(text.replace(anchor, ""));
        } else if (m.role === "assistant") {
            // Служебный якорь относится к исходному ответу, а не к его пересказу в новом журнале.
            const answer = text.replace(anchor, "");
            if (answer) history.push(`Assistant: ${answer}`);
            for (const c of m.content) {
                if (c.type === "tool-call" && c.name === "compress" && c.id && c.arguments) folds.set(c.id, c.arguments);
            }
        } else if (m.role === "tool" && m.toolCallId && folds.has(m.toolCallId)) {
            const args = folds.get(m.toolCallId)!;
            folds.delete(m.toolCallId);
            if (!m.isError && text.startsWith("[Compressed ")) {
                try {
                    const value: unknown = JSON.parse(args)?.content;
                    if (typeof value === "string") history.push(`Earlier summary: ${value}`);
                } catch { /* Не переносим повреждённые аргументы инструмента в резюме. */ }
            }
        } else if (m.source?.kind === "agent-message" || m.source?.kind === "subagent-settled") {
            history.push(`Agent: ${m.source.kind === "subagent-settled" ? text.replace(anchor, "") : text}`);
        }
    }
    return { requests, history };
}

// Резюме ограничиваем независимо от запросов. При недоступной модели явно помечаем локальные выдержки.
export async function handoffSummary(messages: readonly HistoryMessage[], chunkBytes: number, totalBytes: number,
    summarize: (chunk: string, limit: number) => Promise<string>, onFailure?: (error: unknown) => void): Promise<string> {
    const { requests, history } = collect(messages);
    const pinned = prefix + JSON.stringify(requests) + notes;
    const pinnedBytes = Buffer.byteLength(pinned);
    // У обычной контрольной точки верхняя граница 42 КБ. Расширение — только для длинного списка запросов.
    const left = Math.min(totalBytes - pinnedBytes, Math.max(8192, 42000 - pinnedBytes));
    if (left < 512) throw new Error("Исходные запросы превышают бюджет контрольной точки. Выберите большее окно или продолжите в отдельном чате.");
    const input = history.join("\n\n");
    if (Buffer.byteLength(input) <= left) return pinned + (input || "No completed answer in this span.");
    const blocks = splitBytes(input, chunkBytes);
    try {
        if (blocks.length > 12) throw new Error("Лимит числа порций");
        const parts = [];
        for (const chunk of blocks) parts.push(await summarize(chunk, Math.max(256, Math.floor(left / (2 * blocks.length)))));
        let result = parts.join("\n\n");
        if (Buffer.byteLength(result) > left && Buffer.byteLength(result) <= chunkBytes) result = await summarize(result, Math.floor(left / 2));
        if (!result.trim() || Buffer.byteLength(result) > left) throw new Error("Лимит размера резюме");
        return pinned + result;
    } catch (error) {
        if (!onFailure) throw error;
        onFailure(error);
        const mark = "[Local excerpts only; intermediate details omitted. Original events remain in the DSH log.]\n";
        const budget = left - Buffer.byteLength(mark) - 8;
        const first = splitBytes(input.slice(0, budget), Math.floor(budget / 4))[0];
        const tail = Array.from(input.slice(-budget)).reverse().join("");
        const last = Array.from(splitBytes(tail, Math.floor(3 * budget / 4))[0]).reverse().join("");
        return `${pinned}${mark}${first}\n…\n${last}`;
    }
}

// Захватываем исключительно собственную транзакцию compactRegion. Вложенные вызовы идут как bili-summary без инструментов.
export function scopedHandoff(sid: string, purpose: unknown, route: Route | undefined, messages: unknown, signal: unknown) {
    const job = operation.getStore();
    if (!job || purpose !== "compaction" || sid !== job.sid || signal !== job.signal) return;
    // Никогда не пропускаем целую историю в адаптер из-за несовместимого или повторного вызова.
    if (job.used || !route || !Array.isArray(messages) || messages.at(-1)?.role !== "user" || messages.at(-1)?.source) {
        throw new Error("Неожиданный формат команды сжатия DSH");
    }
    job.used = true;
    return renderCheckpoint(job, job.override ?? route, messages.slice(0, -1));
}

// Синтетический ответ существует только в конвейере резюме и не содержит фиктивной статистики токенов.
async function* renderCheckpoint(job: Job, route: Route, messages: HistoryMessage[]) {
    const window = await job.info(route);
    const cap = window?.contextWindow ?? 0;
    const output = Math.min(8192, window?.maxOutput ?? 8192, Math.floor(cap / 4));
    const chunkBytes = Math.max(4096, Math.min(134000, cap - output - 1024));
    const text = await handoffSummary(messages, chunkBytes, job.bytes, async (chunk, limit) => {
        job.signal.throwIfAborted();
        if (cap - output - 1024 < chunkBytes) throw new Error("Нет подтверждённого окна модели резюме");
        return job.summarize(route, job.sid, chunk, limit, output, job.signal);
    }, error => {
        job.signal.throwIfAborted();
        job.log(`DSH handoff: local excerpts; summary unavailable (${error instanceof Error ? error.name : "failure"})`);
    });
    job.signal.throwIfAborted();
    yield { type: "block-start", index: 0, blockType: "text" };
    yield { type: "text-delta", index: 0, text };
    yield { type: "block-end", index: 0, block: { type: "text", text } };
    yield { type: "finish", reason: { kind: "stop" } };
}

// Доступ к сервису изолированного пресета — только через registry текущего агента; без обращения к закрытым методам.
function engineFor(ctx: Host, agent: Step["agent"]) {
    const presets = ctx.get?.("agentPresets") as { serviceFor?(agent: Step["agent"], name: string): Engine | undefined } | undefined;
    return presets?.serviceFor?.(agent, "compaction") ?? ctx.get?.("compaction") as Engine | undefined;
}

// Автоматическая проверка ДО фиксации нового заголовка; после ошибки провайдера — только одна доказуемо меньшая попытка.
export function registerHandoff(ctx: Host, info: Job["info"], summarize: Summary, overrides: WeakMap<object, Route>, log: Job["log"],
    enabled: (sid: string) => Promise<boolean>, coldReplay?: () => boolean) {
    const checked = new WeakMap<object, AbortSignal>();
    const recovered = new WeakMap<object, string>();
    const seen = new WeakSet<object>();
    // Учитываем ещё не записанную очередь, а выбор границ и фактическую замену поручаем движку сессии.
    async function run(step: Step, pending: HistoryMessage[], overflow: boolean) {
        const { agent, signal } = step;
        const session = agent?.session;
        const previous = session?.requestHeader?.();
        const firstStep = !seen.has(session);
        const target = overflow ? previous?.config : step.modelSelection;
        if (!target?.provider || !target.model || !previous?.config || signal.aborted) return false;
        const meter = ctx.get?.("tokenMeter") as Meter | undefined;
        if (!meter || typeof session.deriveEventMessage !== "function") return false;
        const engine = engineFor(ctx, agent);
        if (engine?.config?.auto === true) {
            checked.set(session, signal);
            return false;
        }
        const changed = previous.config.provider !== target.provider || previous.config.model !== target.model;
        if (!overflow && !changed && step.step !== 1) return false;
        const model = await info(target);
        signal.throwIfAborted();
        const window = model?.contextWindow;
        const lastWindow = session.requestContext?.()?.contextWindow;
        if (!window && !overflow) return false;
        const cap = window ?? lastWindow;
        if (!cap) return false;
        const maxTokens = agent.options?.maxTokens ?? (previous.adapterDefaults?.maxTokens ? model?.maxOutput : previous.config.maxTokens ?? model?.maxOutput);
        const budget = inputBudget(cap, maxTokens ?? 0);
        const header = { tools: previous.tools, config: { provider: target.provider, model: target.model } };
        const measure = () => meter.measure(session, header);
        const before = measure();
        const pendingTokens = pending.reduce((sum, m) => sum + meter.estimateMessage(m), 0);
        checked.set(session, signal);
        const acp = target.provider === "antigravity-acp";
        const pressure = before.totalTokens + pendingTokens;
        const coldAcp = acp && (changed || firstStep) && before.totalTokens > 30000;
        if (!overflow && pressure < budget && !coldAcp) return false;
        const messages = before.nodes.map(n => session.deriveEventMessage(session.eventAt(n.seq)));
        const last = messages.findLast(m => m?.role === "assistant")?.source;
        const retrySwitch = last?.provider && (last.provider !== target.provider || last.model !== target.model);
        // После миграции у старого чата ещё нет живого журнала. Даже при той же
        // модели первый запрос будет полным и должен пройти проверку бюджета.
        if (!overflow && !changed && !retrySwitch && !(lastWindow && lastWindow > cap) && !acp) {
            if (!firstStep || !coldReplay?.()) return false;
            // Повторно открытый чат с выданным якорем продолжит инкрементальную отправку.
            const checkpointSeq = before.nodes[messages.findLastIndex(m => m?.source?.kind === "compact-checkpoint")]?.seq ?? -1;
            if (messages.some((m, i) => before.nodes[i].seq > checkpointSeq && (m?.role === "assistant" || m?.role === "tool") &&
                carriesAnchor(m, m.role === "tool"))) return false;
        }
        if (!await enabled(session.id)) return false;
        signal.throwIfAborted();
        if (!engine?.compactRegion) throw new Error("Нет службы сжатия в текущем пресете. Полностью перезапустите DSH.");
        if (pendingTokens >= budget) throw new Error("Новый запрос сам превышает бюджет выбранной модели. Уменьшите запрос или выберите большее окно.");
        const generation = session.surface.replaceGeneration;
        const retain = overflow ? 0 : Math.min(acp ? 5000 : 128000, Math.floor((budget - pendingTokens) * 0.16));
        const pendingUser = pending.some(m => m.source?.kind === "user");
        // Если мал только байтовый бюджет холодного ACP, не пытаемся сжимать короткие диалоги
        // ради уже защищённых инструкций, инструментов или одной предыдущей контрольной точки.
        const optional = !overflow && pressure < budget;
        const range = handoffRange(before.nodes, messages, retain, pendingUser) ?? (optional ? undefined : handoffRange(before.nodes, messages, 0, pendingUser));
        if (!range) {
            if (!overflow && pressure >= budget) throw new Error("Нет безопасного диапазона для сжатия до смены модели");
            return false;
        }
        const start = before.nodes.findIndex(n => n.seq === range.start);
        const end = before.nodes.findIndex(n => n.seq === range.end);
        const span = before.nodes.slice(start, end + 1);
        const tokens = span.reduce((sum, n) => sum + n.tokens, 0);
        const fresh = span.reduce((sum, n, i) => sum + (messages[start + i]?.source?.kind === "compact-checkpoint" ? 0 : n.tokens), 0);
        if (optional && (fresh < 5000 || tokens < 12000)) return false;
        if (pressure - tokens >= budget) throw new Error("Защищённые сообщения и инструменты не помещаются в бюджет выбранной модели.");
        const available = Math.floor((budget - (pressure - tokens)) * 0.8);
        const job: Job = { sid: session.id, signal, override: overrides.get(session), summarize, info, log, used: false,
            bytes: acp ? Math.min(42000, available) : available };
        await operation.run(job, () => engine.compactRegion(range.start, range.end, agent, signal));
        signal.throwIfAborted();
        const after = measure().totalTokens + pendingTokens;
        if (session.surface.replaceGeneration <= generation || after >= pressure) throw new Error("Нет подтверждённого уменьшения контекста");
        log(`DSH handoff: ${overflow ? "overflow" : "switch"} ${pressure} → ${after}, target=${budget}, checkpoint=${job.used}`);
        if (after >= budget) throw new Error(`После сжатия требуется ~${after} токенов, доступно ${budget}. Уменьшите новый запрос или выберите большее окно.`);
        return true;
    }
    ctx.on?.("agent/pre-step", async (raw: unknown, next: () => unknown) => {
        const step = raw as Step;
        const result = await next() as { kind?: string; messages?: HistoryMessage[] };
        if (result?.kind !== "enter" || !step.agent?.session || !step.signal) return result;
        try {
            await run(step, result.messages ?? [], false);
            seen.add(step.agent.session);
        }
        catch (error) {
            step.signal.throwIfAborted();
            throw Object.assign(new Error(`DSH: ${error instanceof Error ? error.message : "Сбой сжатия"}`, { cause: error }), { code: "MODEL_SWITCH_COMPACTION_FAILED" });
        }
        return result;
    }, { prepend: true });
    // У старого и нового событий общий лимит повторов на шаг.
    async function recover(step: Step, code: string | undefined, next: () => unknown) {
        const session = step.agent?.session;
        const key = `${step.turn}:${step.step}`;
        if (!session || code !== "CONTEXT_WINDOW_EXCEEDED" || step.signal.aborted || recovered.get(session) === key) return next();
        recovered.set(session, key);
        try {
            if (await run(step, [], true)) return { kind: "retry" };
        } catch (error) {
            step.signal.throwIfAborted();
            log(`DSH overflow: no retry (${error instanceof Error ? error.name : "failure"})`);
        }
        return next();
    }
    ctx.on?.("agent/request-error", async (raw: unknown, next: () => unknown) => {
        const step = raw as Step & { failure?: { code: string } };
        return recover(step, step.failure?.code, next);
    }, { prepend: true });
    ctx.on?.("agent/request-finish", async (raw: unknown, next: () => unknown) => {
        const attempt = raw as Omit<Step, "modelSelection"> & { config: Route; reason?: { kind: string; failure?: { code: string } } };
        if (attempt.reason?.kind !== "error") return next();
        return recover({ ...attempt, modelSelection: attempt.config }, attempt.reason.failure?.code, next);
    }, { prepend: true });
    return checked;
}
