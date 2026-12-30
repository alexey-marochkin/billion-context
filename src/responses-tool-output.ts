import { createHash } from "node:crypto";
import type http from "node:http";
import type { CoreMessage } from "acp-kernel";
import { coreToResponses, patchResponsesInput, responsesToCore, type BiliMessage, type ResponseContentPart, type ResponseInputItem, type ResponsesProjection, type ResponsesRequestBody } from "acp-kernel/wire";
import { isRenderedSummaryMessage } from "acp-kernel";
import { EGRESS_R_ROOT_RE } from "./storage/egress-state.js";
import { LEADING_ACP_TAG_RE } from "./storage/egress-view.js";
import { systemToUser } from "./util.js";

const responsesPartBinding = Symbol("responsesPartBinding");
const responsesSlotBinding = Symbol("responsesSlotBinding");
// Помечает запись рассуждения из egress без подписи провайдера, которую нельзя превращать в сообщение ассистента.
const omittedResponsesReasoning = Symbol("omittedResponsesReasoning");
// Верхняя граница числа кэшируемых wire-элементов Responses в памяти одной активной сессии.
const MAX_CACHED_RESPONSES_ITEMS = 4096;
// Шаблон синтетического 16-символьного хеша canonicalOpaqueSeed для пустых рассуждений Responses.
const OPAQUE_REASONING_SEED_RE = /^[0-9a-f]{16}$/;
type PartBoundMessage = CoreMessage & {
    [responsesPartBinding]?: { source: ResponseInputItem; part: ResponseContentPart; sourceId: string; egressPlaneOn: boolean };
};
type SlotBoundMessage = CoreMessage & {
    [responsesSlotBinding]?: number;
};
type OmittedReasoningItem = ResponseInputItem & {
    [omittedResponsesReasoning]?: boolean;
};

interface CachedResponsesEntry {
    item: ResponseInputItem;
    groupId?: number;
}

interface SessionResponsesSidecars {
    scope?: string;
    nextGroupId: number;
    byRid: Map<number, CachedResponsesEntry>;
    groupRids: Map<number, readonly number[]>;
}

// Привязывает исходные wire-элементы Responses к объекту живой сессии без утечек после её выгрузки.
const sessionResponsesSidecars = new WeakMap<object, SessionResponsesSidecars>();

/** Возвращает или инициализирует хранилище wire-элементов Responses для указанного объекта сессии. */
function getSessionResponsesSidecars(session: object): SessionResponsesSidecars {
    let state = sessionResponsesSidecars.get(session);
    if (!state) {
        state = { nextGroupId: 0, byRid: new Map(), groupRids: new Map() };
        sessionResponsesSidecars.set(session, state);
    }
    return state;
}

/** Извлекает числовой серверный rid из идентификатора сообщения формата r<rid>. */
function parseEgressRid(id: string | undefined): number | undefined {
    if (typeof id !== "string" || !EGRESS_R_ROOT_RE.test(id)) return undefined;
    const rid = Number(id.slice(1));
    return Number.isSafeInteger(rid) && rid > 0 ? rid : undefined;
}

/** Вычисляет ключ области действия подписей Responses (модель и учётная запись/токен), сбрасывающий кэш при их смене. */
function responsesSignatureScope(model: string | undefined, headers: http.IncomingHttpHeaders | undefined): string {
    const firstHeader = (val: string | string[] | undefined): string =>
        Array.isArray(val) ? (val[0] ?? "") : (val ?? "");
    const account = firstHeader(headers?.["chatgpt-account-id"]);
    const auth = firstHeader(headers?.authorization) || firstHeader(headers?.["api-key"]);
    const authDigest = auth ? createHash("sha256").update(auth).digest("hex").slice(0, 16) : "";
    return `${model ?? ""}\0${account}\0${authDigest}`;
}

/** Проверяет, что блок reasoning пришёл из журнала egress без подлинного подписанного wire-элемента Responses. */
function isUnsignedEgressReasoning(message: CoreMessage): boolean {
    if (message.contentType !== "reasoning" || (message as BiliMessage).rawResponsesItem !== undefined) return false;
    if (parseEgressRid(message.id) !== undefined) return true;
    const text = (message.text ?? "").trim();
    return text.length === 0 || LEADING_ACP_TAG_RE.test(text) || OPAQUE_REASONING_SEED_RE.test(text);
}

/** Ограничивает размер кэша wire-элементов сессии, удаляя самые старые записи и их группы ответа. */
function trimResponsesSidecarCache(state: SessionResponsesSidecars): void {
    while (state.byRid.size > MAX_CACHED_RESPONSES_ITEMS) {
        const oldestRid = state.byRid.keys().next().value;
        if (oldestRid === undefined) break;
        const evicted = state.byRid.get(oldestRid);
        state.byRid.delete(oldestRid);
        if (evicted?.groupId !== undefined) state.groupRids.delete(evicted.groupId);
    }
}

/** Сохраняет исходные wire-элементы одного завершённого ответа Responses по присвоенным rid как связанную группу. */
export function recordSessionResponsesReplyItems(
    session: object,
    entries: ReadonlyArray<{ rid: number; raw: unknown }>,
): void {
    const valid = entries.filter(
        (e): e is { rid: number; raw: ResponseInputItem } =>
            Number.isSafeInteger(e.rid) && e.rid > 0 && typeof e.raw === "object" && e.raw !== null,
    );
    if (valid.length === 0) return;
    const state = getSessionResponsesSidecars(session);
    const groupId = valid.length > 1 ? ++state.nextGroupId : undefined;
    if (groupId !== undefined) {
        state.groupRids.set(groupId, valid.map((e) => e.rid));
    }
    for (const entry of valid) {
        state.byRid.set(entry.rid, { item: entry.raw, groupId });
    }
    trimResponsesSidecarCache(state);
}

export function responsesToolImageParts(item: unknown): ResponseContentPart[] | undefined {
    if (typeof item !== "object" || item === null) return undefined;
    const raw = item as Record<string, unknown>;
    if (raw.type !== "function_call_output" && raw.type !== "custom_tool_call_output") return undefined;
    if (!Array.isArray(raw.output)) return undefined;
    let hasImage = false;
    for (const part of raw.output) {
        if (typeof part !== "object" || part === null) return undefined;
        if (part.type === "input_text" && typeof part.text === "string") continue;
        if (part.type === "input_image" && typeof part.image_url === "string") {
            hasImage = true;
            continue;
        }
        return undefined;
    }
    return hasImage ? raw.output : undefined;
}

function outputText(parts: ResponseContentPart[]): string {
    return parts.filter((part) => part.type === "input_text").map((part) => part.text).join("\n");
}

export function responsesToCoreWithToolImages(body: ResponsesRequestBody, opts?: { egressPlaneOn?: boolean }): ResponsesProjection {
    const projection = responsesToCore(body, opts);
    if (projection.stringInput && projection.msgs[0] && isIdlessCoreId(projection.msgs[0].id)) {
        (projection.msgs[0] as SlotBoundMessage)[responsesSlotBinding] = 0;
    }
    // До выдачи rid даже разные части имеют одинаковый пустой id. Позиция в проекции
    // различает их и сохраняется при копировании и частичном сжатии сообщения (#9493).
    let msgOffset = 0;
    for (const slot of projection.layout) {
        const count = slot.coreIds?.length ?? (slot.coreId !== undefined ? 1 : 0);
        if (count === 0) continue;
        const slotMsgs = projection.msgs.slice(msgOffset, msgOffset + count);
        if (slotMsgs.length !== count) {
            throw new Error(`#9493: layout cursor invariant violated — slot at cursor ${msgOffset} expected ${count} msgs, got ${slotMsgs.length}`);
        }
        for (let i = 0; i < slotMsgs.length; i++) {
            if (isIdlessCoreId(slotMsgs[i]!.id)) {
                (slotMsgs[i] as SlotBoundMessage)[responsesSlotBinding] = msgOffset + i;
            }
        }
        msgOffset += count;
        const source = slot.original;
        if (source.role !== "user" || !Array.isArray(source.content)) continue;
        const parts = source.content as ResponseContentPart[];
        if (!parts.every(part => part.type === "input_image" || part.type === "input_text" || part.type === "output_text")) continue;
        const emitted = parts.filter(part => part.type === "input_image" || (typeof part.text === "string" && part.text.length > 0));
        if (slotMsgs.length !== emitted.length) continue;
        slotMsgs.forEach((message, index) => {
            (message as PartBoundMessage)[responsesPartBinding] = {
                source, part: emitted[index]!, sourceId: message.id, egressPlaneOn: opts?.egressPlaneOn === true,
            };
        });
    }
    for (const message of projection.msgs) {
        const parts = responsesToolImageParts(message.rawResponsesItem);
        // Keep the codec's original content-derived id so persisted refs still
        // identify the same image-bearing message after the text-only repair.
        if (parts) message.text = outputText(parts);
    }
    return projection;
}

// #8523: the "text-plus-tool-result" render strategy prepends the rendered
// <acp> tag line to EVERY tool-result text view — including the text-only
// projection of structured (image-bearing) tool outputs. Structured
// screenshots must reach upstream byte-identical (the same raw-first posture
// as the anthropic wire's rawAnthropicBlock sidecar: kernel view carries the
// tag, the wire carries the client's original bytes). So strip ONE injected
// leading tag before comparing: when the remainder equals the original text
// view, emit RAW verbatim. When the text genuinely changed (fold/truncate/
// repair), write the untagged text into the parts — structured parts never
// carry our tag; the model locates them by the turn-level anchors + dense
// consecutive refs documented in the acpTags prompt. Hex-escaped per KDD #2;
// same idiom as ACP_TAG_RE in decompress-shared.ts, tightened to a bare ref.
const INJECTED_LEADING_TAG_RE = /^\x3cacp\s[^\x3e]*\x3em\d+\x3c\/acp\x3e\n?/;

function rebuildToolImages(message: CoreMessage): ResponseInputItem | undefined {
    if (message.role !== "tool" || message.contentType !== "tool-result") return undefined;
    const raw = (message as BiliMessage).rawResponsesItem as ResponseInputItem | undefined;
    const parts = responsesToolImageParts(raw);
    if (!raw || !parts) return undefined;
    const text = (message.text ?? "").replace(INJECTED_LEADING_TAG_RE, "");
    if (text === outputText(parts) && message.toolCallId === raw.call_id) return raw;
    let written = false;
    const output = parts.map((part) => {
        if (part.type !== "input_text") return part;
        const next = { ...part, text: written ? "" : text };
        written = true;
        return next;
    });
    if (!written && text) output.unshift({ type: "input_text", text });
    return { ...raw, call_id: message.toolCallId ?? raw.call_id, output };
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}

function foldConfigurationFields(base: Record<string, unknown>, overlay: Record<string, unknown>): Record<string, unknown> {
    const out: Record<string, unknown> = { ...base };
    for (const [key, value] of Object.entries(overlay)) {
        if (isPlainRecord(out[key]) && isPlainRecord(value)) out[key] = foldConfigurationFields(out[key], value);
        else out[key] = value;
    }
    return out;
}

// #1733 — upstream rejects consecutive configuration_update items (HTTP 400
// unsupported_value). History compression prunes the messages that separated
// them (untracked layout slots survive verbatim) and hoistTrappedToolItems can
// batch them together too. Fold each adjacent run into one item with
// sequential-assignment semantics: later updates win at the leaf, distinct
// fields from both survive. No-op (byte-stable) when nothing is adjacent.
export function mergeAdjacentConfigurationUpdates(items: readonly ResponseInputItem[]): ResponseInputItem[] {
    const out: ResponseInputItem[] = [];
    for (const item of items) {
        const prev = out[out.length - 1];
        if (item.type === "configuration_update" && prev !== undefined && prev.type === "configuration_update") {
            const base: Record<string, unknown> = {};
            for (const [key, value] of Object.entries(prev)) base[key] = value;
            out[out.length - 1] = foldConfigurationFields(base, item) as ResponseInputItem;
        } else {
            out.push(item);
        }
    }
    return out;
}

// #1999 (same bug class as #377/#428 on the chat wire): the kernel renders each
// compressed block's summary as role:"system" anchored mid-history, and
// coreToResponses projects that to a `developer` item AT ITS POSITION — strict
// single-system backends (Qwen3-family "system-first" chat templates) 400 the
// whole session after any fold. Re-voice surviving summary-carrier core
// messages as user BEFORE the codec so they ride mid-history exactly like the
// chat wire's systemToUser does; the head system prompt is untouched (it rides
// instructions / the injected leading developer item, never this path). No-op
// (same array) when nothing needs converting. Covers BOTH compression modes: in
// plugin mode stripKernelSummaries removes the anchor when the compress pair
// rides inbound history, but pruned or line-form echoes leave it behind — this
// re-voicing is what keeps the wire legal then.
// #4166: the re-voicing is narrowed to bili's OWN carriers
// (isRenderedSummaryMessage) — client-origin mid system/developer cores are
// conversation data and re-emit verbatim through their rawResponsesItem
// sidecar; they are NOT rewritten here.
function boundCarrier(messages: PartBoundMessage[]): ResponseInputItem {
    const source = messages[0]![responsesPartBinding]!.source;
    const parts = messages.map(message => {
        const part = message[responsesPartBinding]!.part;
        return part.type === "input_image" || part.text === message.text ? part : { ...part, text: message.text ?? "" };
    });
    const original = source.content;
    const unchanged = Array.isArray(original) && original.length === parts.length
        && parts.every((part, index) => part === original[index]);
    return unchanged ? source : { type: "message", role: "user", content: parts };
}

function isIdlessCoreId(id: string | undefined): boolean {
    return id === "" || (id !== undefined && id.startsWith("#p"));
}

// Перепривязывает слоты проекции к выданным серверным r<rid> до чтения из журнала потока.
export function rebindResponsesProjection(projection: ResponsesProjection, stampedMsgs: readonly BiliMessage[]): ResponsesProjection {
    if (stampedMsgs.length !== projection.msgs.length) return projection;
    if (projection.stringInput) {
        const msg = stampedMsgs[0];
        if (!msg || isIdlessCoreId(msg.id)) return projection;
        return {
            ...projection,
            msgs: [{ ...projection.msgs[0]!, id: msg.id }],
            stringInput: { ...projection.stringInput, coreId: msg.id },
        };
    }
    if (!projection.msgs.some((m, i) => m.id !== stampedMsgs[i]!.id && !isIdlessCoreId(stampedMsgs[i]!.id))) return projection;
    const msgs = projection.msgs.map((m, i) => {
        const nextId = stampedMsgs[i]!.id;
        return !isIdlessCoreId(nextId) && m.id !== nextId ? { ...m, id: nextId } : m;
    });
    let offset = 0;
    const layout = projection.layout.map((slot) => {
        const count = slot.coreIds?.length ?? (slot.coreId !== undefined ? 1 : 0);
        if (count === 0) return slot;
        const ids = msgs.slice(offset, offset + count).map((m) => m.id);
        offset += count;
        if (isIdlessCoreId(ids[0])) return slot;
        return {
            ...slot,
            coreId: ids[0],
            ...(ids.length > 1 ? { coreIds: ids } : {}),
        };
    });
    return { ...projection, msgs, layout };
}

// Согласует пустые идентификаторы рождения (#8949) с выжившими сообщениями, чтобы свёрнутые слоты не дублировались.
function reconcileIdlessProjection(
    projection: ResponsesProjection,
    messages: CoreMessage[],
): { projection: ResponsesProjection; messages: CoreMessage[] } {
    if (projection.stringInput) {
        if (!isIdlessCoreId(projection.stringInput.coreId)) return { projection, messages };
        const hitIdx = messages.findIndex((m) => (m as SlotBoundMessage)[responsesSlotBinding] === 0);
        const idx = hitIdx >= 0 ? hitIdx : (messages.length === 1 && projection.msgs.length === 1 ? 0 : -1);
        if (idx < 0) {
            return {
                projection: {
                    ...projection,
                    msgs: projection.msgs.map((m) => ({ ...m, id: "__bili_retired_0" })),
                    stringInput: { ...projection.stringInput, coreId: "__bili_retired_0" },
                },
                messages,
            };
        }
        const hit = messages[idx]!;
        const id = !isIdlessCoreId(hit.id) ? hit.id : "__bili_ephemeral_0";
        const nextMessages = hit.id === id ? messages : messages.map((m, i) => (i === idx ? { ...m, id } : m));
        return {
            projection: {
                ...projection,
                msgs: [{ ...projection.msgs[0]!, id }],
                stringInput: { ...projection.stringInput, coreId: id },
            },
            messages: nextMessages,
        };
    }
    if (!projection.layout.some((slot) => slot.coreId !== undefined && isIdlessCoreId(slot.coreId))
        && !projection.msgs.some((m) => isIdlessCoreId(m.id))) {
        return { projection, messages };
    }
    const bySlot = new Map<number, { msg: CoreMessage; index: number }>();
    messages.forEach((msg, index) => {
        const slotIdx = (msg as SlotBoundMessage)[responsesSlotBinding];
        if (slotIdx !== undefined && !bySlot.has(slotIdx)) bySlot.set(slotIdx, { msg, index });
    });
    if (bySlot.size === 0 && messages.length === projection.msgs.length) {
        messages.forEach((msg, index) => bySlot.set(index, { msg, index }));
    }
    let nextMessages = messages;
    let copiedMessages = false;
    const msgs = projection.msgs.map((src, k) => {
        const hit = bySlot.get(k);
        if (!hit) return { ...src, id: `__bili_retired_${k}` };
        const id = !isIdlessCoreId(hit.msg.id) ? hit.msg.id : `__bili_ephemeral_${k}`;
        if (hit.msg.id !== id) {
            if (!copiedMessages) {
                nextMessages = [...messages];
                copiedMessages = true;
            }
            nextMessages[hit.index] = { ...hit.msg, id };
        }
        return src.id === id ? src : { ...src, id };
    });
    let offset = 0;
    const layout = projection.layout.map((slot) => {
        const count = slot.coreIds?.length ?? (slot.coreId !== undefined ? 1 : 0);
        if (count === 0) return slot;
        const ids = msgs.slice(offset, offset + count).map((m) => m.id);
        offset += count;
        return {
            ...slot,
            coreId: ids[0],
            ...(ids.length > 1 ? { coreIds: ids } : {}),
        };
    });
    return { projection: { ...projection, msgs, layout }, messages: nextMessages };
}

function patchSeedTextParts(parts: ResponseContentPart[], text: string): ResponseContentPart[] {
    const textIndexes = parts.flatMap((part, index) => (part.type === "input_text" || part.type === "output_text" ? [index] : []));
    if (textIndexes.length === 0) return [{ type: "input_text", text }, ...parts];
    const first = textIndexes[0];
    const remaining = new Set(textIndexes.slice(1));
    const out: ResponseContentPart[] = [];
    for (let index = 0; index < parts.length; index++) {
        const part = parts[index];
        if (!part || remaining.has(index)) continue;
        out.push(index === first ? { ...part, text } : part);
    }
    return out;
}

function seedItemForProjection(message: BiliMessage, customToolCallIds: Set<string>): ResponseInputItem {
    const toolImg = rebuildToolImages(message);
    if (toolImg) return toolImg;
    const raw = message.rawResponsesItem as ResponseInputItem | undefined;
    if (raw) {
        if (raw.type === "message") {
            const content = typeof raw.content === "string"
                ? (message.text ?? "")
                : Array.isArray(raw.content)
                    ? patchSeedTextParts(raw.content as ResponseContentPart[], message.text ?? "")
                    : (message.text ?? "");
            return { ...raw, content } as ResponseInputItem;
        }
        if (raw.type === "function_call_output" || raw.type === "custom_tool_call_output") {
            return {
                ...raw,
                ...(message.toolCallId !== undefined ? { call_id: message.toolCallId } : {}),
                output: message.text ?? "",
            } as ResponseInputItem;
        }
        if (raw.type === "function_call" && message.toolCallId !== undefined) {
            return {
                ...raw,
                name: message.toolName ?? String(raw.name ?? "unknown"),
                call_id: message.toolCallId,
                arguments: message.text ?? "",
            } as ResponseInputItem;
        }
        if (raw.type === "custom_tool_call" && message.toolCallId !== undefined) {
            return {
                ...raw,
                name: message.toolName ?? String(raw.name ?? "unknown"),
                call_id: message.toolCallId,
                input: message.text ?? "",
            } as ResponseInputItem;
        }
        return raw;
    }
    if (isUnsignedEgressReasoning(message)) {
        return { type: "reasoning", [omittedResponsesReasoning]: true } as OmittedReasoningItem;
    }
    const generated = coreToResponses([message], customToolCallIds);
    return generated[0] ?? ({ type: "message", role: message.role === "assistant" ? "assistant" : "user", content: message.text ?? "" } as ResponseInputItem);
}

/** Восстанавливает сохранённые wire-элементы Responses для живых rid сессии с учётом модели, аккаунта и целостности групп. */
export function hydrateSessionResponsesSidecars(opts: {
    session: object;
    model: string | undefined;
    headers: http.IncomingHttpHeaders | undefined;
    core: BiliMessage[];
    projection?: ResponsesProjection;
    originalMessages?: BiliMessage[];
}): { core: BiliMessage[]; projection?: ResponsesProjection; originalMessages?: BiliMessage[] } {
    const state = getSessionResponsesSidecars(opts.session);
    const nextScope = responsesSignatureScope(opts.model, opts.headers);
    if (state.scope !== undefined && state.scope !== nextScope) {
        state.byRid.clear();
        state.groupRids.clear();
    }
    state.scope = nextScope;

    const rememberFrom = (msgs: readonly BiliMessage[] | undefined): void => {
        if (!msgs) return;
        for (const m of msgs) {
            const rid = parseEgressRid(m.id);
            const raw = m.rawResponsesItem as ResponseInputItem | undefined;
            if (rid !== undefined && raw !== undefined && !state.byRid.has(rid)) {
                state.byRid.set(rid, { item: raw });
            }
        }
    };
    rememberFrom(opts.projection?.msgs);
    rememberFrom(opts.core);
    trimResponsesSidecarCache(state);

    if (state.byRid.size === 0) {
        return { core: opts.core, projection: opts.projection, originalMessages: opts.originalMessages };
    }

    const liveRids = new Set<number>();
    for (const m of opts.core) {
        const rid = parseEgressRid(m.id);
        if (rid !== undefined) liveRids.add(rid);
    }

    const resolveRaw = (m: BiliMessage): ResponseInputItem | undefined => {
        if (m.rawResponsesItem !== undefined) return m.rawResponsesItem as ResponseInputItem;
        const rid = parseEgressRid(m.id);
        if (rid === undefined) return undefined;
        const cached = state.byRid.get(rid);
        if (!cached) return undefined;
        if (cached.groupId !== undefined) {
            const group = state.groupRids.get(cached.groupId);
            const intact = group !== undefined && group.every((r) => liveRids.has(r));
            if (!intact) {
                if (m.contentType === "reasoning") return undefined;
                const { id: _omittedId, ...withoutId } = cached.item as Record<string, unknown>;
                return withoutId as ResponseInputItem;
            }
        }
        return cached.item;
    };

    const hydrateList = (msgs: BiliMessage[]): { list: BiliMessage[]; changed: boolean } => {
        let changed = false;
        const list = msgs.map((m) => {
            if (m.rawResponsesItem !== undefined) return m;
            const raw = resolveRaw(m);
            if (!raw) return m;
            changed = true;
            const copy: BiliMessage = { ...m, rawResponsesItem: raw };
            const bind = (m as SlotBoundMessage)[responsesSlotBinding];
            if (bind !== undefined) (copy as SlotBoundMessage)[responsesSlotBinding] = bind;
            return copy;
        });
        return { list: changed ? list : msgs, changed };
    };

    const hydratedCore = hydrateList(opts.core).list;
    const hydratedOrig = opts.originalMessages ? hydrateList(opts.originalMessages).list : undefined;
    if (!opts.projection) {
        return { core: hydratedCore, originalMessages: hydratedOrig };
    }
    const hydratedProjMsgs = hydrateList(opts.projection.msgs);
    if (!hydratedProjMsgs.changed) {
        return { core: hydratedCore, projection: opts.projection, originalMessages: hydratedOrig };
    }
    const customToolCallIds = new Set(opts.projection.customToolCallIds);
    const byId = new Map<string, BiliMessage>();
    for (const m of hydratedProjMsgs.list) {
        if (m.id) byId.set(m.id, m);
        const raw = m.rawResponsesItem as { type?: unknown; call_id?: unknown } | undefined;
        if ((raw?.type === "custom_tool_call" || raw?.type === "custom_tool_call_output") && typeof raw.call_id === "string") {
            customToolCallIds.add(raw.call_id);
        }
    }
    const layout = opts.projection.layout.map((slot) => {
        if (!slot.coreId || (slot.coreIds && slot.coreIds.length > 1)) return slot;
        const msg = byId.get(slot.coreId);
        if (!msg || msg.rawResponsesItem === undefined) return slot;
        return { ...slot, original: seedItemForProjection(msg, customToolCallIds) };
    });
    return {
        core: hydratedCore,
        projection: { ...opts.projection, msgs: hydratedProjMsgs.list, customToolCallIds, layout },
        originalMessages: hydratedOrig,
    };
}

// Собирает полную проекцию для инкрементального хода из преамбулы, записей журнала и хвоста.
export function buildIncrementalResponsesProjection(opts: {
    leadItems: readonly unknown[];
    instructions: unknown;
    seed: readonly BiliMessage[];
    tailArray: readonly unknown[];
    assembledCore: readonly CoreMessage[];
    egressPlaneOn: boolean;
}): { projection: ResponsesProjection; msgs: BiliMessage[] } {
    const headProj = responsesToCoreWithToolImages(
        {
            ...(typeof opts.instructions === "string" ? { instructions: opts.instructions } : {}),
            input: opts.leadItems as ResponseInputItem[],
        },
        { egressPlaneOn: opts.egressPlaneOn },
    );
    const sentinel: ResponseInputItem = { type: "message", role: "user", content: "." };
    const tailProj = responsesToCoreWithToolImages(
        { input: [sentinel, ...(opts.tailArray as ResponseInputItem[])] },
        { egressPlaneOn: opts.egressPlaneOn },
    );
    const customToolCallIds = new Set<string>([...headProj.customToolCallIds, ...tailProj.customToolCallIds]);
    for (const m of opts.seed) {
        const raw = m.rawResponsesItem as { type?: unknown; call_id?: unknown } | undefined;
        if ((raw?.type === "custom_tool_call" || raw?.type === "custom_tool_call_output") && typeof raw.call_id === "string") {
            customToolCallIds.add(raw.call_id);
        }
    }
    const seedMsgs = opts.seed.map((m) => ({ ...m }));
    const seedLayout = seedMsgs.map((m) => ({
        original: seedItemForProjection(m, customToolCallIds),
        coreId: m.id,
    }));
    const rawTailMsgs = tailProj.msgs.slice(1);
    const tailLayout = tailProj.layout.slice(1);
    const tailMsgs = rawTailMsgs.map((m, idx) => {
        const assembled = opts.assembledCore[seedMsgs.length + idx] as BiliMessage | undefined;
        if (assembled?.wireIndex !== undefined && m.wireIndex !== assembled.wireIndex) {
            m.wireIndex = assembled.wireIndex;
        }
        return m;
    });
    const msgs = [...seedMsgs, ...tailMsgs];
    msgs.forEach((m, idx) => {
        (m as SlotBoundMessage)[responsesSlotBinding] = idx;
    });
    const headUntracked = headProj.layout.filter((slot) => slot.coreId === undefined);
    const projection: ResponsesProjection = {
        msgs,
        systemParts: headProj.systemParts,
        preamble: [...headProj.preamble, ...tailProj.preamble],
        customToolCallIds,
        layout: [...headUntracked, ...seedLayout, ...tailLayout],
        droppedReasoning: headProj.droppedReasoning + tailProj.droppedReasoning,
        ...(headProj.headRole ? { headRole: headProj.headRole } : {}),
    };
    return { projection, msgs };
}

function boundProjection(projection: ResponsesProjection, messages: CoreMessage[]): ResponsesProjection {
    const runs = new Map<ResponseInputItem, PartBoundMessage[][]>();
    let previous: PartBoundMessage | undefined;
    for (const message of messages) {
        const bound = message as PartBoundMessage;
        const binding = bound[responsesPartBinding];
        if (!binding || message.role !== "user" || isRenderedSummaryMessage(message)) {
            previous = undefined;
            continue;
        }
        const groups = runs.get(binding.source) ?? [];
        if (previous?.[responsesPartBinding]?.source === binding.source) groups.at(-1)!.push(bound);
        else groups.push([bound]);
        runs.set(binding.source, groups);
        previous = bound;
    }
    // Вне egress идентификатор кодека остаётся ключом даже после назначения id хостом.
    // В egress ключом служит только текущий id согласованной проекции (#9556, #9637).
    const sources = new Map<string, BiliMessage>();
    for (const message of projection.msgs) {
        const binding = (message as PartBoundMessage)[responsesPartBinding];
        if (binding) sources.set(binding.egressPlaneOn ? message.id : binding.sourceId, message);
    }
    const replaced = new Set<string>();
    const rebound: BiliMessage[] = [];
    const layout = projection.layout.flatMap(slot => {
        const groups = runs.get(slot.original);
        if (!groups) return [slot];
        for (const id of slot.coreIds ?? (slot.coreId !== undefined ? [slot.coreId] : [])) replaced.add(id);
        return groups.map(group => {
            for (const message of group) {
                const binding = message[responsesPartBinding]!;
                const key = binding.egressPlaneOn ? message.id : binding.sourceId;
                const source = sources.get(key);
                if (!source) {
                    throw new Error(`#9556: bound message "${message.id}" (codec-era "${binding.sourceId}", ${binding.egressPlaneOn ? "egress" : "off"}-plane key "${key}") does not resolve — projection and kernel view diverged`);
                }
                rebound.push({ ...source, id: message.id, text: message.text });
            }
            const ids = group.map(message => message.id);
            return { original: boundCarrier(group), coreId: ids[0], ...(ids.length > 1 ? { coreIds: ids } : {}) };
        });
    });
    // The virtual layout retains untracked wire items, but gives each surviving
    // part its actual current ID. Separate runs leave an insertion anchor for
    // a block summary between parts from the same original carrier.
    return { ...projection, layout, msgs: [...projection.msgs.filter(message => !replaced.has(message.id)), ...rebound] };
}

// #9493: lane-run syncs the stamped r<rid> ids into projection.msgs in place
// (the stamp is a positional 1:1 map over its input), but the layout slots
// still point at codec-era ids — the "" marker on the egress plane. A split
// slot whose coreIds never match cannot reconcile: every entry misses
// sourceById and nextById, and the kernel drops the slot — silently losing
// the client message (worse than the duplication this fix removed). Re-key
// the layout positionally instead: each slot's produced msgs are the
// contiguous run the codec emitted for it, and the synced ids now live on
// those msgs. Idempotent off-plane (the ids already match) and a no-op when
// the msgs still carry codec-era ids (authority swap, snapshot corner).
function rekeyProjectionLayout(projection: ResponsesProjection): ResponsesProjection {
    let cursor = 0;
    const layout = projection.layout.map(slot => {
        const produced = slot.coreIds ? slot.coreIds.length : ("coreId" in slot ? 1 : 0);
        if (produced === 0) return slot;
        const ids = projection.msgs.slice(cursor, cursor + produced).map(m => m.id);
        // The codec emits each slot's produced msgs as one contiguous run, so a
        // short run means the layout/msgs invariant broke. Fail loudly instead
        // of re-keying a partial slot — ids[0] would be undefined and the slot
        // would silently downgrade to a verbatim push (No-Fallback Discipline,
        // same stance as the binding cursor above).
        if (ids.length !== produced) {
            throw new Error(`#9493: rekey layout cursor invariant violated — slot at cursor ${cursor} expected ${produced} msgs, got ${ids.length}`);
        }
        cursor += produced;
        return { ...slot, coreId: ids[0]!, ...(slot.coreIds ? { coreIds: ids } : {}) };
    });
    return { ...projection, layout };
}

export function patchResponsesInputWithToolImages(projection: ResponsesProjection, messages: CoreMessage[]): string | ResponseInputItem[] {
    const voicedRaw = systemToUser(messages, (m) => isRenderedSummaryMessage(m));
    const { projection: alignedProj, messages: voiced } = reconcileIdlessProjection(rekeyProjectionLayout(projection), voicedRaw);
    const input = patchResponsesInput(boundProjection(alignedProj, voiced), voiced);
    if (typeof input === "string") return input;
    const byOriginal = new Map<unknown, ResponseInputItem>();
    const byCall = new Map<string, ResponseInputItem>();
    for (const message of voiced) {
        const rebuilt = rebuildToolImages(message);
        if (!rebuilt) continue;
        byOriginal.set((message as BiliMessage).rawResponsesItem, rebuilt);
        byCall.set(`${rebuilt.type}:${message.toolCallId ?? ""}`, rebuilt);
    }
    return mergeAdjacentConfigurationUpdates(
        input
            .filter((item) => !(item as OmittedReasoningItem)[omittedResponsesReasoning])
            .map((item) => byOriginal.get(item) ?? byCall.get(`${item.type}:${item.call_id ?? ""}`) ?? item),
    );
}

// #1999: same pre-codec re-voicing as patchResponsesInputWithToolImages above.
// #4166: carriers only — client-origin mid system/developer stays verbatim.
export function coreToResponsesWithToolImages(messages: CoreMessage[], customToolCallIds: Set<string> = new Set()): ResponseInputItem[] {
    const out: ResponseInputItem[] = [];
    let pending: PartBoundMessage[] = [];
    const flush = (): void => {
        if (pending.length === 0) return;
        out.push(boundCarrier(pending));
        pending = [];
    };
    for (const message of systemToUser(messages, (m) => isRenderedSummaryMessage(m))) {
        const bound = message as PartBoundMessage;
        if (bound[responsesPartBinding] && message.role === "user" && !isRenderedSummaryMessage(message)) {
            if (pending.length && pending[0]![responsesPartBinding]!.source !== bound[responsesPartBinding].source) flush();
            pending.push(bound);
            continue;
        }
        flush();
        if (isUnsignedEgressReasoning(message)) continue;
        const rebuilt = rebuildToolImages(message);
        out.push(...(rebuilt ? [rebuilt] : coreToResponses([message], customToolCallIds)));
    }
    flush();
    return out;
}
