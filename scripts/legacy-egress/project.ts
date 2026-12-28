import { createHash } from "node:crypto";
import type { DatabaseSync } from "node:sqlite";
import { createInitialState, type CompressionBlock, type CoreMessage, type CoverageRange } from "acp-kernel";
import { hasDshAnchor } from "../../src/agent/dsh-handoff.js";
import { blockContentSnapshot, type BlockContent } from "../../src/session.js";
import { buildEgressBlockSnapshots, diffBlockSet, extractKstateConstants, legacyArchiveId } from "../../src/storage/egress-block.js";
import { assertEgressCitationInvariant, stampEgressOpCitations } from "../../src/storage/egress-record.js";
import { buildEgressViewRows } from "../../src/storage/egress-view.js";
import type { InsertOp } from "../../src/storage/egress-state.js";
import { egressAppendFoldTurn } from "../../src/storage/egress-fold.js";
import { serializeExtValue, type UnifiedStore } from "../../src/storage/store.js";
import type { SqliteDatabase } from "../../src/storage/driver.js";
import { planIdentity, type IdentityPlan } from "./identity.js";

export function check(ok: unknown, reason: string): asserts ok {
    if (!ok) throw new Error(`legacy-egress: ${reason}`);
}

// Одна операция импорта на строку фактического последнего запроса. Не воспроизводим
// несуществующие в источнике серверные ответы, подтверждения и цепочки I/U/D.
function importMessages(store: UnifiedStore, sid: string, plan: IdentityPlan): InsertOp[] {
    const ops: InsertOp[] = [];
    const order = [...plan.ridBySeq.keys()];
    for (let i = 0; i < order.length; i += 256) {
        const seqs = order.slice(i, i + 256);
        const rows = new Map(store.getMessages(sid, { seqs }).map(row => [row.seq, row]));
        for (const seq of seqs) {
            const row = rows.get(seq);
            check(row && row.retiredAt === null, "потерян указатель снимка");
            const core = JSON.parse(row.content) as CoreMessage;
            check(core.id === row.msgId && core.role === row.role && core.contentType === row.kind &&
                ["user", "assistant", "tool", "system"].includes(core.role), "неверная идентичность сообщения");
            if ((core.role === "assistant" || core.role === "tool") && core.contentType !== "tool-call" && core.contentType !== "reasoning") {
                check(!hasDshAnchor(core.text ?? "", core.role === "tool" && core.contentType === "tool-result"),
                    "исходный снимок содержит якорь другого поколения; автоматический переход небезопасен");
            }
            check(!row.content.includes('"imageBase64":{"$media":') && !/;base64,\{\$media:[0-9a-f]{64}\}/.test(row.content), "не восстановлены байты вложения");
            const rid = plan.ridBySeq.get(seq)!;
            const message = { ...core, id: `r${rid}`, direction: "req" as const, ts: row.ts ?? core.ts };
            const [view] = buildEgressViewRows([message], undefined);
            check(view.rid === rid && view.msgid === "" && view.declaredRid === undefined, "чужая метка сообщения в снимке");
            ops.push({ type: "I", rid, msgid: "", after: rid === 1 ? null : rid - 1, bytes: view.bytes,
                role: view.role, ts: row.ts ?? undefined, typeTag: view.type, tokens: view.tokens, direction: "req" });
        }
    }
    stampEgressOpCitations(sid, ops);
    assertEgressCitationInvariant(sid, ops);
    return ops;
}

function intervals(numbers: number[]): CoverageRange[] {
    const runs: CoverageRange[] = [];
    for (const n of numbers.sort((a, b) => a - b)) {
        const prev = runs.at(-1);
        if (!prev || n > prev.end + 1) runs.push({ start: n, end: n });
        else prev.end = n;
    }
    return runs;
}

// Только полностью доказанное покрытие. Если хотя бы одна версия неоднозначна,
// остаётся снимок содержимого без адресов, а исходные идентификаторы — в legacy.
function remapBlock(block: CompressionBlock, plan: IdentityPlan): CompressionBlock {
    const lookup = (id: string) => {
        const versions = plan.seqsById.get(id);
        return versions?.length === 1 ? plan.ridBySeq.get(versions[0]) : undefined;
    };
    const effective = block.effectiveMessageIds.map(lookup);
    const direct = block.directMessageIds.map(lookup);
    const exact = effective.every(n => n !== undefined) && direct.every(n => n !== undefined);
    // Не переносим ref/anchor поколения legacy и поля, разрешающие повторную свёртку.
    return {
        blockId: block.blockId, runId: block.runId, tier: block.tier, summary: block.summary, topic: block.topic,
        compressedTokens: block.compressedTokens, createdAt: block.createdAt, survivedCount: block.survivedCount,
        generation: block.generation, active: false, expanded: true, directBlockIds: block.directBlockIds,
        effectiveMessageIds: exact ? effective.map(n => `r${n}`) : [],
        directMessageIds: exact ? direct.map(n => `r${n}`) : [],
        coveredRanges: exact ? intervals(effective) : [],
    };
}

// Заглушку вместо полного снимка допустимо заменить только последовательностью
// целиком сохранённых дочерних блоков с тем же точным списком исходных сообщений.
function recoverParent(block: CompressionBlock, originals: Map<string, CompressionBlock>, contents: Map<string, BlockContent>) {
    check(!block.directMessageIds.length && block.directBlockIds.length, "у блока нет полного снимка");
    const ids: string[] = [];
    const texts: string[] = [];
    for (const childId of block.directBlockIds) {
        const child = originals.get(childId);
        const view = child && blockContentSnapshot(contents, child)?.full;
        check(child && view && view.count > 0 && view.count === child.effectiveMessageIds.length, "нет доказанного снимка дочернего блока");
        for (const id of child.effectiveMessageIds) ids.push(id);
        texts.push(view.text);
    }
    check(new Set(ids).size === ids.length && ids.length === block.effectiveMessageIds.length &&
        ids.every((id, i) => id === block.effectiveMessageIds[i]), "несовместимые границы дочерних блоков");
    return { one: null, full: { text: texts.join("\n\n"), count: ids.length } };
}

function importBlocks(store: UnifiedStore, sid: string, plan: IdentityPlan) {
    const state = createInitialState();
    const originals = new Map<string, CompressionBlock>();
    const blockContents = new Map<string, BlockContent>();
    const active: string[] = [], reconstructed: string[] = [];
    for (const row of store.getBlocks(sid)) {
        const b = JSON.parse(row.payloadJson) as CompressionBlock;
        check(b.blockId === row.blockId && /^b[1-9]\d*$/.test(b.blockId) && b.active === row.active &&
            typeof b.summary === "string" && [b.directBlockIds, b.directMessageIds, b.effectiveMessageIds].every(
                a => Array.isArray(a) && a.every(id => typeof id === "string")), "некорректный блок legacy");
        if (b.active) active.push(b.blockId);
        originals.set(b.blockId, b);
        blockContents.set(b.blockId, { one: row.one === null ? null : JSON.parse(row.one), full: JSON.parse(row.summary) });
    }
    for (const b of originals.values()) {
        if (!blockContentSnapshot(blockContents, b)) {
            blockContents.set(b.blockId, recoverParent(b, originals, blockContents));
            reconstructed.push(b.blockId);
        }
        const view = blockContents.get(b.blockId)!;
        check(view.full.count > 0 && (!view.one || view.one.count > 0), "пустой снимок блока");
        state.blocks.push(remapBlock(b, plan));
    }
    const snapshots = buildEgressBlockSnapshots({ state, blockContents });
    // При чтении egress отсутствие результата сжатия в legacy представлено как null.
    for (const snapshot of snapshots.values()) snapshot.compressResult ??= null;
    return { snapshots, active, reconstructed };
}

export type Projection = ReturnType<typeof projectSession>;

// Самодостаточная архивная ветка: никакой строки под рабочим sid и никакого
// derivedFromSessionId, которое позволило бы движку унаследовать старые блоки.
export function projectSession(input: DatabaseSync, store: UnifiedStore, target: SqliteDatabase, sid: string, importedAt: number) {
    const s = store.getSessionRow(sid);
    check(s && s.namespace === "dsh" && s.status === "active" && !sid.startsWith("legacy-dsh:"), "неподдерживаемая сессия");
    const id = legacyArchiveId(sid);
    const tail = JSON.parse(s.tailJson).tailSeqs ?? [];
    check(Array.isArray(tail), "ожидается массив tailSeqs");
    const plan = planIdentity(input, sid, tail);
    check(tail.length > 0 || plan.stats.messages === 0, "нет порядка последнего снимка");
    const ops = importMessages(store, sid, plan);
    const { snapshots, active, reconstructed } = importBlocks(store, sid, plan);
    const constants = extractKstateConstants(s.kstateJson);
    delete constants.timestampsHighWaterRefSeq;
    delete constants.refLedgerAligned;
    // Ссылки на вложения включают и сообщения вне tailSeqs. Читаем по паре
    // (seq, хеш) из оригинального CAS, а не через неоднозначный старый номер.
    const media = input.prepare(`SELECT seq,media_hash AS hash FROM message_media WHERE session_id=? ORDER BY seq,media_hash`).all(sid);
    const mapping = { seqByRid: tail, active, reconstructed, media };
    target.transaction(() => {
        target.prepare(`INSERT INTO sessions (session_id, parent_session_id, namespace, status, protocol, title, label,
            host_title, origin, created_at, updated_at, next_block_id, next_run_id, meta_json, metadata_json)
            VALUES (?, ?, 'legacy-dsh', 'active', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(
            id, s.parentSessionId ? legacyArchiveId(s.parentSessionId) : null, s.protocol, s.title, s.label, s.hostTitle,
            s.origin, s.createdAt, s.updatedAt, s.nextBlockId, s.nextRunId, s.metaJson, '{"egressAuthority":true}');
        const ext = target.prepare("INSERT INTO session_ext(session_id,key,value_json,updated_at) VALUES (?,?,?,?)");
        ext.run(id, "legacy:source:v1", serializeExtValue(sid), importedAt);
        ext.run(id, "legacy:map:v1", serializeExtValue(mapping), importedAt);
        egressAppendFoldTurn(target, id, ops, importedAt, { baseSeq: 0 }, { ops: diffBlockSet(new Map(), snapshots), constants });
        target.prepare(`INSERT INTO egress_usage(session_id,op_seq,row_type,at,payload,created_at)
            SELECT ?,op_seq,row_type,at,payload,created_at FROM legacy.egress_usage WHERE session_id=?`).run(id, sid);
        target.prepare(`INSERT INTO session_ext(session_id,key,value_json,updated_at)
            SELECT ?,key,value_json,updated_at FROM legacy.session_ext WHERE session_id=? AND key='usage:stats'`).run(id, sid);
    });
    const hash = createHash("sha256");
    for (const op of ops) hash.update(op.bytes).update("\0");
    const digest = hash.digest("hex");
    const blocks = new Map([...snapshots].map(([key, snap]) => [key, createHash("sha256").update(JSON.stringify(snap)).digest("hex")]));
    return { id, sid, digest, blocks, mappingDigest: createHash("sha256").update(serializeExtValue(mapping)).digest("hex"),
        messages: ops.length, legacy: plan.stats.messages, retired: plan.stats.retired,
        exactRefs: plan.stats.exactRefs, ambiguousRefs: plan.stats.ambiguousRefs, missingRefs: plan.stats.missingRefs,
        originalActive: active.length, reconstructed: reconstructed.length,
        withCoverage: [...snapshots.values()].filter(b => b.coveredRanges.length).length };
}
