import type { DatabaseSync } from "node:sqlite";
import { BLOCKED_REF, refToIndex } from "../../kernel/src/refs.js";

export type RefIssue = "ambiguous" | "dead" | "missing" | "invalid";
export type IdentityPlan = ReturnType<typeof planIdentity>;

// rid нумерует строки только внутри отдельного архива. Старые mNNNNN разрешаются
// исключительно через seqByRef: одинаковые числа в этих пространствах не связаны.
export function planIdentity(db: DatabaseSync, sessionId: string, snapshotOrder?: readonly number[]) {
    const ridBySeq = new Map<number, number>();
    const seqByRid = new Map<number, number>();
    const seqsById = new Map<string, number[]>();
    const retiredSeqs = new Set<number>();
    const seqByRef = new Map<number, number>();
    // При нескольких версиях id известен, но номер сам по себе не доказывает конкретный seq.
    const idByRef = new Map<number, string>();
    const refIssues = new Map<number, RefIssue>();
    const stats = {
        messages: 0, retired: 0, emptyIds: 0, repeatedIds: 0, assignedRids: 0,
        exactRefs: 0, ambiguousRefs: 0, versionedRefs: 0, deadRefs: 0, missingRefs: 0,
        invalidRefs: 0, blockedRefs: 0, maxLegacyRef: 0, maxRid: 0,
    };

    // messages фиксирует номер при индексации, refs — после возможной перенумерации.
    // Любой спор о владельце номера важнее совпадения с одной из версий.
    const claims = new Map<number, string>();
    // null вместо id обозначает tombstone. При повреждении проекции запрещаем обе трактовки.
    function claim(ref: unknown, projected: unknown, id: string | null): void {
        if (ref === BLOCKED_REF && projected === null && id !== null) {
            stats.blockedRefs++;
            return;
        }
        const n = typeof ref === "string" ? refToIndex(ref) : null;
        const p = typeof projected === "number" && Number.isSafeInteger(projected) && projected >= 1 && projected <= 9_999_999
            ? projected : null;
        stats.maxLegacyRef = Math.max(stats.maxLegacyRef, n ?? 0, p ?? 0);
        if (n === null || (projected !== null && p !== n) || id === "") {
            if (n !== null) refIssues.set(n, "invalid");
            if (p !== null) refIssues.set(p, "invalid");
            if (n === null && p === null) stats.invalidRefs++;
        } else if (id === null) {
            refIssues.set(n, "dead");
        } else if (!refIssues.has(n)) {
            if (claims.has(n) && claims.get(n) !== id) refIssues.set(n, "ambiguous");
            else claims.set(n, id);
        }
    }

    const sourceSeqs = new Set<number>();
    const messages = db.prepare(`SELECT seq, msg_id, ref, ref_num, retired_at IS NOT NULL AS retired
        FROM messages WHERE session_id = ? ORDER BY seq`);
    for (const { seq, msg_id, ref, ref_num, retired } of messages.iterate(sessionId)) {
        if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 0 || sourceSeqs.has(seq) || typeof msg_id !== "string") {
            throw new Error("Некорректная идентичность строки messages");
        }
        sourceSeqs.add(seq);
        if (retired) retiredSeqs.add(seq);
        if (msg_id === "") stats.emptyIds++;
        else {
            const versions = seqsById.get(msg_id);
            if (!versions) seqsById.set(msg_id, [seq]);
            else {
                if (versions.length === 1) stats.repeatedIds++;
                versions.push(seq);
            }
        }
        if (ref !== null || ref_num !== null) claim(ref, ref_num, msg_id);
    }
    for (const row of db.prepare("SELECT raw_id, ref, ref_num FROM refs WHERE session_id = ? ORDER BY ord").iterate(sessionId)) {
        if (typeof row.raw_id !== "string") throw new Error("Некорректный raw_id в refs");
        claim(row.ref, row.ref_num, row.raw_id);
    }
    for (const row of db.prepare("SELECT ref, ref_num FROM dead_refs WHERE session_id = ? ORDER BY ord").iterate(sessionId)) {
        claim(row.ref, row.ref_num, null);
    }

    for (const [n, id] of claims) {
        if (refIssues.has(n)) continue;
        const versions = seqsById.get(id);
        if (!versions) {
            refIssues.set(n, "missing");
            continue;
        }
        idByRef.set(n, id);
        if (versions.length === 1) seqByRef.set(n, versions[0]);
        else {
            refIssues.set(n, "ambiguous");
            stats.versionedRefs++;
        }
    }
    for (const issue of refIssues.values()) {
        if (issue === "ambiguous") stats.ambiguousRefs++;
        if (issue === "dead") stats.deadRefs++;
        if (issue === "missing") stats.missingRefs++;
        if (issue === "invalid") stats.invalidRefs++;
    }
    // В проекции последнего запроса порядок задаёт сам снимок, а не физический seq.
    for (const seq of snapshotOrder ?? sourceSeqs) {
        if (!sourceSeqs.has(seq) || ridBySeq.has(seq) || (snapshotOrder && retiredSeqs.has(seq))) {
            throw new Error("Недостоверная координата в tailSeqs");
        }
        const rid = ridBySeq.size + 1;
        if (rid > 9_999_999) throw new RangeError("Превышен диапазон архивных rid");
        ridBySeq.set(seq, rid);
        seqByRid.set(rid, seq);
    }
    stats.messages = sourceSeqs.size;
    stats.retired = retiredSeqs.size;
    stats.assignedRids = seqByRid.size;
    stats.maxRid = seqByRid.size;
    stats.exactRefs = seqByRef.size;
    return { ridBySeq, seqByRid, seqsById, retiredSeqs, seqByRef, idByRef, refIssues, stats };
}
