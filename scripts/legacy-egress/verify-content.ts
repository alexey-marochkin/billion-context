import { createHash } from "node:crypto";
import type { DatabaseSync, SQLOutputValue, StatementSync } from "node:sqlite";

const REQUIRED = ["messages", "blocks", "refs", "message_media", "content"] as const;
const CONTENT_COLUMNS = ["hash", "byte_len", "refcount", "algo", "bytes"] as const;
const OPTIONAL = ["dead_refs", "checkpoints", "orphan_blocks", "state_fields", "session_ext", "egress_usage", "usage"] as const;
type Table = (typeof REQUIRED)[number] | (typeof OPTIONAL)[number];
type Row = Record<string, SQLOutputValue>;

export interface ContentVerification {
    rows: Partial<Record<Table, number>>;
    contentBytes: number;
    retiredMediaMarkers: number;
    unresolvedRetiredMediaMarkers: number;
    blockViews: { full: number; separateOne: number; placeholders: number; orphanFull: number };
}

class ContentVerificationError extends Error {
    constructor(table: Table | "database", check: string, row?: number) {
        super(`Legacy content verification failed: ${table}/${check}${row === undefined ? "" : ` (row ${row})`}`);
        this.name = "ContentVerificationError";
    }
}

function fail(table: Table | "database", check: string, row?: number): never {
    throw new ContentVerificationError(table, check, row);
}

function ident(value: string): string {
    return `"${value.replaceAll('"', '""')}"`;
}

function shape(db: DatabaseSync, table: Table) {
    const entry = db.prepare("SELECT type, wr FROM pragma_table_list WHERE schema='main' AND name=?").get(table);
    if (!entry) return undefined;
    if (entry.type !== "table") fail(table, "not-a-table");
    const columns = db.prepare("SELECT name, type, [notnull], dflt_value, pk, hidden FROM pragma_table_xinfo(?, 'main') ORDER BY cid").all(table);
    if (columns.some(col => col.hidden !== 0)) fail(table, "unsupported-schema");
    const pk = columns.filter(col => Number(col.pk) > 0).sort((a, b) => Number(a.pk) - Number(b.pk)).map(col => String(col.name));
    if (pk.length === 0) fail(table, "missing-primary-key");
    return { columns, pk, rowid: entry.wr === 0 };
}

function equal(left: SQLOutputValue, right: SQLOutputValue): boolean {
    if (left instanceof Uint8Array && right instanceof Uint8Array) return Buffer.compare(left, right) === 0;
    return Object.is(left, right);
}

function exact(db: DatabaseSync, sql: string): StatementSync {
    const stmt = db.prepare(sql);
    stmt.setReadBigInts(true);
    return stmt;
}

// Сравнение по двум курсорам; ранний выход закрывает оба, в том числе при повреждении.
function compare(a: StatementSync, b: StatementSync, table: Table, visit: (target: Row, row: number) => void,
    allowReorder = false): number | undefined {
    const right = b.iterate();
    let n = 0;
    try {
        for (const left of a.iterate()) {
            n++;
            const next = right.next();
            if (next.done) fail(table, "row-count", n);
            const current: Row = next.value;
            if (allowReorder && left.hash !== current.hash) return undefined;
            for (const key of Object.keys(left)) {
                if (!equal(left[key], current[key])) fail(table, "row-data", n);
            }
            visit(current, n);
        }
        if (!right.next().done) fail(table, "row-count", n + 1);
        return n;
    } finally {
        right.return?.();
    }
}

function jsonObject(raw: SQLOutputValue, table: Table, check: string, n: number): Record<string, unknown> {
    let value: unknown;
    try {
        const text = raw instanceof Uint8Array ? new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(raw) : raw;
        value = typeof text === "string" ? JSON.parse(text) : null;
    } catch {
        fail(table, check, n);
    }
    if (typeof value !== "object" || value === null || Array.isArray(value)) fail(table, check, n);
    return value as Record<string, unknown>;
}

function blockView(raw: SQLOutputValue, table: Table, check: string, n: number): { text: string; count: number } {
    const data = jsonObject(raw, table, check, n);
    if (typeof data.text !== "string" || typeof data.count !== "number" || !Number.isSafeInteger(data.count) || data.count < 0) {
        fail(table, check, n);
    }
    return { text: data.text, count: data.count };
}

// Форматы маркеров совпадают с двумя независимыми путями чтения legacy: imageBase64 и data URL.
function mediaMarkers(bytes: Uint8Array): Set<string> {
    const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const result = new Set<string>();
    if (!buffer.includes("$media")) return result;
    const text = buffer.toString("utf8");
    if (text.includes('"$media"')) {
        let parsed: unknown;
        try { parsed = JSON.parse(text); } catch { /* CAS также хранит обычный текст, не только JSON. */ }
        if (typeof parsed === "object" && parsed !== null && "imageBase64" in parsed) {
            const slot = parsed.imageBase64;
            if (typeof slot === "object" && slot !== null && "$media" in slot && typeof slot.$media === "string") {
                result.add(slot.$media);
            }
        }
    }
    for (const match of text.matchAll(/data:[a-zA-Z0-9.+\/-]+;base64,\{\$media:([0-9a-f]{64})\}/g)) result.add(match[1]);
    return result;
}

function verifyCas(source: DatabaseSync, target: DatabaseSync, physicalOrder: boolean, mediaCount: number) {
    const messages = exact(target, "SELECT session_id, seq, retired_at FROM main.messages INDEXED BY idx_messages_content_hash WHERE content_hash=?");
    const media = target.prepare(`SELECT m.media_hash IS NOT NULL AS mapped FROM main.content c
        LEFT JOIN main.message_media m ON m.session_id=? AND m.seq=? AND m.media_hash=c.hash
        WHERE c.hash=? AND c.byte_len>0`);
    let contentBytes = 0;
    let matchedMedia = 0;
    let retiredMediaMarkers = 0;
    let unresolvedRetiredMediaMarkers = 0;
    function visit({ hash, algo, byte_len, bytes }: Row, n: number): void {
        if (algo !== "sha256" || !(bytes instanceof Uint8Array) || byte_len !== BigInt(bytes.byteLength)
            || createHash("sha256").update(bytes).digest("hex") !== hash) fail("content", "invalid-cas", n);
        contentBytes += bytes.byteLength;
        const markers = mediaMarkers(bytes);
        if (typeof hash !== "string" || markers.size === 0) return;
        for (const row of messages.iterate(hash)) {
            for (const marker of markers) {
                const link = media.get(row.session_id, row.seq, marker);
                if (link?.mapped === 1) {
                    matchedMedia++;
                } else if (typeof row.retired_at === "bigint") {
                    // Штатный retire удаляет mapping и отпускает CAS, не меняя прежний текст сообщения.
                    retiredMediaMarkers++;
                    if (!link) unresolvedRetiredMediaMarkers++;
                } else {
                    fail("message_media", "unresolved-marker");
                }
            }
        }
    }
    function scan(order: string, allowReorder: boolean): number | undefined {
        const sql = `SELECT hash, byte_len, refcount, algo, bytes FROM main.content ORDER BY ${order}`;
        return compare(exact(source, sql), exact(target, sql), "content", visit, allowReorder);
    }
    let rows = physicalOrder ? scan("rowid", true) : undefined;
    if (rows === undefined) {
        contentBytes = matchedMedia = retiredMediaMarkers = unresolvedRetiredMediaMarkers = 0;
        rows = scan("hash", false);
    }
    if (rows === undefined) fail("content", "row-order");
    if (matchedMedia !== mediaCount) fail("message_media", "unbound-mapping");
    return { rows, contentBytes, retiredMediaMarkers, unresolvedRetiredMediaMarkers };
}

function verifyBlocks(db: DatabaseSync, checkOrphans: boolean): ContentVerification["blockViews"] {
    const counts = { full: 0, separateOne: 0, placeholders: 0, orphanFull: 0 };
    const blocks = db.prepare(`SELECT b.payload_json, CAST(b.summary_bytes AS BLOB) AS summary_bytes, f.bytes AS cas_full,
               b.one_hash, o.bytes AS cas_one,
               b.supersedes_block_id, p.block_id AS superseded
        FROM main.blocks b
        LEFT JOIN main.content f ON f.hash=b.summary_hash
        LEFT JOIN main.content o ON o.hash=b.one_hash
        LEFT JOIN main.blocks p ON p.session_id=b.session_id AND p.block_id=b.supersedes_block_id`);
    for (const row of blocks.iterate()) {
        const n = ++counts.full;
        if (row.supersedes_block_id !== null && row.superseded === null) fail("blocks", "unresolved-supersedes", n);
        const payload = jsonObject(row.payload_json, "blocks", "invalid-payload", n);
        const full = blockView(row.cas_full, "blocks", "unresolved-full", n);
        if (row.summary_bytes !== null && !equal(row.summary_bytes, row.cas_full)) fail("blocks", "inline-full-mismatch", n);
        if (row.one_hash !== null) {
            blockView(row.cas_one, "blocks", "unresolved-one", n);
            counts.separateOne++;
        } else if (full.count === 0 && full.text === payload.summary) {
            counts.placeholders++;
        }
    }
    if (checkOrphans) {
        for (const row of db.prepare("SELECT one_json, full_json FROM main.orphan_blocks").iterate()) {
            const n = ++counts.orphanFull;
            blockView(row.full_json, "orphan_blocks", "invalid-full", n);
            if (row.one_json !== null) blockView(row.one_json, "orphan_blocks", "invalid-one", n);
        }
    }
    return counts;
}

// Только чтение неизменяемой пары снимков; вызывающий владеет соединениями и их жизненным циклом.
export function verifyContent(source: DatabaseSync, target: DatabaseSync): ContentVerification {
    if (source === target) fail("database", "same-handle");
    const rows: ContentVerification["rows"] = {};
    let current: Table | "database" = "database";
    let physicalOrder = false;
    try {
        for (const table of [...REQUIRED, ...OPTIONAL]) {
            current = table;
            const left = shape(source, table);
            const right = shape(target, table);
            if (!left && (OPTIONAL as readonly Table[]).includes(table)) {
                if (right && target.prepare(`SELECT 1 FROM main.${table} LIMIT 1`).get()) fail(table, "unexpected-rows");
                continue;
            }
            if (!left || !right) fail(table, "missing-table");
            if (JSON.stringify(left.columns) !== JSON.stringify(right.columns)) fail(table, "schema-mismatch");
            if (table === "content") {
                if (left.columns.length !== CONTENT_COLUMNS.length || CONTENT_COLUMNS.some(name => !left.columns.some(col => col.name === name))
                    || left.pk.length !== 1 || left.pk[0] !== "hash") fail(table, "unsupported-schema");
                physicalOrder = left.rowid && right.rowid;
                continue;
            }
            const cols = left.columns.map(col => ident(String(col.name)));
            // CAST сохраняет исходные байты TEXT, а typeof отличает его от BLOB.
            const projection = cols.flatMap((col, i) => [
                `CASE typeof(${col}) WHEN 'text' THEN CAST(${col} AS BLOB) ELSE ${col} END AS v${i}`,
                `typeof(${col}) AS t${i}`,
            ]);
            const sql = `SELECT ${projection.join(", ")} FROM main.${table} ORDER BY ${left.pk.map(k => `${ident(k)} COLLATE BINARY`).join(", ")}`;
            rows[table] = compare(exact(source, sql), exact(target, sql), table, () => undefined);
        }
        current = "content";
        const content = verifyCas(source, target, physicalOrder, rows.message_media ?? 0);
        rows.content = content.rows;
        current = "messages";
        if (target.prepare("SELECT 1 FROM main.messages m WHERE NOT EXISTS (SELECT 1 FROM main.content c WHERE c.hash=m.content_hash) LIMIT 1").get()) {
            fail("messages", "unresolved-content");
        }
        current = "checkpoints";
        if (rows.checkpoints !== undefined && target.prepare("SELECT 1 FROM main.checkpoints cp WHERE NOT EXISTS (SELECT 1 FROM main.content c WHERE c.hash=cp.state_hash) LIMIT 1").get()) {
            fail("checkpoints", "unresolved-content");
        }
        current = "blocks";
        return { rows, contentBytes: content.contentBytes, retiredMediaMarkers: content.retiredMediaMarkers,
            unresolvedRetiredMediaMarkers: content.unresolvedRetiredMediaMarkers, blockViews: verifyBlocks(target, rows.orphan_blocks !== undefined) };
    } catch (error) {
        if (error instanceof ContentVerificationError) throw error;
        // В сообщении SQLite могут оказаться имена объектов, пути или данные — не передаём его вызывающему.
        fail(current, "sqlite-or-schema-error");
    }
}
