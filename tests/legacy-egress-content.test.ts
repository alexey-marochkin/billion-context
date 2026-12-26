import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { verifyContent } from "../scripts/legacy-egress/verify-content.js";

const SESSION = "private-session-do-not-print";
const TEXT = "private-body-do-not-print";
const DB_SCHEMA = `
    CREATE TABLE content(hash TEXT PRIMARY KEY, byte_len INTEGER NOT NULL, refcount INTEGER NOT NULL, algo TEXT NOT NULL, bytes BLOB NOT NULL);
    CREATE TABLE messages(session_id TEXT, seq INTEGER, msg_id TEXT, content_hash TEXT, retired_at INTEGER, PRIMARY KEY(session_id,seq));
    CREATE INDEX idx_messages_content_hash ON messages(content_hash);
    CREATE TABLE blocks(session_id TEXT, block_id TEXT, payload_json TEXT, summary_bytes BLOB, summary_hash TEXT, one_hash TEXT, supersedes_block_id TEXT, PRIMARY KEY(session_id,block_id));
    CREATE TABLE refs(session_id TEXT, ord INTEGER, raw_id TEXT, ref TEXT, PRIMARY KEY(session_id,ord));
    CREATE TABLE message_media(session_id TEXT, seq INTEGER, media_hash TEXT, PRIMARY KEY(session_id,seq,media_hash)) WITHOUT ROWID;
    CREATE TABLE dead_refs(session_id TEXT, ord INTEGER, ref TEXT, PRIMARY KEY(session_id,ord));
    CREATE TABLE checkpoints(cp_id TEXT PRIMARY KEY, state_hash TEXT);
    CREATE TABLE orphan_blocks(session_id TEXT, block_id TEXT, one_json TEXT, full_json TEXT, PRIMARY KEY(session_id,block_id));
    CREATE TABLE state_fields(session_id TEXT, field TEXT, value_json TEXT, PRIMARY KEY(session_id,field));
    CREATE TABLE session_ext(session_id TEXT, key TEXT, value_json TEXT, PRIMARY KEY(session_id,key));
    CREATE TABLE egress_usage(session_id TEXT, op_seq INTEGER, payload TEXT, PRIMARY KEY(session_id,op_seq));
`;

function blob(db: DatabaseSync, text: string | Buffer): string {
    const bytes = typeof text === "string" ? Buffer.from(text) : text;
    const hash = createHash("sha256").update(bytes).digest("hex");
    db.prepare("INSERT INTO content VALUES (?, ?, 1, 'sha256', ?)").run(hash, bytes.length, bytes);
    return hash;
}

function fixture(db: DatabaseSync) {
    db.exec(DB_SCHEMA);
    const media = blob(db, "aGVsbG8=");
    const media2 = blob(db, "d29ybGQ=");
    const message = blob(db, JSON.stringify({ text: `data:image/png;base64,{$media:${media2}}`, imageBase64: { $media: media } }));
    const checkpoint = blob(db, "{}");
    const full = Buffer.from(JSON.stringify({ text: `${TEXT}\n\u0000 Привет`, count: 2 }));
    const one = blob(db, JSON.stringify({ text: "кратко", count: 1 }));
    const fullHash = blob(db, full);
    const placeholderHash = blob(db, JSON.stringify({ text: "сводка", count: 0 }));
    db.prepare("INSERT INTO messages VALUES (?, ?, 'm0', ?, NULL)").run(SESSION, 9007199254740993n, message);
    const insertMedia = db.prepare("INSERT INTO message_media VALUES (?, ?, ?)");
    insertMedia.run(SESSION, 9007199254740993n, media);
    insertMedia.run(SESSION, 9007199254740993n, media2);
    const insertBlock = db.prepare("INSERT INTO blocks VALUES (?, ?, ?, ?, ?, ?, NULL)");
    insertBlock.run(SESSION, "a", '{"summary":"сводка"}', full, fullHash, one);
    insertBlock.run(SESSION, "b", '{"summary":"сводка"}', null, fullHash, null);
    insertBlock.run(SESSION, "c", '{"summary":"сводка"}', null, placeholderHash, null);
    db.prepare("INSERT INTO refs VALUES (?, 0, 'old-ghost', 'm1')").run(SESSION);
    db.prepare("INSERT INTO dead_refs VALUES (?, 0, 'm2')").run(SESSION);
    db.prepare("INSERT INTO checkpoints VALUES ('old-checkpoint', ?)").run(checkpoint);
    db.prepare("INSERT INTO orphan_blocks VALUES (?, 'orphan', NULL, ?)").run(SESSION, full.toString());
    db.prepare("INSERT INTO state_fields VALUES (?, 'a', 'null')").run(SESSION);
    db.prepare("INSERT INTO session_ext VALUES (?, 'usage:stats', '{}')").run(SESSION);
    db.prepare("INSERT INTO egress_usage VALUES (?, 1, '{}')").run(SESSION);
    return { fullHash, media, message };
}

function pair(t: TestContext) {
    const source = new DatabaseSync(":memory:");
    const target = new DatabaseSync(":memory:");
    t.after(() => { source.close(); target.close(); });
    fixture(source);
    const ids = fixture(target);
    return { source, target, ids };
}

function rejects(source: DatabaseSync, target: DatabaseSync, reason: RegExp): void {
    assert.throws(() => verifyContent(source, target), (error: unknown) => {
        assert.ok(error instanceof Error);
        assert.match(error.message, reason);
        assert.doesNotMatch(error.message, /private-session|private-body|old-checkpoint|path-to-local/);
        assert.equal(error.cause, undefined);
        return true;
    });
}

test("Сверяет CAS, оба вида снимков, вложения, старые ссылки и usage независимо от rowid", t => {
    const { source, target, ids } = pair(t);
    target.prepare("UPDATE content SET rowid=rowid+100 WHERE hash=?").run(ids.message);
    const result = verifyContent(source, target);
    assert.deepEqual(result.rows, { messages: 1, blocks: 3, refs: 1, message_media: 2, content: 7, dead_refs: 1,
        checkpoints: 1, orphan_blocks: 1, state_fields: 1, session_ext: 1, egress_usage: 1 });
    assert.deepEqual(result.blockViews, { full: 3, separateOne: 1, placeholders: 1, orphanFull: 1 });
    assert.equal(result.contentBytes, source.prepare("SELECT sum(byte_len) AS n FROM content").get()?.n);
});

test("Не теряет младшие биты 64-битного ключа и ловит замену BLOB равной длины", t => {
    const { source, target, ids } = pair(t);
    target.exec("UPDATE messages SET seq=9007199254740992");
    rejects(source, target, /messages\/row-data/);
    target.exec("UPDATE messages SET seq=9007199254740993");
    target.prepare("UPDATE content SET bytes=zeroblob(byte_len) WHERE hash=?").run(ids.message);
    rejects(source, target, /content\/row-data/);
});

test("Отклоняет переставленные или пропавшие ссылки и события usage", t => {
    const { source, target, ids } = pair(t);
    target.exec("UPDATE refs SET ref='m9'");
    rejects(source, target, /refs\/row-data/);
    target.exec("UPDATE refs SET ref='m1'; UPDATE egress_usage SET payload='[]'");
    rejects(source, target, /egress_usage\/row-data/);
    target.exec("UPDATE egress_usage SET payload='{}'");
    target.prepare("DELETE FROM message_media WHERE media_hash=?").run(ids.media);
    rejects(source, target, /message_media\/(row-count|row-data)/);
});

test("Не принимает одинаково повреждённые CAS и контрольные точки", t => {
    const { source, target, ids } = pair(t);
    for (const db of [source, target]) db.prepare("UPDATE content SET bytes=zeroblob(byte_len) WHERE hash=?").run(ids.media);
    rejects(source, target, /content\/invalid-cas/);
    for (const db of [source, target]) {
        db.prepare("UPDATE content SET bytes=? WHERE hash=?").run(Buffer.from("aGVsbG8="), ids.media);
        db.exec("UPDATE checkpoints SET state_hash='path-to-local'");
    }
    rejects(source, target, /checkpoints\/unresolved-content/);
});

test("Не принимает одинаково повреждённые full, one и маркеры вложений", t => {
    const { source, target, ids } = pair(t);
    for (const db of [source, target]) db.exec("UPDATE blocks SET one_hash='path-to-local' WHERE block_id='a'");
    rejects(source, target, /blocks\/unresolved-one/);
    for (const db of [source, target]) db.exec("UPDATE blocks SET one_hash=NULL, summary_bytes=x'ff' WHERE block_id='a'");
    rejects(source, target, /blocks\/inline-full-mismatch/);
    for (const db of [source, target]) db.exec("UPDATE blocks SET summary_bytes=NULL, summary_hash='path-to-local' WHERE block_id='a'");
    rejects(source, target, /blocks\/unresolved-full/);
    for (const db of [source, target]) {
        db.prepare("UPDATE blocks SET summary_hash=? WHERE block_id='a'").run(ids.fullHash);
        db.prepare("DELETE FROM message_media WHERE media_hash=?").run(ids.media);
    }
    rejects(source, target, /message_media\/unresolved-marker/);
});

test("Отклоняет неизвестную привязку media и отсутствие обязательной таблицы", t => {
    const { source, target, ids } = pair(t);
    for (const db of [source, target]) db.prepare("INSERT INTO message_media VALUES (?, 0, ?)").run(SESSION, ids.media);
    rejects(source, target, /message_media\/unbound-mapping/);
    target.exec("DROP TABLE message_media");
    rejects(source, target, /message_media\/missing-table/);
});

test("Различает произвольный текст с NUL, BLOB и другое состояние usage", t => {
    const { source, target } = pair(t);
    for (const db of [source, target]) db.exec("UPDATE refs SET ref=CAST(x'6d310061' AS TEXT)");
    target.exec("UPDATE refs SET ref=CAST(x'6d310062' AS TEXT)");
    rejects(source, target, /refs\/row-data/);
    target.exec("UPDATE refs SET ref=x'6d310061'");
    rejects(source, target, /refs\/row-data/);
    target.exec("UPDATE refs SET ref=CAST(x'6d310061' AS TEXT); CREATE TABLE usage(id INTEGER PRIMARY KEY); INSERT INTO usage VALUES (7)");
    rejects(source, target, /usage\/unexpected-rows/);
});

test("Считает известные утраты медиа только у снятых сообщений", t => {
    const { source, target, ids } = pair(t);
    for (const db of [source, target]) {
        db.exec("UPDATE messages SET retired_at=1; DELETE FROM message_media");
        db.prepare("DELETE FROM content WHERE hash=?").run(ids.media);
    }
    const result = verifyContent(source, target);
    assert.equal(result.retiredMediaMarkers, 2);
    assert.equal(result.unresolvedRetiredMediaMarkers, 1);
    for (const db of [source, target]) db.exec("UPDATE messages SET retired_at=NULL");
    rejects(source, target, /message_media\/unresolved-marker/);
});

test("Отклоняет висячий supersedes и редактирует исключение SQLite", t => {
    const { source, target } = pair(t);
    for (const db of [source, target]) db.exec("UPDATE blocks SET supersedes_block_id='path-to-local'");
    rejects(source, target, /blocks\/unresolved-supersedes/);
    for (const db of [source, target]) db.exec("UPDATE blocks SET supersedes_block_id=NULL");
    target.exec("ALTER TABLE messages RENAME TO \"path-to-local\"; CREATE VIEW messages AS SELECT * FROM \"path-to-local\"");
    rejects(source, target, /messages\/not-a-table/);
});

test("Сверяет inline full класса TEXT с побайтно равным CAS BLOB", t => {
    const { source, target } = pair(t);
    for (const db of [source, target]) db.exec("UPDATE blocks SET summary_bytes=CAST(summary_bytes AS TEXT) WHERE block_id='a'");
    assert.equal(verifyContent(source, target).blockViews.full, 3);
    for (const db of [source, target]) db.exec("UPDATE blocks SET summary_bytes=summary_bytes || ' ' WHERE block_id='a'");
    rejects(source, target, /blocks\/inline-full-mismatch/);
});
