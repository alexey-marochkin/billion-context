import { strict as assert } from "node:assert";
import {
    existsSync, linkSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync,
    statSync, symlinkSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { assertSnapshotDestination, assertSnapshotSource, prepareSnapshot } from "../scripts/legacy-egress/snapshot.js";
import { openSqliteDatabase } from "../src/storage/driver.js";
import { migrateSchema } from "../src/storage/schema.js";

function fixture(t: TestContext, sql = "") {
    const root = mkdtempSync(join(realpathSync.native(tmpdir()), "legacy-egress-"));
    t.after(() => rmSync(root, { force: true, recursive: true }));
    const source = join(root, "исходный снимок.db");
    const destination = join(root, "копия.db");
    const { db } = openSqliteDatabase(source, "node:sqlite");
    try {
        db.exec("PRAGMA journal_mode=WAL");
        migrateSchema(db, { legacyTables: true });
        db.exec(`
            INSERT INTO sessions(session_id,created_at,updated_at) VALUES ('s',1,2);
            INSERT INTO egress_usage VALUES ('s',1,'S',11,'{}',12),('s',2,'M',13,'{}',14),
                ('s',3,'F',15,'Проверка'||char(0)||'данных',9007199254740993);
            CREATE TABLE ccr_entries (session_id TEXT PRIMARY KEY, payload BLOB);
            INSERT INTO ccr_entries VALUES ('s',x'00FF');
            ${sql}
        `);
    } finally {
        db.close();
    }
    return { root, source, destination };
}

const oldSchema = `
    ALTER TABLE sessions DROP COLUMN egress_base_rid;
    ALTER TABLE sessions ADD COLUMN ccr_json TEXT;
    ALTER TABLE egress_state DROP COLUMN direction;
    ALTER TABLE egress_state DROP COLUMN payload;
    ALTER TABLE egress_flow DROP COLUMN direction;
    DROP INDEX idx_egress_flow_type;
    ALTER TABLE egress_flow DROP COLUMN type;
    ALTER TABLE egress_block_state DROP COLUMN kstate_json;
    DROP TABLE IF EXISTS egress_debug;
`;

for (const sql of [oldSchema, ""]) {
    test(`Сохраняет legacy и каждое поле usage, схема ${sql ? "старая" : "текущая"}`, async (t) => {
        const { root, source, destination } = fixture(t, sql);
        const bytes = readFileSync(source);
        const mtime = statSync(source, { bigint: true }).mtimeNs;
        if (sql) {
            writeFileSync(source + "-wal", "");
            writeFileSync(source + "-shm", "не изменять");
        }
        const before = readdirSync(root);
        assert.equal(assertSnapshotSource(source).size, BigInt(bytes.length));
        await prepareSnapshot(source, destination);
        assert.deepEqual(readFileSync(source), bytes);
        assert.equal(statSync(source, { bigint: true }).mtimeNs, mtime);
        assert.deepEqual(readdirSync(root).sort(), [...before, "копия.db"].sort());
        if (sql) assert.equal(readFileSync(source + "-shm", "utf8"), "не изменять");
        const db = new DatabaseSync(destination, { readOnly: true });
        try {
            assert.equal(db.prepare("PRAGMA journal_mode").get()?.journal_mode, "delete");
            assert.equal(db.prepare("PRAGMA integrity_check").get()?.integrity_check, "ok");
            assert.equal(db.prepare("SELECT hex(payload) AS value FROM ccr_entries").get()?.value, "00FF");
            assert.equal(db.prepare("SELECT egress_base_rid FROM sessions").get()?.egress_base_rid, null);
            db.prepare("SELECT direction,payload FROM egress_state");
            db.prepare("SELECT direction,type FROM egress_flow");
            db.prepare("SELECT kstate_json FROM egress_block_state");
            const usage = db.prepare("SELECT session_id,op_seq,row_type,at,CAST(payload AS BLOB),created_at FROM egress_usage ORDER BY op_seq");
            usage.setReadBigInts(true);
            assert.deepEqual(usage.all().map(row => Object.values(row)), [
                ["s", 1n, "S", 11n, Uint8Array.from(Buffer.from("{}")), 12n],
                ["s", 2n, "M", 13n, Uint8Array.from(Buffer.from("{}")), 14n],
                ["s", 3n, "F", 15n, Uint8Array.from(Buffer.from("Проверка\0данных")), 9007199254740993n],
            ]);
        } finally {
            db.close();
        }
        await assert.rejects(prepareSnapshot(source, destination), /уже существует/);
    });
}

test("На снимке без egress создаёт полный комплект новых таблиц", async (t) => {
    const { source, destination } = fixture(t, `
        DROP TABLE egress_flow; DROP TABLE egress_state; DROP TABLE egress_usage;
        DROP TABLE egress_block_flow; DROP TABLE egress_block_state; DROP TABLE IF EXISTS egress_debug;
    `);
    await prepareSnapshot(source, destination);
    const db = new DatabaseSync(destination, { readOnly: true });
    try {
        for (const table of ["egress_flow", "egress_state", "egress_usage", "egress_block_flow", "egress_block_state"]) {
            assert.equal(db.prepare(`SELECT count(*) AS n FROM ${table}`).get()?.n, 0);
        }
    } finally {
        db.close();
    }
});

for (const [sql, error] of [
    [oldSchema + "INSERT INTO egress_flow(session_id,op_seq,row_type,payload,created_at) VALUES('s',1,'I','{}',1)", /egress_flow/],
    ["INSERT INTO egress_block_state(session_id,block_id,pos,op_seq,payload,created_at) VALUES('s','b1',1,1,'{}',1)", /egress_block_state/],
    ["DROP TABLE egress_state", /Неполная схема egress/],
    ["ALTER TABLE egress_usage DROP COLUMN payload", /Столбцы или ключи/],
    ["ALTER TABLE refs DROP COLUMN ref_num", /Столбцы или ключи/],
    ["DROP TABLE refs", /Неполная схема legacy/],
    ["UPDATE sessions SET metadata_json='{\"egressAuthority\":true}'", /признаки egress/],
    ["UPDATE sessions SET egress_base_rid=0", /признаки egress/],
    ["UPDATE sessions SET fork_egress_watermark=1", /признаки egress/],
    ["CREATE TRIGGER trap AFTER INSERT ON sessions BEGIN DELETE FROM egress_usage; END", /объекты схемы/],
    ["PRAGMA user_version=13", /версия схемы/],
] as const) {
    test(`Отказ без изменения оригинала: ${sql.trim().split("\n").at(-1)}`, async (t) => {
        const { root, source, destination } = fixture(t, sql);
        const before = readFileSync(source);
        const names = readdirSync(root);
        await assert.rejects(prepareSnapshot(source, destination), error);
        assert.deepEqual(readFileSync(source), before);
        assert.deepEqual(readdirSync(root), names);
    });
}

test("Отказ при существующих файлах назначения и служебных файлах", async (t) => {
    const { source, destination } = fixture(t);
    await assert.rejects(prepareSnapshot(source, source), /уже существует/);
    for (const [i, suffix] of ["-wal", "-shm", "-journal", ".lock", ".chk", ""].entries()) {
        const target = `${destination}-${i}.db`;
        writeFileSync(target + suffix, "не изменять");
        assert.throws(() => assertSnapshotDestination(target));
        await assert.rejects(prepareSnapshot(source, target));
        assert.equal(readFileSync(target + suffix, "utf8"), "не изменять");
        if (suffix) assert.equal(existsSync(target), false);
    }
});

test("Не принимает рабочие пути, ссылки, WAL или незавершённый журнал", async (t) => {
    const { root, source, destination } = fixture(t);
    const dir = join(root, "sessions");
    mkdirSync(dir);
    const live = join(dir, "index.db");
    assert.throws(() => assertSnapshotDestination(live), /Рабочая/);
    assert.throws(() => assertSnapshotSource(live), /Рабочая/);
    await assert.rejects(prepareSnapshot(live, destination), /Рабочая/);
    const alias = join(root, "alias");
    symlinkSync(dir, alias, process.platform === "win32" ? "junction" : "dir");
    assert.throws(() => assertSnapshotDestination(join(alias, "out.db")), /Ссылка/);
    await assert.rejects(prepareSnapshot(join(alias, "old.db"), destination), /Ссылка/);
    for (const suffix of ["-wal", "-journal", ".lock"]) {
        const item = fixture(t);
        writeFileSync(item.source + suffix, "данные");
        assert.throws(() => assertSnapshotSource(item.source), /служебный файл/);
        await assert.rejects(prepareSnapshot(item.source, item.destination), /служебный файл/);
        assert.equal(existsSync(item.destination), false);
        assert.equal(readFileSync(item.source + suffix, "utf8"), "данные");
    }
    linkSync(source, join(root, "alias.db"));
    await assert.rejects(prepareSnapshot(source, destination), /без ссылок/);
    assert.equal(existsSync(destination), false);
});
