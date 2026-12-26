import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { planIdentity } from "../scripts/legacy-egress/identity.js";

function fixture(t: TestContext, rows: string) {
    const db = new DatabaseSync(":memory:");
    t.after(() => db.close());
    db.exec(`
        CREATE TABLE messages(session_id TEXT, seq INTEGER, msg_id TEXT, ref TEXT, ref_num INTEGER,
            retired_at INTEGER, PRIMARY KEY(session_id, seq));
        CREATE TABLE refs(session_id TEXT, ord INTEGER, raw_id TEXT, ref TEXT, ref_num INTEGER,
            PRIMARY KEY(session_id, ord));
        CREATE TABLE dead_refs(session_id TEXT, ord INTEGER, ref TEXT, ref_num INTEGER,
            PRIMARY KEY(session_id, ord));
        ${rows}
        PRAGMA query_only=ON;
    `);
    return db;
}

test("Архив: отдельное плотное пространство rid, retired, пустые id и алиасы одной строки", (t) => {
    const db = fixture(t, `
        INSERT INTO messages VALUES
            ('s', 90, '', NULL, NULL, NULL), ('s', 0, 'old', 'm00009', 9, 0),
            ('s', 7, '', NULL, NULL, 5), ('s', 12, 'other', NULL, NULL, NULL),
            ('another', 0, 'old', 'm00009', 9, NULL);
        INSERT INTO refs VALUES ('s', 0, 'old', 'm00004', 4), ('s', 1, 'other', 'm100000', 100000);
        INSERT INTO dead_refs VALUES ('another', 0, 'm00009', 9), ('s', 0, 'm00001', 1);
    `);
    const plan = planIdentity(db, "s");
    assert.deepEqual([...plan.ridBySeq], [[0, 1], [7, 2], [12, 3], [90, 4]]);
    assert.deepEqual([...plan.seqByRid], [[1, 0], [2, 7], [3, 12], [4, 90]]);
    assert.deepEqual([...plan.retiredSeqs], [0, 7]);
    assert.equal(plan.seqsById.has(""), false);
    assert.deepEqual(plan.seqByRef, new Map([[9, 0], [4, 0], [100000, 12]]));
    assert.deepEqual([...plan.refIssues], [[1, "dead"]]);
    assert.equal(plan.stats.maxLegacyRef, 100000);
    assert.equal(plan.stats.emptyIds, 2);
    assert.equal(plan.stats.retired, 2);
    assert.equal(plan.stats.exactRefs, 3);
    assert.deepEqual(planIdentity(db, "s"), plan);
    assert.equal(planIdentity(db, "absent").stats.maxRid, 0);
});

test("Ссылка на несколько версий даёт только id, а при споре разных id — ни одной привязки", (t) => {
    const db = fixture(t, `
        INSERT INTO messages VALUES
            ('s', 0, 'split', 'm00001', 1, 42), ('s', 1, 'split', 'm00002', 2, NULL),
            ('s', 2, 'left', 'm00003', 3, 42), ('s', 3, 'right', 'm00003', 3, NULL),
            ('s', 4, 'edit', 'm00005', 5, 42), ('s', 5, 'edit', 'm00005', 5, NULL),
            ('s', 6, 'third', 'm00006', 6, NULL);
        INSERT INTO refs VALUES
            ('s', 0, 'split', 'm00004', 4), ('s', 1, 'edit', 'm00005', 5),
            ('s', 2, 'left', 'm00006', 6), ('s', 3, 'third', 'm00007', 7),
            ('s', 4, 'right', 'm00007', 7);
    `);
    const plan = planIdentity(db, "s");
    assert.deepEqual(plan.seqsById.get("split"), [0, 1]);
    assert.deepEqual(plan.seqsById.get("edit"), [4, 5]);
    assert.deepEqual(plan.idByRef, new Map([[1, "split"], [2, "split"], [4, "split"], [5, "edit"]]));
    assert.equal(plan.seqByRef.size, 0);
    assert.equal(plan.stats.repeatedIds, 2);
    assert.equal(plan.stats.versionedRefs, 4);
    assert.equal(plan.stats.ambiguousRefs, 7);
    assert.equal(plan.stats.assignedRids, 7);
    for (let n = 1; n <= 7; n++) assert.equal(plan.refIssues.get(n), "ambiguous");
});

test("Мёртвые, потерянные, защищённые и повреждённые ссылки не открывают сообщения", (t) => {
    const db = fixture(t, `
        INSERT INTO messages VALUES
            ('s', 0, 'old', 'm00001', 1, 10), ('s', 1, '', 'm00002', 2, NULL),
            ('s', 2, 'blocked', 'BLOCKED', NULL, NULL), ('s', 3, 'bad', 'm00003', 4, NULL),
            ('s', 4, 'ok', 'm00004', 4, NULL), ('s', 5, 'other', 'm00003', 3, NULL),
            ('s', 6, 'valid', 'm9999999', NULL, NULL);
        INSERT INTO refs VALUES ('s', 0, 'old', 'm00001', 1), ('s', 1, 'missing', 'm00005', 5),
            ('s', 2, 'blocked', 'BLOCKED', NULL), ('s', 3, 'bad', 'oops', 6),
            ('s', 4, '', 'm00007', 7), ('s', 5, 'overflow', 'm10000000', 10000000);
        INSERT INTO dead_refs VALUES ('s', 0, 'm00001', 1), ('s', 1, 'm00008', 8);
    `);
    const plan = planIdentity(db, "s");
    assert.deepEqual([...plan.seqByRef], [[9999999, 6]]);
    assert.deepEqual([...plan.idByRef], [[9999999, "valid"]]);
    assert.deepEqual(plan.refIssues, new Map([
        [1, "dead"], [2, "invalid"], [3, "invalid"], [4, "invalid"],
        [5, "missing"], [6, "invalid"], [7, "invalid"], [8, "dead"],
    ]));
    assert.equal(plan.stats.deadRefs, 2);
    assert.equal(plan.stats.blockedRefs, 2);
    assert.equal(plan.stats.invalidRefs, 6);
    assert.equal(plan.stats.missingRefs, 1);
});

test("Повреждённая координата не превращается в новую строку архива", (t) => {
    const db = fixture(t, `INSERT INTO messages VALUES ('s', -1, 'bad', 'm00001', 1, NULL);`);
    assert.throws(() => planIdentity(db, "s"), /Некорректная идентичность строки messages/);
});

test("Синтетическая сессия: 45 000 сообщений, три версии id и 15 000 ссылок", (t) => {
    const db = fixture(t, `
        WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM seq WHERE n<44999)
        INSERT INTO messages SELECT 's', n, 'id'||(n/3), printf('m%05d', 1+n/3), 1+n/3,
            CASE WHEN n%3 <> 2 THEN 1 END FROM seq;
        INSERT INTO refs SELECT session_id, seq/3, msg_id, ref, ref_num FROM messages WHERE seq%3=2;
    `);
    const start = performance.now();
    const plan = planIdentity(db, "s");
    t.diagnostic(`План для 45 000 строк: ${(performance.now() - start).toFixed(1)} мс`);
    assert.equal(plan.ridBySeq.size, 45000);
    assert.equal(plan.stats.retired, 30000);
    assert.equal(plan.stats.versionedRefs, 15000);
    assert.equal(plan.idByRef.size, 15000);
    assert.equal(plan.seqByRef.size, 0);
    assert.deepEqual(plan.seqsById.get("id14999"), [44997, 44998, 44999]);
});
