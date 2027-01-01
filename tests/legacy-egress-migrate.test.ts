import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, readdirSync, rmSync, existsSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { createCore, defaultConfig, type CompressionBlock, type CoreMessage } from "acp-kernel";
import { migrate } from "../scripts/legacy-egress/migrate.js";
import { combine } from "../scripts/legacy-egress/combine.js";
import { prepareNudgeSnapshot } from "../scripts/legacy-egress/nudge.js";
import { resolveDecompress, executeSearchContextTarget } from "../src/decompress-shared.js";
import { createSession, getSession, _resetSessionsForTest } from "../src/session.js";
import { handlePluginTool, _resetPluginStateForTest } from "../src/plugin.js";
import { recordToolUseId, resetToolRingForTest } from "../src/tool-ring.js";
import { _setStoreForTest, _resetStoreForTest, SessionStore } from "../src/persist.js";
import { legacyArchiveId, egressBlockAppend, egressBlockView } from "../src/storage/egress-block.js";
import { egressAppendTurn, egressStateRead, egressConversationAtOpSeq, type InsertOp } from "../src/storage/egress-state.js";
import { openSqliteDatabase } from "../src/storage/driver.js";
import { migrateSchema } from "../src/storage/schema.js";
import { UnifiedStore } from "../src/storage/store.js";
import { planIngest } from "../src/storage/ingest.js";
import { recordEgressTurn } from "../src/storage/egress-record.js";
import { planEgressTurn } from "../src/server/egress-turn-planner.js";

const sid = "session-11111111-2222-4333-8444-555555555555";
const first = "h_1111111111111111", second = "h_2222222222222222", third = "h_3333333333333333";
const media = Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), Buffer.alloc(2244, 120)]).toString("base64");
const block = (blockId: string, ids: string[], children: string[] = []): CompressionBlock => ({
    blockId, tier: children.length ? 2 : 1, generation: "young", createdAt: 1, survivedCount: 0,
    runId: "r1", active: blockId === "b3", compressedTokens: 98, summary: `Тема ${blockId}`,
    directBlockIds: children, effectiveMessageIds: ids, directMessageIds: children.length ? [] : ids,
    startRef: "m00021", endRef: "m00035",
});

function fixture(t: TestContext, toolText = "результат", sourceId = sid, install = sid.slice(8)) {
    const root = mkdtempSync(join(tmpdir(), "legacy-migration-"));
    t.after(() => rmSync(root, { force: true, recursive: true, maxRetries: 5 }));
    const source = join(root, "источник.db"), out = join(root, "проверено");
    const env = { BILI_CONFIG_FILE: join(root, "none.json"), BILI_ROLLOUT_EGRESS_PLANE: "0", BILI_STORAGE_UNIFIED: "full",
        BILI_SESSIONS_DIR: join(root, "unused"), XDG_STATE_HOME: root, XDG_CONFIG_HOME: root, XDG_DATA_HOME: root };
    for (const [k, v] of Object.entries(env)) {
        const old = process.env[k];
        process.env[k] = v;
        t.after(() => { if (old === undefined) delete process.env[k]; else process.env[k] = old; });
    }
    const store = UnifiedStore.open(source, "node:sqlite", { legacyTables: true });
    try {
        const messages: CoreMessage[] = [
            { id: first, role: "user", contentType: "text", text: "Вопрос", ts: 2 },
            { id: second, role: "assistant", contentType: "tool-call", text: '{"x":1}', toolCallId: "call", toolName: "f", ts: 4 },
            { id: third, role: "tool", contentType: "tool-result", text: toolText, toolCallId: "call", ts: 6 },
        ];
        Object.assign(messages[0], { imageBase64: media, rawResponsesItem: { url: `data:image/png;base64,${media}` } });
        const data = planIngest({ id: sourceId, createdAt: 1, lastSeen: 8, meta: { protocol: "responses" }, stats: {},
            metadata: { pluginAgent: "dsh" }, lastMessages: messages, pluginSnapshot: [messages[1], messages[2], messages[0]],
            state: { blocks: [block("b1", [first]), block("b2", [third]), block("b3", [first, third], ["b1", "b2"])],
                messageRefs: { byRaw: { [first]: "m00021", [second]: "m00023", [third]: "m00035" }, byRef: {} },
                nextBlockId: 4, nextRunId: 2 },
            blockContents: new Map([
                ["b1", { one: null, full: { text: `Скрытый первоисточник ${toolText}`, count: 1 } }],
                ["b2", { one: { text: "Первый уровень", count: 1 }, full: { text: "Архив результата", count: 1 } }],
            ]),
        });
        assert.ok(store.ingestSession(data, undefined, { completeLog: true }));
        store.egressUsageAppend(sourceId, [{ type: "M", at: 4 }]);
        store.setSessionExt(sourceId, "usage:stats", { requests: 1 });
        store.setKv("rollout", "install-id", { id: install });
        store.setSessionExt("disabled-before-first-request", "mc:enabled", false);
    } finally { store.close(); }
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    return { source, out, root, index: join(out, "index.db"), archive: join(out, "legacy-egress.db") };
}

// В отличие от переноса legacy, этот снимок содержит уже действующий журнал egress.
function egressFixture(t: TestContext, extra = "") {
    const root = mkdtempSync(join(tmpdir(), "egress-nudge-"));
    t.after(() => rmSync(root, { force: true, recursive: true, maxRetries: 5 }));
    const source = join(root, "копия.db"), out = join(root, "проверено");
    for (const [k, v] of Object.entries({ BILI_CONFIG_FILE: join(root, "none.json"), BILI_ROLLOUT_EGRESS_PLANE: "1",
        BILI_SESSIONS_DIR: join(root, "unused") })) {
        const old = process.env[k];
        process.env[k] = v;
        t.after(() => { if (old === undefined) delete process.env[k]; else process.env[k] = old; });
    }
    const { db } = openSqliteDatabase(source, "node:sqlite");
    try {
        migrateSchema(db, { legacyTables: false });
        db.exec(`INSERT INTO sessions(session_id,created_at,updated_at) VALUES('private',1,2);
            INSERT INTO egress_flow(session_id,op_seq,row_type,rid,type,direction,payload,bytes,created_at)
                VALUES('private',1,'I',1,'text','req','{}','а'||char(0)||'б',9007199254740993);
            INSERT INTO egress_state(session_id,rid,msgid,pos,op_seq,tokens,type,direction,payload,bytes,created_at)
                VALUES('private',1,'',0,1,1,'text','req','{}','а'||char(0)||'б',9007199254740993);
            INSERT INTO egress_block_flow(session_id,op_seq,row_type,block_id,payload,created_at) VALUES('private',1,'I','b1','{}',1);
            INSERT INTO egress_block_state(session_id,block_id,pos,op_seq,payload,created_at) VALUES('private','b1',0,1,'{}',1);
            ${extra}`);
    } finally { db.close(); }
    return { root, source, out };
}

test("nudge: меняется только схема копии, сохраняются байты, большие числа и обе пары таблиц", async t => {
    const { source, out } = egressFixture(t);
    const original = readFileSync(source);
    const report = await prepareNudgeSnapshot(source, out);
    assert.deepEqual(readFileSync(source), original);
    assert.deepEqual(JSON.parse(JSON.stringify(report.rows)), { sessions: 1, operations: 1, live: 1, blockOperations: 1, blocks: 1 });
    assert.ok(!readFileSync(join(out, "report.json"), "utf8").includes("private"));
    const { db } = openSqliteDatabase(join(out, "index.db"), "node:sqlite");
    try {
        migrateSchema(db, { legacyTables: false });
        assert.ok(db.prepare(`SELECT 1 FROM egress_flow f JOIN egress_state s USING(session_id,rid)
            WHERE f.nudge IS NULL AND f.created_at=9007199254740993 AND s.created_at=f.created_at
            AND hex(f.bytes)='D0B000D0B1' AND hex(s.bytes)=hex(f.bytes)`).get());
        assert.ok(db.prepare("SELECT 1 FROM egress_block_state JOIN egress_block_flow USING(session_id,block_id,op_seq) WHERE block_id='b1'").get());
        db.exec("INSERT INTO egress_flow(session_id,op_seq,row_type,nudge,payload,created_at) VALUES('private',2,'U','{}','{}',2)");
    } finally { db.close(); }
    await assert.rejects(prepareNudgeSnapshot(source, out), /уже существует/);
});

for (const extra of ["ALTER TABLE egress_flow ADD COLUMN nudge TEXT", "DROP TABLE egress_block_state",
    "ALTER TABLE egress_state DROP COLUMN direction", "PRAGMA user_version=13", "CREATE VIEW extra AS SELECT * FROM sessions"]) {
    test(`nudge: не публикуем копию для чужой схемы: ${extra}`, async t => {
        const { root, source, out } = egressFixture(t, extra);
        const original = readFileSync(source);
        await assert.rejects(prepareNudgeSnapshot(source, out), /исходный индекс egress/);
        assert.deepEqual(readFileSync(source), original);
        assert.deepEqual(readdirSync(root), ["копия.db"]);
    });
}

test("nudge: рабочее имя, WAL и отключённая изоляция запрещены", async t => {
    const { root, source, out } = egressFixture(t);
    await assert.rejects(prepareNudgeSnapshot(join(root, "index.db"), out), /рабочий index.db/);
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
    await assert.rejects(prepareNudgeSnapshot(source, out), /изолированные/);
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "1";
    writeFileSync(source + "-wal", "данные");
    await assert.rejects(prepareNudgeSnapshot(source, out), /служебный файл/);
    assert.equal(existsSync(out), false);
});

test("Миграция сохраняет порядок, байты фото, вызов инструмента, пропуски и чтение после перезапуска", async t => {
    const { source, out, index, archive } = fixture(t);
    const original = readFileSync(source);
    const report = await migrate(source, out);
    assert.deepEqual(readFileSync(source), original);
    assert.equal(report.reconstructed, 1);
    assert.equal(report.verified.rows.message_media, 1);
    assert.equal(report.snapshotMessages, 3);
    assert.equal(report.originalActive, 1);
    assert.equal(report.withCoverage, 3);
    assert.equal(JSON.stringify(report).includes(sid), false);
    UnifiedStore.readStandalone(join(out, "legacy.db"), store => {
        const row = store.getMessages(sid).find(r => r.msgId === first);
        assert.ok(row);
        assert.equal(JSON.parse(row.content).rawResponsesItem.url, `data:image/png;base64,${media}`);
    });
    const aid = legacyArchiveId(sid);
    UnifiedStore.readStandalone(archive, store => {
        assert.equal(store.hasLegacyTables(), false);
        assert.equal(store.getSessionRow(sid), null);
        assert.deepEqual(store.getSessionExt(aid, "usage:stats"), { requests: 1 });
        const rows = store.egressStateView(aid);
        assert.deepEqual(rows.map(r => [r.rid, JSON.parse(r.bytes).id, r.role]), [[1, "r1", "user"], [2, "r2", "assistant"], [3, "r3", "tool"]]);
        assert.equal(JSON.parse(rows[0].bytes).imageBase64, media);
        assert.equal(JSON.parse(rows[0].bytes).rawResponsesItem, undefined);
        assert.equal(JSON.parse(rows[1].bytes).text, '{"x":1}');
        assert.deepEqual(store.egressBlockView(aid).get("b3")?.coveredRanges, [{ start: 1, end: 1 }, { start: 3, end: 3 }]);
    });
    const core = createCore(), config = defaultConfig(200000);
    for (let pass = 0; pass < 2; pass++) {
        const server = new SessionStore({ enabled: true, dir: out, debounceMs: 60000 });
        _setStoreForTest(server);
        try {
            assert.ok(await server.waitForReplicas(5000));
            const store = server.egressOpLogStore()!;
            assert.equal(await server.loadAsync(aid), null);
            assert.equal(store.getSessionExt("disabled-before-first-request", "mc:enabled"), false);
            assert.equal(store.getSessionExt(sid, "usage:stats"), undefined);
            if (!pass) {
                assert.equal(store.egressStateMaxSeq(sid), 0);
                recordEgressTurn(planEgressTurn({ store, sessionId: sid, prev: undefined, conversation: [{ id: "r1", role: "user", text: "Новая ветка" }],
                    systemText: undefined, nowMs: 100 }));
            }
            assert.equal(store.egressStateView(sid).length, 1);
            const session = createSession(sid);
            session.metadata = { pluginAgent: "dsh", egressAuthority: true };
            session.state.blocks = [block("b1", [])];
            session.blockContents.set("b1", { one: null, full: { text: "Живой блок", count: 1 } });
            const ctx = { session, core, config, messages: [], log: () => {} };
            const search = (query: string) => executeSearchContextTarget({ query }, core, session.id, session.state, ctx);
            assert.match(search("legacy: первоисточник").text, /legacy:b1/);
            assert.doesNotMatch(search("первоисточник").text, /legacy:b1/);
            assert.match(resolveDecompress({ blockId: "b1" }, ctx).text, /Живой блок/);
            assert.match(resolveDecompress({ blockId: "legacy:b2" }, ctx).text, /Первый уровень/);
            assert.match(resolveDecompress({ blockId: "legacy:b2", full: true }, ctx).text, /Архив результата/);
            assert.match(resolveDecompress({ blockId: "legacy:b3" }, ctx).text, /Скрытый первоисточник результат\n\nАрхив результата/);
            assert.equal(session.stats.wholeBlockRestores, 1);
            assert.equal(session.state.blocks.length, 1);
            const cp = { ...ctx, session: { ...session, id: `${sid}:dsh-cp:cp1` } };
            assert.match(resolveDecompress({ blockId: "legacy:b1" }, cp).text, /первоисточник/);
            for (const other of ["foreign", `${sid}|sub:123`, `${sid}:dsh-cp:cp1:other`]) {
                const foreign = { ...ctx, session: { ...session, id: other } };
                assert.equal(resolveDecompress({ blockId: "legacy:b1" }, foreign).outcome, "failure");
                assert.equal(executeSearchContextTarget({ query: "legacy: Тема" }, core, other, session.state, foreign).outcome, "failure");
            }
            assert.equal(resolveDecompress({ blockId: "legacy:b2", startId: "m00001" }, ctx).outcome, "failure");
            assert.equal(executeSearchContextTarget({ query: "legacy: Тема", conversation_id: sid }, core, sid, session.state, ctx).outcome, "failure");
            assert.equal(store.egressBlockView(aid).size, 0);
            assert.equal(store.readLegacyArchive(a => a.egressBlockView(aid).size), 3);
            for (const toFile of [archive, "file://remote.invalid/path", "\\\\remote.invalid\\target"]) {
                const failed = resolveDecompress({ blockId: "legacy:b1", toFile }, ctx);
                assert.equal(failed.outcome, "failure");
                assert.doesNotMatch(failed.text, /первоисточник/);
            }
            assert.match(resolveDecompress({ imageRef: "legacy:list" }, ctx).text, /legacy:i1/);
            const restored = resolveDecompress({ imageRef: "legacy:i1" }, ctx);
            assert.equal(restored.outcome, "success");
            assert.equal(readFileSync(restored.text.split("\n")[1]).toString("base64"), media);
            assert.equal(resolveDecompress({ imageRef: "legacy:m00021" }, ctx).outcome, "failure");
        } finally { _resetStoreForTest(); }
    }
    await assert.rejects(migrate(source, out), /уже существует/);
    await assert.rejects(migrate(index, join(out, "повтор")), /Уже есть данные egress|Неполная схема legacy/);
    assert.deepEqual(readFileSync(source), original);
});

test("Маршрут legacy требует свой нативный sid и не следует за чужим toolCallId", async t => {
    const { source, out, archive } = fixture(t);
    await migrate(source, out);
    const server = new SessionStore({ enabled: true, dir: out, debounceMs: 60000 });
    _setStoreForTest(server);
    _resetSessionsForTest();
    _resetPluginStateForTest();
    resetToolRingForTest();
    try {
        assert.ok(await server.waitForReplicas(5000));
        const live = getSession(sid);
        live.metadata = { pluginAgent: "dsh", egressAuthority: true };
        const sibling = getSession("other-chat");
        sibling.metadata = { pluginAgent: "dsh", egressAuthority: true };
        recordToolUseId("duplicate", sid);
        const deps = { core: createCore(), config: defaultConfig(1000000), log: () => {} };
        async function post(conversationId: string, nativeCaller: boolean, toolCallId: string, tool: string, args: object) {
            let status = 0, text = "";
            const res = { writeHead(code: number) { status = code; }, end(chunk: string) { text = chunk; } } as unknown as import("node:http").ServerResponse;
            await handlePluginTool(JSON.stringify({ conversationId, nativeCaller, toolCallId, tool, args }), res, deps);
            return { status, text };
        }
        for (const [tool, args] of [["decompress", { blockId: "legacy:b1" }], ["decompress", { imageRef: "legacy:list" }],
            ["search_context", { query: "legacy: первоисточник" }]] as const) {
            for (const [id, native] of [[sibling.id, true], [sid, false], ["", true]] as const) {
                const res = await post(id, native, "duplicate", tool, args);
                assert.equal(res.status, 403);
                assert.doesNotMatch(res.text, /первоисточник|legacy:i1/);
            }
            const own = await post(sid, true, "duplicate", tool, args);
            assert.equal(own.status, 200);
            assert.match(own.text, /первоисточник|legacy:i1/);
        }
        assert.equal(server.hasPending(sid), false);
        // Повреждение только материализованной строки не должно пройти ни в поиск, ни в выдачу.
        const db = new DatabaseSync(archive);
        db.exec("UPDATE egress_block_state SET payload=json_set(payload,'$.block.summary','Подмена') WHERE block_id='b1'");
        db.close();
        const search = await post(sid, true, "duplicate", "search_context", { query: "legacy: Подмена" });
        assert.equal(search.status, 500);
        assert.doesNotMatch(search.text, /Подмена|первоисточник/);
        const restore = await post(sid, true, "duplicate", "decompress", { blockId: "legacy:b1" });
        assert.doesNotMatch(restore.text, /Подмена|первоисточник/);
        assert.match(restore.text, /failure/);
    } finally {
        _resetSessionsForTest();
        _resetPluginStateForTest();
        resetToolRingForTest();
        _resetStoreForTest();
    }
});

for (const cp of [false, true]) test(`Два архива: разные оригиналы одного b1, контрольная точка=${cp}`, async t => {
    const a = fixture(t, "прошлое");
    const b = fixture(t, "продолжение", cp ? `${sid}:dsh-cp:cp1` : sid);
    await migrate(a.source, a.out);
    await migrate(b.source, b.out);
    const pair = join(a.root, "пара");
    await combine(a.out, b.out, pair);
    const prefix = cp ? "legacy:recent:cp1:" : "legacy:recent:";
    const server = new SessionStore({ enabled: true, dir: pair, debounceMs: 60000 });
    _setStoreForTest(server);
    try {
        assert.ok(await server.waitForReplicas(5000));
        assert.equal(server.egressOpLogStore()!.getSessionExt("disabled-before-first-request", "mc:enabled"), false);
        const session = createSession(`${sid}:dsh-cp:next`);
        session.metadata = { pluginAgent: "dsh", egressAuthority: true };
        const ctx = { session, core: createCore(), config: defaultConfig(100000), messages: [], log: () => {} };
        const search = executeSearchContextTarget({ query: "legacy: первоисточник" }, ctx.core, session.id, session.state, ctx);
        assert.ok(search.text.includes("legacy:b1 (") && search.text.includes(`${prefix}b1 (`));
        assert.match(resolveDecompress({ blockId: "legacy:b1" }, ctx).text, /первоисточник прошлое/);
        assert.match(resolveDecompress({ blockId: `${prefix}b1` }, ctx).text, /первоисточник продолжение/);
        assert.equal(resolveDecompress({ blockId: "legacy:recent:cp2:b1" }, ctx).outcome, "failure");
        assert.equal(resolveDecompress({ blockId: "legacy:recent:../b1" }, ctx).outcome, "failure");
        const list = resolveDecompress({ imageRef: "legacy:list" }, ctx).text;
        assert.ok(list.includes("legacy:i1 ") && list.includes(`${prefix}i1 `));
        const image = resolveDecompress({ imageRef: `${prefix}i1` }, ctx);
        assert.equal(image.outcome, "success");
        assert.equal(readFileSync(image.text.split("\n")[1]).toString("base64"), media);
        const other = { ...ctx, session: { ...session, id: `${sid}|sub:123` } };
        assert.equal(resolveDecompress({ blockId: `${prefix}b1` }, other).outcome, "failure");
        assert.equal(resolveDecompress({ imageRef: `${prefix}i1` }, other).outcome, "failure");
    } finally { _resetStoreForTest(); }
});

test("Постороннюю установку, повтор одного поколения и изменённый архив нельзя присоединить", async t => {
    const a = fixture(t), b = fixture(t, "результат", sid, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
    await migrate(a.source, a.out);
    await migrate(b.source, b.out);
    const pair = join(a.root, "пара");
    await assert.rejects(combine(a.out, b.out, pair), /общая установка/);
    await assert.rejects(combine(a.out, a.out, pair), /разные поколения/);
    const bad = new DatabaseSync(b.archive);
    bad.exec("DELETE FROM session_ext");
    bad.close();
    await assert.rejects(combine(a.out, b.out, pair), /изменён файл/);
    assert.equal(existsSync(pair), false);
});

test("Встроенный пример якоря сохраняется дословно, настоящая квитанция блокирует перенос", async t => {
    const tag = '\x3cbili-anchor rid="2"\x3e\x3c/bili-anchor\x3e';
    const example = `test('ответ${tag}', true)`;
    const source = fixture(t, example);
    await migrate(source.source, source.out);
    UnifiedStore.readStandalone(source.archive, store => {
        const tools = store.egressStateView(legacyArchiveId(sid)).filter(row => row.role === "tool");
        assert.equal(tools.length, 1);
        const text = JSON.parse(tools[0].bytes).text;
        assert.equal(text.slice(text.indexOf("\n") + 1), example);
    });
    const receipt = fixture(t, "квитанция\n" + tag + "\n");
    await assert.rejects(migrate(receipt.source, receipt.out), /якорь другого поколения/);
    assert.equal(existsSync(receipt.out), false);
});

test("При конфликте версий нельзя приписать блоку ни одну из них, снимок читается", async t => {
    const { source, out, archive } = fixture(t);
    const db = new DatabaseSync(source);
    db.prepare(`INSERT INTO messages(session_id,seq,msg_id,role,kind,content_hash,retired_at)
        SELECT session_id,15,?,'user','text',content_hash,123 FROM messages WHERE msg_id=?`).run(first, third);
    db.close();
    const report = await migrate(source, out);
    assert.equal(report.ambiguousRefs, 1);
    assert.equal(report.withCoverage, 1);
    UnifiedStore.readStandalone(archive, store => {
        const snap = store.egressBlockView(legacyArchiveId(sid)).get("b1")!;
        assert.deepEqual(snap.coveredRanges, []);
        assert.deepEqual(snap.effectiveMessageIds, []);
        assert.match(snap.full, /первоисточник/);
    });
});

test("Архив из другой миграции нельзя подставить в рабочее поколение", async t => {
    const { source, out, index, archive } = fixture(t);
    await migrate(source, out);
    const db = new DatabaseSync(archive);
    db.exec(`UPDATE kv_store SET value_json='"foreign"' WHERE namespace='legacy-dsh'`);
    db.close();
    UnifiedStore.readStandalone(index, store => {
        assert.throws(() => store.readLegacyArchive(() => "unreachable"), /generation mismatch/);
    });
});

for (const sql of [
    `UPDATE sessions SET tail_json='{"tailSeqs":[1,1]}'`,
    `UPDATE sessions SET tail_json='{"tailSeqs":[99999]}'`,
    `UPDATE blocks SET payload_json=json_set(payload_json,'$.directBlockIds',json_array('b2','b1')) WHERE block_id='b3'`,
    `UPDATE sessions SET namespace='proxy'`,
    `UPDATE session_ext SET value_json='null' WHERE key='mc:enabled'`,
    `DELETE FROM message_media`,
]) test(`Отказ без частичного результата: ${sql}`, async t => {
    const { source, out, root } = fixture(t);
    const db = new DatabaseSync(source);
    db.exec(sql);
    db.close();
    const before = readdirSync(root);
    const bytes = readFileSync(source);
    await assert.rejects(migrate(source, out), /legacy-egress:|Legacy content verification failed|Недостоверная координата в tailSeqs/);
    assert.equal(existsSync(out), false);
    assert.deepEqual(readdirSync(root), before);
    assert.deepEqual(readFileSync(source), bytes);
});

test("Кэш снимков из двух разных БД не смешивает одинаковые идентификаторы и op_seq", () => {
    const stores = [0, 1].map(() => openSqliteDatabase(":memory:", "node:sqlite").db);
    try {
        for (const [i, db] of stores.entries()) {
            migrateSchema(db);
            egressBlockAppend(db, "same", [{ type: "I", blockId: "b1", snapshot: { tier: 1, coveredRanges: [],
                supersedesBlockId: null, active: false, reaped: false, one: null, full: String(i) } }], null, 1);
        }
        for (const [i, db] of stores.entries()) assert.equal(egressBlockView(db, "same").get("b1")?.full, String(i));
    } finally { for (const db of stores) db.close(); }
});

test("Пакетный импорт: вставка в середину и D/U корректно отключают быстрый путь", () => {
    const { db } = openSqliteDatabase(":memory:", "node:sqlite");
    const insert = (rid: number, after: number | null): InsertOp => ({ type: "I", rid, after, msgid: "", typeTag: "text", tokens: 1, bytes: `msg-${rid}` });
    try {
        migrateSchema(db);
        egressAppendTurn(db, sid, [insert(1, null), insert(2, 1), insert(3, 1), insert(4, 3), { type: "D", start: 3, end: 4 },
            { type: "U", rid: 2, bytes: "new" }, insert(5, null)], 2, { baseSeq: 0 });
        for (const rows of [egressStateRead(db, sid), egressConversationAtOpSeq(db, sid, 7)]) {
            assert.deepEqual(rows.map(r => [r.rid, r.bytes]), [[5, "msg-5"], [1, "msg-1"], [2, "new"]]);
        }
        assert.throws(() => egressAppendTurn(db, "other", [insert(1, null), insert(1, 1)], 3, { baseSeq: 0 }), /duplicate/);
        assert.equal(egressStateRead(db, "other").length, 0);
    } finally { db.close(); }
});
