import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { createInitialState } from "acp-kernel";
import { rebuildEgressKstateOverlay } from "../../src/storage/egress-block.js";
import { UnifiedStore, sha256Hex } from "../../src/storage/store.js";
import { check, type Projection } from "./project.js";
import { verifyContent } from "./verify-content.js";

export function immutable(path: string) {
    return `${pathToFileURL(path).href}?mode=ro&immutable=1`;
}

export function readSnapshot<T>(path: string, fn: (db: DatabaseSync) => T): T {
    const db = new DatabaseSync(immutable(path), { readOnly: true });
    try {
        db.exec("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON");
        return fn(db);
    } finally {
        db.close();
    }
}

function integrity(db: DatabaseSync) {
    check(db.prepare("PRAGMA integrity_check(1)").get()?.integrity_check === "ok", "ошибка integrity_check");
    check(!db.prepare("PRAGMA foreign_key_check").get(), "нарушена внешняя ссылка");
}

// В sessions штатный DDL добавляет пустой egress_base_rid. Сверяем все исходные
// столбцы, включая оставшиеся в отдельных сборках v12 поля, не только ID сессий.
export function verifyLegacy(source: string, upgraded: string) {
    return readSnapshot(source, old => readSnapshot(upgraded, copy => {
        integrity(copy);
        copy.prepare("ATTACH DATABASE ? AS original").run(immutable(source));
        for (const table of ["sessions", "l1_world", "kv_store", "conversations", "ccr_entries"]) {
            const names = old.prepare(`SELECT name FROM pragma_table_info('${table}')`).all();
            if (!names.length && table === "ccr_entries") continue;
            check(names.length, "отсутствует исходная таблица");
            const cols = names.map(({ name }) => {
                check(typeof name === "string" && /^\w+$/.test(name), "некорректное имя поля");
                return `"${name}"`;
            }).join(",");
            const before = `SELECT ${cols} FROM original.${table}`, after = `SELECT ${cols} FROM main.${table}`;
            check(!copy.prepare(`${before} EXCEPT ${after} LIMIT 1`).get() && !copy.prepare(`${after} EXCEPT ${before} LIMIT 1`).get(),
                `отличаются данные ${table}`);
        }
        for (const table of ["messages", "blocks", "refs", "state_fields", "egress_usage"]) {
            check(!copy.prepare(`SELECT 1 FROM ${table} a WHERE NOT EXISTS
                (SELECT 1 FROM sessions s WHERE s.session_id=a.session_id) LIMIT 1`).get(), `потеряна сессия ${table}`);
        }
        check(!copy.prepare(`SELECT 1 FROM sessions s WHERE s.parent_session_id IS NOT NULL AND NOT EXISTS
            (SELECT 1 FROM sessions p WHERE p.session_id=s.parent_session_id) LIMIT 1`).get(), "потерян родитель сессии");
        return verifyContent(old, copy);
    }));
}

// Повторное открытие: читаем через обычные методы egress, отдельно воспроизводим
// журнал вставок и сверяем байты с вычисленными до записи контрольными суммами.
function verifyProjection(store: UnifiedStore, plan: Projection) {
    const { id, sid, digest, messages, blocks } = plan;
    check(!store.getSessionRow(sid) && store.getSessionRow(id)?.namespace === "legacy-dsh" &&
        store.getSessionExt(id, "legacy:source:v1") === sid && store.getEgressBaseRid(id) === null, "нарушена изоляция поколений");
    check(sha256Hex(JSON.stringify(store.getSessionExt(id, "legacy:map:v1"))) === plan.mappingDigest, "неверная карта номеров");
    const live = store.egressStateView(id);
    const replay = store.egressConversationAtOpSeq(id, messages);
    check(live.length === messages && replay.length === messages && store.egressStateMaxSeq(id) === messages,
        "несовпадение длины журнала");
    const hash = createHash("sha256");
    for (let i = 0; i < messages; i++) {
        const row = live[i], op = replay[i];
        check(row.rid === i + 1 && row.opSeq === row.rid && row.msgid === "" && row.rid === op.rid && row.bytes === op.bytes &&
            row.type === op.type && row.role === op.role && row.ts === op.ts && row.tokens === op.tokens &&
            row.direction === "req" && row.direction === op.direction, "отличается replay сообщений");
        hash.update(row.bytes).update("\0");
    }
    check(hash.digest("hex") === digest, "отличаются данные сообщения");
    const saved = store.egressBlockView(id);
    check(saved.size === blocks.size, "отличается число блоков");
    const state = Object.assign(createInitialState(), rebuildEgressKstateOverlay(saved, live));
    check(state.blocks.length === blocks.size && state.blocks.every(b => !b.active), "архивные блоки стали активными");
    for (const [bid, snap] of saved) {
        check(sha256Hex(JSON.stringify(snap)) === blocks.get(bid), "изменился снимок блока");
    }
    for (let n = 1; n <= messages; n++) {
        check(state.messageRefs.byRef[`m${String(n).padStart(5, "0")}`] === `r${n}`, "коллизия rid после перезапуска");
    }
}

export function audit(index: string, legacy: string, plans: Projection[]) {
    readSnapshot(index, db => {
        integrity(db);
        db.prepare("ATTACH DATABASE ? AS legacy").run(immutable(legacy));
        check(db.prepare("SELECT COUNT(*) n FROM main.sessions").get()?.n === plans.length &&
            db.prepare("SELECT COUNT(*) n FROM legacy.sessions").get()?.n === plans.length, "отличается число сессий");
        check(!db.prepare(`SELECT 1 FROM egress_block_state b LEFT JOIN egress_block_flow f
            ON f.session_id=b.session_id AND f.op_seq=b.op_seq WHERE f.op_seq IS NULL OR b.pos+1<>b.op_seq
            OR f.block_id<>b.block_id OR f.row_type<>'I' OR f.payload<>b.payload OR f.flow_op_seq<>b.flow_op_seq
            OR b.flow_op_seq<>(SELECT COALESCE(MAX(op_seq),0) FROM egress_flow WHERE session_id=b.session_id) LIMIT 1`).get(),
            "нет парной операции блока");
        const counts = db.prepare(`SELECT (SELECT COUNT(*) FROM main.egress_usage) AS events,
            (SELECT COUNT(*) FROM legacy.egress_usage) AS oldEvents, (SELECT COUNT(*) FROM main.egress_block_flow) AS blocks,
            (SELECT COUNT(*) FROM legacy.blocks) AS oldBlocks, (SELECT COUNT(*) FROM main.egress_flow) AS messages`).get()!;
        check(counts.events === counts.oldEvents && counts.blocks === counts.oldBlocks &&
            counts.messages === plans.reduce((n, p) => n + p.messages, 0), "не совпали счётчики операций");
        check(!db.prepare(`SELECT 1 FROM main.egress_usage e LEFT JOIN main.session_ext x
            ON x.session_id=e.session_id AND x.key='legacy:source:v1' LEFT JOIN legacy.egress_usage l
            ON l.session_id=json_extract(x.value_json,'$') AND l.op_seq=e.op_seq
            WHERE l.op_seq IS NULL OR e.at<>l.at OR e.payload<>l.payload OR e.row_type<>l.row_type OR e.created_at<>l.created_at LIMIT 1`).get(),
            "изменились события расхода");
    });
    UnifiedStore.readStandalone(index, store => {
        for (const plan of plans) verifyProjection(store, plan);
    });
}
