import {
    closeSync, constants, fstatSync, lstatSync, openSync, readSync, realpathSync,
    unlinkSync, writeFileSync, type BigIntStats,
} from "node:fs";
import { basename, dirname, parse, relative, resolve, sep } from "node:path";
import { openSqliteDatabase, type SqliteDatabase } from "../../src/storage/driver.js";
import { migrateSchema, STORAGE_SCHEMA_VERSION } from "../../src/storage/schema.js";

const sidecars = ["-wal", "-shm", "-journal", ".lock", ".chk"];
const legacy = [
    "sessions", "session_ext", "kv_store", "l1_world", "orphan_blocks", "state_fields",
    "content", "messages", "blocks", "dead_refs", "refs", "checkpoints", "conversations", "message_media",
];
const egress = ["egress_state", "egress_flow", "egress_block_state", "egress_block_flow"];

function stat(path: string) {
    return lstatSync(path, { bigint: true, throwIfNoEntry: false });
}

function checkPath(path: string, source: boolean): void {
    const root = parse(path).root;
    const parts = path.slice(root.length).toLowerCase().split(sep);
    if (process.platform === "win32" && (root.startsWith("\\\\") || parts.some(part =>
        /[. ]$|:/.test(part) || /^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\.|$)/.test(part)))) {
        throw new Error("Требуется обычный локальный путь без псевдонимов Windows");
    }
    if (parts.some((part, i) => part === ".dsh" && !(source && parts[i + 1] === "backups")) ||
        (parts.at(-1) === "index.db" && (parts.at(-2) === "sessions" ||
            (process.env.BILI_SESSIONS_DIR && !relative(process.env.BILI_SESSIONS_DIR, dirname(path)))))) {
        throw new Error("Рабочая БД и профиль запрещены; укажите автономный снимок");
    }
    if (sidecars.some(suffix => basename(path).toLowerCase().endsWith(suffix))) {
        throw new Error("Нельзя использовать путь служебного файла БД");
    }
    const dir = dirname(path);
    if (relative(dir, realpathSync.native(dir)) || !stat(dir)?.isDirectory()) {
        throw new Error("Ссылка или подмена каталога БД");
    }
}

function checkSidecars(path: string, source: boolean): void {
    for (const suffix of sidecars) {
        const info = stat(path + suffix);
        if (!info) continue;
        if (source && info.isFile() && info.nlink === 1n &&
            (suffix === "-shm" || suffix === ".chk" || (suffix === "-wal" && info.size === 0n))) continue;
        throw new Error(`Недопустимый служебный файл БД: ${suffix}`);
    }
}

export function assertSnapshotDestination(path: string): void {
    path = resolve(path);
    checkPath(path, false);
    if (stat(path)) throw new Error("Путь назначения уже существует");
    checkSidecars(path, false);
}

export function assertSnapshotSource(path: string): BigIntStats {
    path = resolve(path);
    checkPath(path, true);
    const initial = stat(path);
    if (!initial?.isFile() || initial.nlink !== 1n || initial.size < 100n || relative(path, realpathSync.native(path))) {
        throw new Error("Нужен обычный файл снимка SQLite без ссылок");
    }
    checkSidecars(path, true);
    return initial;
}

function sameFile(expected: BigIntStats, actual: BigIntStats | undefined): boolean {
    return !!actual?.isFile() && actual.nlink === 1n && expected.dev === actual.dev && expected.ino === actual.ino;
}

function checkSource(path: string, initial: BigIntStats): void {
    const current = assertSnapshotSource(path);
    if (!sameFile(initial, current) || initial.size !== current.size ||
        initial.mtimeNs !== current.mtimeNs || initial.ctimeNs !== current.ctimeNs) {
        throw new Error("Снимок источника изменён или подменён");
    }
}

function checkCopy(path: string, expected: BigIntStats): void {
    checkPath(path, false);
    if (!sameFile(expected, stat(path))) throw new Error("Подмена файла назначения");
    checkSidecars(path, false);
}

function checkLegacy(db: SqliteDatabase): number {
    const version = db.prepare("PRAGMA user_version").get() as { user_version: number };
    if (version.user_version !== STORAGE_SCHEMA_VERSION) throw new Error("Неподдерживаемая версия схемы legacy");
    if (db.prepare("SELECT 1 FROM sqlite_schema WHERE type IN ('trigger','view')").get() ||
        db.prepare("SELECT 1 FROM pragma_table_list WHERE type IN ('virtual','shadow')").get()) {
        throw new Error("Недопустимые объекты схемы SQLite");
    }
    const check = db.prepare("PRAGMA quick_check(1)").get() as { quick_check: string };
    if (check.quick_check !== "ok") throw new Error("Снимок не прошёл quick_check");
    const names = db.prepare("SELECT name FROM sqlite_schema WHERE type='table'").all() as { name: string }[];
    const tables = new Set(names.map(row => row.name));
    if (!legacy.every(name => tables.has(name))) throw new Error("Неполная схема legacy");
    const group = [...egress, "egress_usage"];
    if (names.some(({ name }) => /^egress_/i.test(name) && ![...group, "egress_debug"].includes(name)) ||
        (group.some(name => tables.has(name)) && !group.every(name => tables.has(name)))) {
        throw new Error("Неполная схема egress");
    }
    for (const name of [...egress, "egress_debug"]) {
        if (tables.has(name) && db.prepare(`SELECT 1 FROM ${name} LIMIT 1`).get()) {
            throw new Error(`Уже есть данные egress: ${name}`);
        }
    }
    const hasBase = db.prepare("SELECT 1 FROM pragma_table_info('sessions') WHERE name='egress_base_rid'").get();
    if (db.prepare(`SELECT 1 FROM sessions WHERE fork_egress_watermark IS NOT NULL
        ${hasBase ? "OR egress_base_rid IS NOT NULL" : ""}
        OR json_extract(metadata_json,'$.egressAuthority') IS NOT NULL
        OR json_extract(metadata_json,'$.egressFlowUnreadable') IS NOT NULL LIMIT 1`).get()) {
        throw new Error("В sessions обнаружены признаки egress");
    }
    return tables.has("egress_usage") ? usageCount(db) : 0;
}

function usageCount(db: SqliteDatabase): number {
    return (db.prepare("SELECT count(*) AS n FROM egress_usage").get() as { n: number }).n;
}

// Одна версия v12 встречается с разными наборами колонок. Допускаем старые
// дополнительные поля, но не потерю обязательных колонок или ключей текущего DDL.
function checkCurrentSchema(db: SqliteDatabase): void {
    const { db: reference } = openSqliteDatabase(":memory:", "node:sqlite");
    try {
        migrateSchema(reference, { legacyTables: true });
        const sql = `SELECT m.name AS tbl, p.name, p.type, p.pk
            FROM sqlite_schema m, pragma_table_info(m.name) p
            WHERE m.type='table' AND m.name NOT GLOB 'sqlite_*'`;
        const actual = new Set(db.prepare(sql).all().map(row => JSON.stringify(row)));
        if (reference.prepare(sql).all().some(row => !actual.has(JSON.stringify(row)))) {
            throw new Error("Столбцы или ключи снимка не соответствуют текущей схеме");
        }
    } finally {
        reference.close();
    }
}

function upgradeCopy(path: string): void {
    const { db } = openSqliteDatabase(path, "node:sqlite");
    try {
        db.exec("PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE");
        db.transaction(() => {
            const usage = checkLegacy(db);
            migrateSchema(db, { legacyTables: true });
            checkCurrentSchema(db);
            // Согласованная схема v12 требует только DDL, без переписывания записей.
            if (usageCount(db) !== usage || db.prepare("SELECT 1 WHERE total_changes() <> 0").get()) {
                throw new Error("При подготовке схемы изменились данные legacy или egress_usage");
            }
        });
    } finally {
        db.close();
    }
}

// SQLite получает только новую копию в закрытом каталоге вызывающей стороны.
// Даже открытие исходной БД в readOnly может создать рядом с ней WAL и SHM.
export async function prepareSnapshot(source: string, destination: string): Promise<void> {
    source = resolve(source);
    destination = resolve(destination);
    const initial = assertSnapshotSource(source);
    assertSnapshotDestination(destination);
    const input = openSync(source, constants.O_RDONLY | constants.O_NOFOLLOW);
    let created: BigIntStats | undefined;
    try {
        if (!sameFile(initial, fstatSync(input, { bigint: true }))) throw new Error("Подмена снимка источника");
        const output = openSync(destination, "wx", 0o600);
        try {
            created = fstatSync(output, { bigint: true });
            const buffer = Buffer.allocUnsafe(1024 * 1024);
            let size = 0n;
            while (size < initial.size) {
                const n = readSync(input, buffer);
                if (!n) throw new Error("Неполный снимок источника");
                writeFileSync(output, buffer.subarray(0, n));
                size += BigInt(n);
            }
            if (size !== initial.size) throw new Error("Размер снимка изменился при копировании");
        } finally {
            closeSync(output);
        }
        checkSource(source, initial);
        checkCopy(destination, created);
        upgradeCopy(destination);
        checkCopy(destination, created);
        checkSource(source, initial);
    } catch (error) {
        if (created && sameFile(created, stat(destination))) unlinkSync(destination);
        throw error;
    } finally {
        closeSync(input);
    }
}
