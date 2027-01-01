import { constants, copyFileSync } from "node:fs";
import { basename, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { openSqliteDatabase, type SqliteDatabase } from "../../src/storage/driver.js";
import { migrateSchema } from "../../src/storage/schema.js";
import { checksum, publishSnapshot } from "./migrate.js";
import { check } from "./project.js";
import { assertSnapshotSource } from "./snapshot.js";

// Одинаковая версия v12 встречается у несовместимых схем. Принимаем только
// известный индекс egress без legacy-таблиц, посторонних объектов и nudge.
function schema(db: SqliteDatabase) {
    return JSON.stringify(db.prepare(`SELECT type, name, sql FROM sqlite_schema ORDER BY type, name`).all());
}

// migrateSchema может пересоздать таблицы. Эталон строим только в памяти;
// на диске единственное изменение — добавление nullable-поля, без UPDATE.
function upgradeCopy(path: string) {
    const reference = openSqliteDatabase(":memory:", "node:sqlite").db;
    const alter = "ALTER TABLE egress_flow ADD COLUMN nudge TEXT";
    try {
        migrateSchema(reference, { legacyTables: false });
        const db = openSqliteDatabase(path, "node:sqlite").db;
        try {
            db.exec("PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE");
            return db.transaction(() => {
                check((db.prepare("PRAGMA user_version").get() as { user_version: number }).user_version === 12 &&
                    schema(db) === schema(reference), "нужен исходный индекс egress v12 без nudge версии DevOS 0.1.225–0.1.226");
                reference.exec(alter);
                db.exec(alter);
                check(schema(db) === schema(reference) && !db.prepare("SELECT 1 WHERE total_changes() <> 0").get() &&
                    !db.prepare("SELECT 1 FROM egress_flow WHERE nudge IS NOT NULL LIMIT 1").get(), "изменились данные или структура индекса");
                check((db.prepare("PRAGMA integrity_check(1)").get() as { integrity_check: string }).integrity_check === "ok" &&
                    !db.prepare("PRAGMA foreign_key_check").get(), "нарушена целостность копии");
                return db.prepare(`SELECT (SELECT count(*) FROM sessions) AS sessions,
                    (SELECT count(*) FROM egress_flow) AS operations, (SELECT count(*) FROM egress_state) AS live,
                    (SELECT count(*) FROM egress_block_flow) AS blockOperations, (SELECT count(*) FROM egress_block_state) AS blocks`).get();
            });
        } finally { db.close(); }
    } finally { reference.close(); }
}

// Только автономный снимок. Исходник не открываем через SQLite даже для чтения:
// иначе рядом с ним могли бы появиться WAL и SHM.
export async function prepareNudgeSnapshot(source: string, destination: string) {
    source = resolve(source);
    check(basename(source).toLowerCase() !== "index.db", "нужен отдельный снимок, а не рабочий index.db");
    const before = assertSnapshotSource(source);
    return publishSnapshot(destination, async stage => {
        const index = join(stage, "index.db");
        copyFileSync(source, index, constants.COPYFILE_EXCL);
        const sourceSha256 = await checksum(index);
        check(sourceSha256 === await checksum(source), "копия не совпала с исходным снимком");
        const rows = upgradeCopy(index);
        const indexSha256 = await checksum(index);
        const after = assertSnapshotSource(source);
        check(before.dev === after.dev && before.ino === after.ino && before.size === after.size &&
            before.mtimeNs === after.mtimeNs && before.ctimeNs === after.ctimeNs, "исходный снимок изменился");
        return { format: "egress-nudge-v1", sourceSha256, indexSha256, rows };
    });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    try {
        check(process.argv.length === 4, "использование: node --import tsx scripts/legacy-egress/nudge.ts <снимок.db> <новый каталог>");
        const report = await prepareNudgeSnapshot(process.argv[2], process.argv[3]);
        process.stdout.write(JSON.stringify(report, null, 2) + "\n");
    } catch (error) {
        const reason = error instanceof Error && /^(legacy-egress: |[А-ЯЁ])/.test(error.message)
            ? error.message : "Сбой чтения, записи или формата данных";
        process.stderr.write(`Подготовка копии остановлена: ${reason}\n`);
        process.exitCode = 1;
    }
}
