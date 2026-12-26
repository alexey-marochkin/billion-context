import { constants, copyFileSync, lstatSync, readFileSync, realpathSync } from "node:fs";
import { join, relative, resolve } from "node:path";
import { openSqliteDatabase } from "../../src/storage/driver.js";
import { UnifiedStore } from "../../src/storage/store.js";
import { immutable } from "./audit.js";
import { checksum, type migrate, publishSnapshot } from "./migrate.js";
import { check } from "./project.js";
import { assertSnapshotSource } from "./snapshot.js";

// Оба канала поступают от одной установки. Сверяем именно скопированные байты,
// чтобы подмена исходника между проверкой и копированием не прошла незаметно.
async function copyArchive(dir: string, stage: string, recent: boolean) {
    dir = resolve(dir);
    const file = join(dir, "report.json");
    const meta = lstatSync(file);
    check(meta.isFile() && meta.nlink === 1 && meta.size < 65536 && !relative(file, realpathSync.native(file)), "недопустимый отчёт");
    const report: Awaited<ReturnType<typeof migrate>> = JSON.parse(readFileSync(file, "utf8"));
    check(report.format === "legacy-dsh-v1", "ожидается одиночный архив DSH");
    for (const [source, target, hash] of [
        ["index.db", recent ? "recent-index.db" : "index.db", report.indexSha256],
        ["legacy.db", recent ? "recent.db" : "legacy.db", report.legacySha256],
        ["legacy-egress.db", recent ? "recent-egress.db" : "legacy-egress.db", report.archiveSha256],
    ]) {
        const src = join(dir, source), dst = join(stage, target);
        assertSnapshotSource(src);
        copyFileSync(src, dst, constants.COPYFILE_EXCL);
        check(await checksum(dst) === hash, "изменён файл проверенного комплекта");
    }
    return report;
}

// Никакой склейки журналов по совпавшим sid, номерам bN или последовательностям.
// Новый рабочий индекс хранит только указатели поколений и явные настройки чатов.
export async function combine(primary: string, recent: string, destination: string) {
    return publishSnapshot(destination, async stage => {
        const first = await copyArchive(primary, stage, false);
        const second = await copyArchive(recent, stage, true);
        const index = join(stage, "index.db");
        const db = openSqliteDatabase(index, "node:sqlite").db;
        try {
            db.exec("PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE");
            db.prepare("ATTACH DATABASE ? AS recent").run(immutable(join(stage, "recent-index.db")));
            db.transaction(() => {
                for (const schema of ["main", "recent"]) {
                    for (const table of ["sessions", "egress_flow", "egress_state", "egress_block_flow", "egress_block_state", "egress_usage"]) {
                        check(!db.prepare(`SELECT 1 FROM ${schema}.${table} LIMIT 1`).get(), "нужны два неиспользованных комплекта");
                    }
                    check(!db.prepare(`SELECT 1 FROM ${schema}.session_ext WHERE key<>'mc:enabled' OR value_json NOT IN ('true','false') LIMIT 1`).get(),
                        "неизвестные настройки в рабочем индексе");
                }
                const install = db.prepare(`SELECT json_extract(a.value_json,'$.id') AS id
                    FROM main.kv_store a JOIN recent.kv_store b USING(namespace,key)
                    WHERE a.namespace='rollout' AND a.key='install-id' AND a.value_json=b.value_json`).get() as { id: unknown } | undefined;
                check(typeof install?.id === "string" && /^[0-9a-f-]{8,}$/i.test(install.id), "не подтверждена общая установка");
                check(db.prepare(`SELECT 1 FROM main.kv_store a JOIN recent.kv_store b USING(namespace,key)
                    WHERE a.namespace='legacy-dsh' AND a.key='archive-v1' AND a.value_json<>b.value_json`).get(), "ожидаются разные поколения");
                db.exec(`INSERT INTO main.kv_store SELECT namespace,'recent-v1',value_json,updated_at FROM recent.kv_store
                    WHERE namespace='legacy-dsh' AND key='archive-v1'`);
                check(!db.prepare(`SELECT 1 FROM main.session_ext a JOIN recent.session_ext b USING(session_id,key)
                    WHERE a.updated_at=b.updated_at AND a.value_json<>b.value_json LIMIT 1`).get(), "конфликт настройки чата");
                db.exec(`INSERT INTO main.session_ext SELECT * FROM recent.session_ext WHERE key='mc:enabled'
                    ON CONFLICT(session_id,key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at
                    WHERE excluded.updated_at>session_ext.updated_at`);
            });
        } finally { db.close(); }
        UnifiedStore.readStandalone(index, store => {
            for (const recent of [false, true]) check(store.readLegacyArchive(() => true, recent), "нет привязки архива");
        });
        return { format: "legacy-dsh-pair-v1", indexSha256: await checksum(index), primary: first, recent: second };
    });
}
