import { createHash, randomUUID } from "node:crypto";
import { createReadStream, lstatSync, mkdtempSync, realpathSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { basename, dirname, join, relative, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { openSqliteDatabase } from "../../src/storage/driver.js";
import { migrateSchema } from "../../src/storage/schema.js";
import { UnifiedStore } from "../../src/storage/store.js";
import { assertSnapshotDestination, assertSnapshotSource, prepareSnapshot } from "./snapshot.js";
import { audit, immutable, readSnapshot, verifyLegacy } from "./audit.js";
import { check, projectSession, type Projection } from "./project.js";

export async function checksum(path: string) {
    const hash = createHash("sha256");
    for await (const chunk of createReadStream(path)) hash.update(chunk);
    return hash.digest("hex");
}

function convert(legacy: string, archive: string, index: string) {
    const plans: Projection[] = [];
    const pair = JSON.stringify(randomUUID());
    const { db } = openSqliteDatabase(archive, "node:sqlite");
    try {
        db.exec("PRAGMA trusted_schema=OFF; PRAGMA journal_mode=DELETE; PRAGMA foreign_keys=ON");
        migrateSchema(db, { legacyTables: false });
        db.prepare("INSERT INTO kv_store VALUES('legacy-dsh','archive-v1',?,?)").run(pair, Date.now());
        db.prepare("ATTACH DATABASE ? AS legacy").run(immutable(legacy));
        const importedAt = Date.now();
        readSnapshot(legacy, source => UnifiedStore.readStandalone(legacy, store => {
            for (const { session_id: sid } of source.prepare("SELECT session_id FROM sessions ORDER BY session_id").iterate()) {
                check(typeof sid === "string" && sid.length > 0, "нет идентификатора сессии");
                plans.push(projectSession(source, store, db, sid, importedAt));
            }
        }));
        check(plans.length > 0, "снимок не содержит сессий");
    } finally {
        db.close();
    }
    // Чистая рабочая БД не знает архивных sid. Даже явный запрос по чужому
    // conversation_id не должен открывать старую ветку через общий API сессий.
    const fresh = openSqliteDatabase(index, "node:sqlite").db;
    try {
        migrateSchema(fresh, { legacyTables: false });
        fresh.prepare("ATTACH DATABASE ? AS legacy").run(immutable(legacy));
        fresh.exec(`INSERT INTO main.kv_store SELECT namespace,key,value_json,updated_at FROM legacy.kv_store WHERE namespace='rollout' AND key='install-id'`);
        // Opt-out принадлежит самому чату DSH, а не поколению сжатия. Его
        // session_ext может существовать и до первого обращения к модели.
        check(!fresh.prepare(`SELECT 1 FROM legacy.session_ext WHERE key='mc:enabled'
            AND value_json NOT IN ('true','false') LIMIT 1`).get(), "повреждена настройка сжатия чата");
        fresh.exec(`INSERT INTO main.session_ext SELECT session_id,key,value_json,updated_at FROM legacy.session_ext WHERE key='mc:enabled'`);
        fresh.prepare("INSERT INTO kv_store VALUES('legacy-dsh','archive-v1',?,?)").run(pair, Date.now());
        check(!fresh.prepare("SELECT 1 FROM sessions LIMIT 1").get(), "новое поколение непустое");
        check(!fresh.prepare(`SELECT session_id,key,value_json,updated_at FROM legacy.session_ext WHERE key='mc:enabled'
            EXCEPT SELECT session_id,key,value_json,updated_at FROM main.session_ext LIMIT 1`).get(), "не перенесены настройки чатов");
    } finally {
        fresh.close();
    }
    UnifiedStore.readStandalone(index, store => check(store.readLegacyArchive(a => a.getKv("legacy-dsh", "archive-v1")) === JSON.parse(pair), "неверная привязка архива"));
    return plans;
}

// Временная папка остаётся в том же закрытом каталоге. Готовый комплект появляется
// только после успешной проверки всех файлов, без замены прежнего результата.
export async function publishSnapshot<T>(destination: string, build: (stage: string) => Promise<T>) {
    check(process.env.BILI_ROLLOUT_EGRESS_PLANE === "1" && process.env.BILI_CONFIG_FILE && process.env.BILI_SESSIONS_DIR,
        "задайте изолированные BILI_CONFIG_FILE, BILI_SESSIONS_DIR и BILI_ROLLOUT_EGRESS_PLANE=1");
    destination = resolve(destination);
    assertSnapshotDestination(destination);
    check(basename(destination).toLowerCase() !== "sessions" && relative(process.env.BILI_SESSIONS_DIR, destination),
        "используйте отдельный каталог результата");
    const stage = mkdtempSync(join(dirname(destination), ".legacy-egress-"));
    const owned = lstatSync(stage, { bigint: true });
    let published = false;
    try {
        const report = await build(stage);
        writeFileSync(join(stage, "report.json"), JSON.stringify(report, null, 2) + "\n", { mode: 0o600, flag: "wx" });
        assertSnapshotDestination(destination);
        renameSync(stage, destination);
        published = true;
        return report;
    } finally {
        if (!published) {
            const current = lstatSync(stage, { bigint: true, throwIfNoEntry: false });
            if (current?.isDirectory() && current.ino === owned.ino && current.dev === owned.dev && !relative(stage, realpathSync.native(stage))) {
                rmSync(stage, { recursive: true, force: true, maxRetries: 3 });
            }
        }
    }
}

// Читаем только зафиксированный автономный снимок, не профиль и не рабочий WAL.
export async function migrate(source: string, destination: string) {
    const started = Date.now();
    source = resolve(source);
    const before = assertSnapshotSource(source);
    return publishSnapshot(destination, async stage => {
        const sourceSha256 = await checksum(source);
        const legacy = join(stage, "legacy.db"), archive = join(stage, "legacy-egress.db"), index = join(stage, "index.db");
        await prepareSnapshot(source, legacy);
        const verified = verifyLegacy(source, legacy);
        const plans = convert(legacy, archive, index);
        audit(archive, legacy, plans);
        const after = assertSnapshotSource(source);
        check(before.dev === after.dev && before.ino === after.ino && before.mtimeNs === after.mtimeNs && before.ctimeNs === after.ctimeNs &&
            sourceSha256 === await checksum(source), "исходный файл изменился");
        const sum = (pick: (p: Projection) => number) => plans.reduce((n, p) => n + pick(p), 0);
        check(sum(p => p.legacy) === verified.rows.messages && sum(p => p.blocks.size) === verified.rows.blocks,
            "не все объекты учтены");
        return {
            format: "legacy-dsh-v1", sourceSha256, indexSha256: await checksum(index), legacySha256: await checksum(legacy),
            archiveSha256: await checksum(archive), archiveBytes: statSync(archive).size,
            indexBytes: statSync(index).size, legacyBytes: statSync(legacy).size, sessions: plans.length, verified,
            snapshotMessages: sum(p => p.messages), retired: sum(p => p.retired),
            outsideSnapshot: sum(p => p.legacy - p.retired - p.messages), originalActive: sum(p => p.originalActive),
            withCoverage: sum(p => p.withCoverage), reconstructed: sum(p => p.reconstructed),
            exactRefs: sum(p => p.exactRefs), ambiguousRefs: sum(p => p.ambiguousRefs), missingRefs: sum(p => p.missingRefs),
            elapsedMs: Date.now() - started, maxRssKiB: process.resourceUsage().maxRSS,
        };
    });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    if (process.argv.length !== 4) {
        process.stderr.write("Использование: node --import tsx scripts/legacy-egress/migrate.ts <снимок.db> <новый каталог>\n");
        process.exitCode = 2;
    } else {
        try {
            const report = await migrate(process.argv[2], process.argv[3]);
            process.stdout.write(JSON.stringify(report, null, 2) + "\n");
        } catch (error) {
            // Не выводим значения из чатов из сообщений SQLite и JSON.parse.
            const msg = error instanceof Error && /^(legacy-egress: |Legacy content verification failed: |[А-ЯЁ])/.test(error.message)
                ? error.message : "Сбой чтения, записи или формата данных";
            process.stderr.write(`Миграция остановлена: ${msg}\n`);
            process.exitCode = 1;
        }
    }
}
