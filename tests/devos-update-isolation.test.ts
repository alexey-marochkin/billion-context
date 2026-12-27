// Проверка изоляции окружения тестов и блокировки self-update для пакета @devos-dsh/billion-context.
import test from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { checkForUpdate, forceInstallVersion, startAutoUpdate, type UpdateOptions } from "../src/update.ts";

// Список клиентских переменных окружения и соответствующих им подкаталогов в preload-test-env.mjs.
const CLIENT_ENV_DIRS: ReadonlyArray<readonly [envKey: string, subdir: string]> = [
    ["DSH_HOME", "dsh"],
    ["PI_CODING_AGENT_DIR", "pi"],
    ["HERMES_HOME", "hermes"],
    ["CODEX_HOME", "codex"],
    ["CODEBUDDY_CONFIG_DIR", "codebuddy"],
    ["KIMI_HOME", "kimi"],
    ["QODER_HOME", "qoder"],
    ["TRAE_HOME", "trae"],
    ["ZCODE_HOME", "zcode"],
    ["GOOSE_CONFIG_DIR", "goose-config"],
    ["GOOSE_DATA_DIR", "goose-data"],
];

// Все переменные окружения, которые переопределяет preload-test-env.mjs.
const ALL_PRELOAD_KEYS = [
    "BILI_SESSIONS_DIR",
    "BILI_CONFIG_FILE",
    "BILI_MESSAGE_TIMESTAMPS",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME",
    ...CLIENT_ENV_DIRS.map(([k]) => k),
];

// Проверяет, что путь расположен внутри временного каталога OS и является песочницей bili-test-*.
function assertInBiliTestRoot(targetPath: string | undefined, expectedSubdir: string, label: string): string {
    assert.ok(targetPath, `${label}: переменная окружения не задана`);
    const resolvedTmp = path.resolve(tmpdir());
    const resolvedTarget = path.resolve(targetPath);
    assert.ok(
        resolvedTarget.startsWith(resolvedTmp + path.sep),
        `${label}: ожидался путь внутри ${resolvedTmp}, получено ${resolvedTarget}`,
    );
    assert.equal(path.basename(resolvedTarget), expectedSubdir, `${label}: неожиданный подкаталог ${resolvedTarget}`);
    assert.ok(path.basename(path.dirname(resolvedTarget)).startsWith("bili-test-"), `${label}: корень должен начинаться с bili-test-`);
    assert.ok(existsSync(resolvedTarget), `${label}: каталог ${resolvedTarget} не создан`);
    return path.dirname(resolvedTarget);
}

test("preload-test-env.mjs безусловно изолирует DSH_HOME и домашние каталоги клиентов во временный bili-test-*", async () => {
    const initialRoots = new Set<string>();
    for (const [envKey, subdir] of CLIENT_ENV_DIRS) {
        initialRoots.add(assertInBiliTestRoot(process.env[envKey], subdir, `preload (${envKey})`));
    }
    assert.equal(initialRoots.size, 1, "все клиентские пути preload должны находиться в одном корне bili-test-*");

    const saved = new Map<string, string | undefined>();
    for (const key of ALL_PRELOAD_KEYS) {
        saved.set(key, process.env[key]);
    }
    let probeRoot: string | undefined;
    try {
        for (const [envKey, subdir] of CLIENT_ENV_DIRS) {
            process.env[envKey] = path.join(tmpdir(), `sentinel-ambient-${subdir}`);
        }
        await import(`./preload-test-env.mjs?probe=${Date.now()}-${Math.random()}`);
        const probeRoots = new Set<string>();
        for (const [envKey, subdir] of CLIENT_ENV_DIRS) {
            const rootDir = assertInBiliTestRoot(process.env[envKey], subdir, `re-import (${envKey})`);
            assert.notEqual(process.env[envKey], path.join(tmpdir(), `sentinel-ambient-${subdir}`));
            probeRoots.add(rootDir);
        }
        assert.equal(probeRoots.size, 1, "повторный импорт должен создать общий корень bili-test-*");
        probeRoot = [...probeRoots][0];
        assert.ok(!initialRoots.has(probeRoot), "должен создаваться новый изолированный корень");
    } finally {
        for (const [key, value] of saved) {
            if (value === undefined) delete process.env[key];
            else process.env[key] = value;
        }
        if (probeRoot && !initialRoots.has(probeRoot)) {
            rmSync(probeRoot, { recursive: true, force: true });
        }
    }
});

test("@devos-dsh/billion-context: checkForUpdate, forceInstallVersion и startAutoUpdate блокируются без сети и не трогают DSH_HOME", async () => {
    const base = path.join(tmpdir(), `bili-devos-guard-${process.pid}-${Date.now()}`);
    const dshHome = path.join(base, "dsh-home");
    const desktopDir = path.join(dshHome, "profiles", "desktop");
    const copyDir = path.join(desktopDir, "node_modules", "billion-context");
    const installDir = path.join(base, "install");
    mkdirSync(copyDir, { recursive: true });
    mkdirSync(installDir, { recursive: true });

    const desktopPkgPath = path.join(desktopDir, "package.json");
    const copyPkgPath = path.join(copyDir, "package.json");
    const desktopPkgContent = JSON.stringify({ name: "dsh-desktop", dependencies: { "@devos-dsh/billion-context": "^0.1.219" } }, null, 2);
    const copyPkgContent = JSON.stringify({ name: "billion-context", version: "0.1.0" }, null, 2);
    writeFileSync(desktopPkgPath, desktopPkgContent, "utf8");
    writeFileSync(copyPkgPath, copyPkgContent, "utf8");
    writeFileSync(path.join(installDir, "package.json"), JSON.stringify({ name: "@devos-dsh/billion-context", version: "0.1.219" }, null, 2), "utf8");

    const prevDshHome = process.env.DSH_HOME;
    const prevFetch = globalThis.fetch;
    let fetchCalls = 0;

    process.env.DSH_HOME = dshHome;
    globalThis.fetch = (async () => {
        fetchCalls += 1;
        throw new Error("Сетевой вызов запрещён для сборки DevOS");
    }) as typeof fetch;

    const opts: UpdateOptions = {
        packageName: "@devos-dsh/billion-context",
        currentVersion: "0.1.219",
        autoUpdate: true,
        installDir,
    };

    try {
        const checkOnlyOutcome = await checkForUpdate(opts, true, true);
        assert.equal(checkOnlyOutcome, undefined);

        const forceCheckOutcome = await checkForUpdate(opts, true, false);
        assert.equal(forceCheckOutcome, undefined);

        const installOutcome = await forceInstallVersion("0.1.220", installDir, opts, "web-panel", "manual-web");
        assert.deepEqual(installOutcome, {
            ok: false,
            error: "Управляйте @devos-dsh/billion-context через менеджер плагинов DSH.",
        });

        const origSetTimeout = globalThis.setTimeout;
        const origSetInterval = globalThis.setInterval;
        let timeoutCalls = 0;
        let intervalCalls = 0;
        globalThis.setTimeout = ((..._args: unknown[]) => {
            timeoutCalls += 1;
            return 0 as unknown as ReturnType<typeof setTimeout>;
        }) as typeof setTimeout;
        globalThis.setInterval = ((..._args: unknown[]) => {
            intervalCalls += 1;
            return 0 as unknown as ReturnType<typeof setInterval>;
        }) as typeof setInterval;
        try {
            startAutoUpdate(opts);
        } finally {
            globalThis.setTimeout = origSetTimeout;
            globalThis.setInterval = origSetInterval;
        }
        assert.equal(timeoutCalls, 0, "startAutoUpdate не должен ставить отложенный таймер для DevOS");
        assert.equal(intervalCalls, 0, "startAutoUpdate не должен запускать периодический интервал для DevOS");
        assert.equal(fetchCalls, 0, "не должно быть ни одного обращения к npm registry");
        assert.equal(readFileSync(desktopPkgPath, "utf8"), desktopPkgContent);
        assert.equal(readFileSync(copyPkgPath, "utf8"), copyPkgContent);
    } finally {
        globalThis.fetch = prevFetch;
        if (prevDshHome === undefined) delete process.env.DSH_HOME;
        else process.env.DSH_HOME = prevDshHome;
        rmSync(base, { recursive: true, force: true });
    }
});

test("dsh-api-probe: проверяет реальные Host и Client API-ручки DSH и публикует отчёт в __DEVOS_API_HEALTH__", async () => {
    const { probeDshHostHandles, probeDshClientHandles } = await import("../src/agent/dsh-api-probe.js");
    const hostOk = probeDshHostHandles({
        tools: { register() {} },
        commands: { register() {} },
        agents: { currentInitiator() {} },
        inject() {},
        effect() {},
    }, "0.1.221");
    assert.equal(hostOk.ok, true);
    assert.deepEqual(hostOk.missing, []);

    const hostBroken = probeDshHostHandles({ tools: {}, commands: { register() {} } }, "0.1.221");
    assert.equal(hostBroken.ok, false);
    assert.deepEqual(hostBroken.missing, ["tools.register", "agents.currentInitiator"]);

    const clientDegraded = probeDshClientHandles(
        { slots: { inject() {}, register() {} }, locale: { register() {}, bind() {} } },
        { events: {} },
    );
    assert.equal(clientDegraded.ok, true);
    assert.ok(clientDegraded.degraded.includes("uiConversation.events.forEvent"));
    const store = (globalThis as Record<string, unknown>).__DEVOS_API_HEALTH__ as Record<string, { host?: unknown; client?: unknown }>;
    assert.ok(store?.["@devos-dsh/billion-context"]?.host);
    assert.ok(store?.["@devos-dsh/billion-context"]?.client);
});
