// Автономная проверка реальных API-ручек DSH (Host и Client) вместо жёсткой блокировки по номеру версии.
// Публикует живой отчёт совместимости в globalThis.__DEVOS_API_HEALTH__ и позволяет мягко деградировать
// при изменении второстепенных сервисов без обрушения запуска DSH.

export interface ApiHandleCheck {
    id: string;
    kind: "critical" | "optional";
    ok: boolean;
}

export interface ApiPlaneReport {
    version?: string;
    ok: boolean;
    handles: ApiHandleCheck[];
    missing: string[];
    degraded: string[];
    checkedAt: number;
}

const DEVOS_API_HEALTH_KEY = "__DEVOS_API_HEALTH__";

// Публикует результат самопроверки Host- или Client-половины плагина в глобальный реестр процесса/окна.
export function publishBiliApiHealth(packageName: string, plane: "host" | "client", report: Omit<ApiPlaneReport, "checkedAt">): ApiPlaneReport {
    const g = globalThis as Record<string, unknown>;
    const store = (g[DEVOS_API_HEALTH_KEY] as Record<string, Record<string, unknown>> | undefined) ?? (g[DEVOS_API_HEALTH_KEY] = Object.create(null));
    const full: ApiPlaneReport = { ...report, checkedAt: Date.now() };
    const keys = packageName === "@devos-dsh/billion-context" ? [packageName] : [packageName, "@devos-dsh/billion-context"];
    for (const key of keys) {
        store[key] = { ...(store[key] ?? {}), [plane]: full };
    }
    return full;
}

// Проверяет доступность критических и опциональных Host API-ручек DSH перед активацией bili-native.
export function probeDshHostHandles(ctx: unknown, version?: string, packageName = "@devos-dsh/billion-context"): ApiPlaneReport {
    const c = (ctx && typeof ctx === "object" ? ctx : {}) as Record<string, unknown>;
    const tools = c.tools as { register?: unknown } | undefined;
    const commands = c.commands as { register?: unknown } | undefined;
    const agents = c.agents as { currentInitiator?: unknown } | undefined;

    const handles: ApiHandleCheck[] = [
        { id: "tools.register", kind: "critical", ok: typeof tools?.register === "function" },
        { id: "commands.register", kind: "critical", ok: typeof commands?.register === "function" },
        { id: "agents.currentInitiator", kind: "critical", ok: typeof agents?.currentInitiator === "function" },
        { id: "ctx.inject", kind: "optional", ok: typeof c.inject === "function" },
        { id: "ctx.effect", kind: "optional", ok: typeof c.effect === "function" },
    ];
    const missing = handles.filter((h) => !h.ok && h.kind === "critical").map((h) => h.id);
    const degraded = handles.filter((h) => !h.ok && h.kind === "optional").map((h) => h.id);
    return publishBiliApiHealth(packageName, "host", {
        version,
        ok: missing.length === 0,
        handles,
        missing,
        degraded,
    });
}

// Проверяет доступность Client API-ручек DSH (слоты, локализация и экранная проекция uiConversation.events).
export function probeDshClientHandles(
    ctx: unknown,
    uiConversation?: unknown,
    packageName = "@devos-dsh/billion-context",
): ApiPlaneReport {
    const c = (ctx && typeof ctx === "object" ? ctx : {}) as Record<string, unknown>;
    const slots = c.slots as { inject?: unknown; register?: unknown } | undefined;
    const locale = c.locale as { register?: unknown; bind?: unknown } | undefined;
    const events = (uiConversation && typeof uiConversation === "object"
        ? (uiConversation as { events?: Record<string, unknown> }).events
        : undefined);

    const handles: ApiHandleCheck[] = [
        { id: "slots.inject", kind: "critical", ok: typeof slots?.inject === "function" },
        { id: "slots.register", kind: "critical", ok: typeof slots?.register === "function" },
        { id: "locale.register", kind: "critical", ok: typeof locale?.register === "function" },
        { id: "locale.bind", kind: "critical", ok: typeof locale?.bind === "function" },
    ];
    if (uiConversation !== undefined) {
        handles.push(
            { id: "uiConversation.events.forEvent", kind: "optional", ok: typeof events?.forEvent === "function" },
            { id: "uiConversation.events.entries", kind: "optional", ok: typeof events?.entries === "function" },
            { id: "uiConversation.events.fallbackEntry", kind: "optional", ok: typeof events?.fallbackEntry === "function" },
            { id: "uiConversation.events.refresh", kind: "optional", ok: typeof events?.refresh === "function" },
        );
    }
    const missing = handles.filter((h) => !h.ok && h.kind === "critical").map((h) => h.id);
    const degraded = handles.filter((h) => !h.ok && h.kind === "optional").map((h) => h.id);
    return publishBiliApiHealth(packageName, "client", {
        ok: missing.length === 0,
        handles,
        missing,
        degraded,
    });
}
