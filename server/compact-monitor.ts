export interface CompactPreloadData {
    paths: Map<number, string[]>;
    activeStatus: Map<number, boolean>;
    childrenIDs: Map<number, number[]>;
    tags: Map<number, unknown[]>;
}

export interface CompactMonitor {
    id: number;
    name: string;
    type: string;
    active: boolean | undefined;
    parent: number | null;
    childrenIDs: number[];
    tags: unknown[];
    path: string[];
    pathName: string;
    interval: number;
    weight: number | null;
    // Only for "json-query-shared" monitors: the monitor whose response they read
    sourceMonitorId?: number | null;
}

/**
 * Source monitor id of a "json-query-shared" monitor
 * @param config Raw config JSON of the monitor
 * @returns Positive integer id, null if missing or invalid
 */
function getSourceMonitorId(config: string | null | undefined): number | null {
    try {
        const id = Number(JSON.parse(config || "{}")?.sourceMonitorId);
        return Number.isInteger(id) && id > 0 ? id : null;
    } catch {
        return null;
    }
}

/**
 * Fields the dashboard needs for one monitor. toJSON() builds ~60 fields per
 * monitor, which costs over a second for thousands of monitors at login.
 * @param monitor Monitor bean
 * @param preloadData Data prepared for the whole list
 * @returns Slim monitor payload
 */
export function toCompactMonitor(
    monitor: {
        id: number;
        name: string;
        type: string;
        parent?: number | null;
        interval: number;
        weight?: number | null;
        config?: string | null;
    },
    preloadData: CompactPreloadData
): CompactMonitor {
    const path = preloadData.paths.get(monitor.id) || [];

    const compact: CompactMonitor = {
        id: monitor.id,
        name: monitor.name,
        type: monitor.type,
        active: preloadData.activeStatus.get(monitor.id),
        parent: monitor.parent ?? null,
        childrenIDs: preloadData.childrenIDs.get(monitor.id) || [],
        tags: preloadData.tags.get(monitor.id) || [],
        path,
        pathName: path.join(" / "),
        interval: monitor.interval,
        weight: monitor.weight ?? null,
    };

    // Lets a source's page count the monitors that depend on it
    if (monitor.type === "json-query-shared") {
        compact.sourceMonitorId = getSourceMonitorId(monitor.config);
    }

    return compact;
}
