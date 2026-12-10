const { log } = require("../src/util");

/**
 * Monitor type that evaluates a JSON query against the response of another
 * HTTP monitor (its source) instead of making its own request.
 */
const SHARED_JSON_QUERY_TYPE = "json-query-shared";

/**
 * Monitor types that can act as the source of a shared response.
 * They all fetch through the same HTTP branch of Monitor.beat().
 */
const SHARED_SOURCE_TYPES = ["http", "keyword", "json-query"];

/**
 * Active dependents per source monitor id
 * @type {Map<number, Set<object>>}
 */
const dependents = new Map();

/**
 * Extra time a dependent waits for a source cycle before it reports that
 * the source has gone silent. Exposed on the module so tests can shorten it.
 */
const settings = {
    watchdogGraceMs: 10 * 1000,
};

/**
 * Normalize a monitor id from config or the database
 * @param {unknown} id Monitor id
 * @returns {number|null} Positive integer id, null if invalid
 */
function toSourceId(id) {
    const value = Number(id);
    return Number.isInteger(value) && value > 0 ? value : null;
}

/**
 * Register a running dependent so it receives its source's cycles
 * @param {number} sourceId Source monitor id
 * @param {object} monitor Running dependent monitor; must implement receiveSharedResult()
 * @returns {void}
 */
function register(sourceId, monitor) {
    const id = toSourceId(sourceId);
    if (id === null) {
        return;
    }
    if (!dependents.has(id)) {
        dependents.set(id, new Set());
    }
    dependents.get(id).add(monitor);
}

/**
 * Stop delivering cycles to a dependent
 * @param {number} sourceId Source monitor id
 * @param {object} monitor Dependent monitor
 * @returns {void}
 */
function unregister(sourceId, monitor) {
    const id = toSourceId(sourceId);
    const set = id === null ? undefined : dependents.get(id);
    if (!set) {
        return;
    }
    set.delete(monitor);
    if (set.size === 0) {
        dependents.delete(id);
    }
}

/**
 * Whether a source currently has running dependents
 * @param {number} sourceId Source monitor id
 * @returns {boolean} True if at least one dependent is registered
 */
function hasDependents(sourceId) {
    const id = toSourceId(sourceId);
    return id !== null && dependents.has(id);
}

/**
 * How long a dependent may wait for the next cycle of a source
 * @param {object} source Source monitor (interval, retryInterval and timeout in seconds)
 * @returns {number} Milliseconds
 */
function watchdogMs(source) {
    const interval = Math.max(Number(source?.interval) || 0, Number(source?.retryInterval) || 0, 1);
    const timeout = Math.max(Number(source?.timeout) || 0, 0);
    return Math.round((interval + timeout) * 1000 + settings.watchdogGraceMs);
}

/**
 * Hand one source cycle to every registered dependent.
 * Never throws and never waits for the dependents, so the source's own
 * scheduling is not delayed and one failing dependent cannot affect the others.
 * @param {number} sourceId Source monitor id
 * @param {object} result Cycle result, see Monitor.start()
 * @returns {number} Number of dependents the cycle was handed to
 */
function dispatch(sourceId, result) {
    const id = toSourceId(sourceId);
    const set = id === null ? undefined : dependents.get(id);
    if (!set) {
        return 0;
    }

    let count = 0;
    for (const monitor of [...set]) {
        try {
            monitor.receiveSharedResult(result);
            count++;
        } catch (e) {
            log.error("monitor", `Shared response dispatch to monitor #${monitor.id} failed: ${e.message}`);
        }
    }
    return count;
}

module.exports = {
    SHARED_JSON_QUERY_TYPE,
    SHARED_SOURCE_TYPES,
    settings,
    register,
    unregister,
    hasDependents,
    watchdogMs,
    dispatch,
    toSourceId,
};
