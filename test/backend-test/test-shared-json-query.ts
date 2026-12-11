process.env.UPTIME_KUMA_HIDE_LOG = ["info_db", "info_server", "info_monitor", "warn_monitor", "debug"].join(",");

import { describe, test, before, after, beforeEach, afterEach } from "node:test";
import assert from "node:assert";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { createRequire } from "node:module";

// @ts-ignore
import TestDB from "../mock-testdb";
import { UptimeKumaServer } from "../../server/uptime-kuma-server";

const require = createRequire(import.meta.url);
const { R } = require("redbean-node");
const Monitor = require("../../server/model/monitor");
const { Notification } = require("../../server/notification");
const { UptimeCalculator } = require("../../server/uptime-calculator");
const SharedResponse = require("../../server/shared-response");
const { Prometheus } = require("../../server/prometheus");
const { UP, DOWN, PENDING, MAINTENANCE } = require("../../src/util");

const DATA_DIR = "./data/test-shared-json-query";
const OWNER = "shared-json-owner";
const OTHER_USER = "shared-json-other";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Poll until fn() returns a truthy value
 * @param fn Polled function
 * @param label Used in the timeout message
 * @param timeout Milliseconds before giving up
 * @returns The truthy value
 */
async function waitFor<T>(fn: () => Promise<T> | T, label: string, timeout = 8000): Promise<T> {
    const deadline = Date.now() + timeout;
    while (Date.now() < deadline) {
        const value = await fn();
        if (value) {
            return value;
        }
        await sleep(20);
    }
    throw new Error(`Timed out waiting for: ${label}`);
}

type FixtureMode = { status: number; body: string; delayMs?: number };

/**
 * Health endpoint that counts requests and answers with the current mode
 */
const fixture = {
    server: null as http.Server | null,
    url: "",
    requests: 0,
    mode: { status: 200, body: "{}" } as FixtureMode,
    onRequest: null as (() => void) | null,
};

/**
 * Webhook receiver that records which monitor each notification was for
 */
const notifications = {
    server: null as http.Server | null,
    url: "",
    hits: [] as { monitorId: number; status: number }[],
};

const io = { to: () => ({ emit: () => {} }), sockets: { adapter: { rooms: new Map() } } };
const running: any[] = [];

/**
 * Set what the health endpoint returns next
 * @param status HTTP status
 * @param body Raw body text
 * @param delayMs Delay before answering
 * @returns {void}
 */
function respondWith(status: number, body: unknown, delayMs = 0) {
    fixture.mode = { status, body: typeof body === "string" ? body : JSON.stringify(body), delayMs };
}

/**
 * Store a monitor row
 * @param fields Column values
 * @returns Monitor bean
 */
async function createMonitor(fields: Record<string, unknown>) {
    const bean = R.dispense("monitor");
    Object.assign(bean, {
        user_id: OWNER,
        active: 1,
        interval: 3600,
        retryInterval: 3600,
        maxretries: 0,
        resendInterval: 0,
        timeout: 2,
        method: "get",
        maxredirects: 10,
        accepted_statuscodes_json: '["200-299"]',
        upsideDown: 0,
        ...fields,
    });
    if (fields.sourceMonitorId !== undefined) {
        delete bean.sourceMonitorId;
        bean.setConfigValue("sourceMonitorId", fields.sourceMonitorId);
    }
    await R.store(bean);
    return bean;
}

/**
 * Source monitor pointing at the fixture. Its interval is long so that only
 * runSourceCycle() triggers a cycle, unless a test sets a short one.
 * @param fields Column overrides
 * @returns Monitor bean
 */
async function createSource(fields: Record<string, unknown> = {}) {
    return createMonitor({
        name: "health",
        type: "json-query",
        url: fixture.url,
        jsonPath: "status",
        jsonPathOperator: "==",
        expectedValue: "ok",
        ...fields,
    });
}

/**
 * Dependent monitor evaluating one component of the shared response
 * @param sourceId Source monitor ID
 * @param jsonPath JSONata expression
 * @param expectedValue Expected value
 * @param fields Column overrides
 * @returns Monitor bean
 */
async function createDependent(
    sourceId: number,
    jsonPath: string,
    expectedValue: string,
    fields: Record<string, unknown> = {}
) {
    const bean = await createMonitor({
        name: `dep ${jsonPath}`,
        type: "json-query-shared",
        jsonPath,
        jsonPathOperator: "==",
        expectedValue,
        sourceMonitorId: sourceId,
        ...fields,
    });
    const link = R.dispense("monitor_notification");
    link.monitor_id = bean.id;
    link.notification_id = notificationId;
    await R.store(link);
    return bean;
}

/**
 * Start a monitor from its stored row, as server.js startMonitor() does
 * @param id Monitor ID
 * @returns Running monitor
 */
async function startMonitor(id: number) {
    const monitor = await R.findOne("monitor", " id = ? ", [id]);
    running.push(monitor);
    await monitor.start(io);
    return monitor;
}

/**
 * Stop a running monitor, as server.js pauseMonitor() does
 * @param monitor Running monitor
 * @returns {Promise<void>}
 */
async function stopMonitor(monitor: any) {
    await monitor.stop();
    const index = running.indexOf(monitor);
    if (index >= 0) {
        running.splice(index, 1);
    }
}

/**
 * Heartbeats of a monitor, oldest first
 * @param id Monitor ID
 * @returns Heartbeat rows
 */
async function beatsOf(id: number) {
    return R.getAll("SELECT * FROM heartbeat WHERE monitor_id = ? ORDER BY id ASC", [id]);
}

/**
 * Wait until a monitor has at least count heartbeats
 * @param id Monitor ID
 * @param count Number of heartbeats
 * @param timeout Milliseconds before giving up
 * @returns Heartbeat rows
 */
async function waitForBeats(id: number, count: number, timeout = 8000) {
    return waitFor(
        async () => {
            const beats = await beatsOf(id);
            return beats.length >= count ? beats : null;
        },
        `${count} heartbeats of monitor #${id}`,
        timeout
    );
}

/**
 * Run exactly one cycle of a source by starting it from its row (its long interval
 * keeps the timer from firing), then wait for each dependent to store its beat.
 * @param sourceId Source monitor ID
 * @param dependentIds Dependents that must record this cycle
 * @returns {Promise<void>}
 */
async function runSourceCycle(sourceId: number, dependentIds: number[] = []) {
    const before = await Promise.all(dependentIds.map(async (id) => (await beatsOf(id)).length));
    const sourceBefore = (await beatsOf(sourceId)).length;
    const source = await startMonitor(sourceId);
    await waitForBeats(sourceId, sourceBefore + 1);
    await stopMonitor(source);
    await Promise.all(dependentIds.map((id, i) => waitForBeats(id, before[i] + 1)));
}

/**
 * Assert that a failure did not leave a stale UP behind
 * @param id Monitor ID
 * @param sinceId Heartbeats with a higher ID were stored after the failure began
 * @returns {Promise<void>}
 */
async function assertNoStaleUp(id: number, sinceId: number) {
    const beats = await beatsOf(id);
    const latest = beats[beats.length - 1];
    assert.notStrictEqual(latest.status, UP, `latest beat of #${id} must not be UP: ${latest.msg}`);
    const upAfter = beats.filter((beat: any) => beat.id > sinceId && beat.status === UP);
    assert.deepStrictEqual(upAfter, [], `no UP beat may be stored for #${id} after the failure`);
}

/**
 * Highest heartbeat ID so far
 * @returns Heartbeat ID
 */
async function lastBeatId() {
    return (await R.getCell("SELECT MAX(id) FROM heartbeat")) ?? 0;
}

let notificationId = 0;

describe("Shared JSON Query monitors", () => {
    before(async () => {
        fs.rmSync(DATA_DIR, { recursive: true, force: true });
        const testDb = new TestDB(DATA_DIR);
        await testDb.create();
        (globalThis as any).sharedJsonTestDb = testDb;
        Notification.init();
        Prometheus.prototype.update = () => {};
        Prometheus.prototype.remove = () => {};

        for (const id of [OWNER, OTHER_USER]) {
            await R.knex("better_auth_user").insert({
                id,
                name: id,
                email: `${id}@noreply.uptime-kuma.internal`,
                emailVerified: 1,
                username: id,
                displayUsername: id,
                createdAt: new Date(),
                updatedAt: new Date(),
            });
        }

        fixture.server = http.createServer((request, response) => {
            fixture.requests++;
            fixture.onRequest?.();
            const { status, body, delayMs } = fixture.mode;
            setTimeout(() => {
                response.writeHead(status, { "Content-Type": "application/json" });
                response.end(body);
            }, delayMs ?? 0);
        });
        await new Promise<void>((resolve) => fixture.server!.listen(0, "127.0.0.1", resolve));
        fixture.url = `http://127.0.0.1:${(fixture.server.address() as AddressInfo).port}/health`;

        notifications.server = http.createServer((request, response) => {
            let raw = "";
            request.on("data", (chunk) => (raw += chunk));
            request.on("end", () => {
                const payload = JSON.parse(raw);
                notifications.hits.push({ monitorId: payload.monitor?.id, status: payload.heartbeat?.status });
                response.end("ok");
            });
        });
        await new Promise<void>((resolve) => notifications.server!.listen(0, "127.0.0.1", resolve));
        notifications.url = `http://127.0.0.1:${(notifications.server.address() as AddressInfo).port}/notify`;

        const notification = R.dispense("notification");
        notification.name = "shared-json-webhook";
        notification.active = 1;
        notification.user_id = OWNER;
        notification.config = JSON.stringify({
            type: "webhook",
            webhookURL: notifications.url,
            webhookContentType: "json",
        });
        await R.store(notification);
        notificationId = notification.id;

        // Important beats refresh the maintenance list through the server instance
        UptimeKumaServer.getInstance();
    });

    after(async () => {
        for (const monitor of [...running]) {
            await stopMonitor(monitor);
        }
        await new Promise((resolve) => fixture.server?.close(resolve));
        await new Promise((resolve) => notifications.server?.close(resolve));
        await (globalThis as any).sharedJsonTestDb.destroy();
    });

    beforeEach(() => {
        fixture.requests = 0;
        fixture.onRequest = null;
        notifications.hits = [];
        SharedResponse.watchdog.graceMs = 10 * 1000;
        SharedResponse.cycleQueue.maxLength = 50;
        respondWith(200, { status: "ok", db: "up", cache: "down", queue: 3 });
    });

    afterEach(async () => {
        for (const monitor of [...running]) {
            await stopMonitor(monitor);
        }
    });

    test("beat() sends one request per scheduled source cycle and each dependent evaluates it independently", async () => {
        SharedResponse.watchdog.graceMs = 5000;
        const source = await createSource({ interval: 1, retryInterval: 1, timeout: 0.8 });
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "up");
        const queue = await createDependent(source.id, "queue", "3");
        for (const dependent of [db, cache, queue]) {
            await startMonitor(dependent.id);
        }

        const runningSource = await startMonitor(source.id);
        await waitForBeats(source.id, 3, 10000);
        await stopMonitor(runningSource);
        const sourceBeats = (await beatsOf(source.id)).length;
        for (const dependent of [db, cache, queue]) {
            await waitForBeats(dependent.id, sourceBeats);
        }

        assert.strictEqual(fixture.requests, sourceBeats, "one request per source cycle, none from dependents");
        for (const dependent of [db, cache, queue]) {
            assert.strictEqual(
                (await beatsOf(dependent.id)).length,
                sourceBeats,
                `one beat per cycle for #${dependent.id}`
            );
        }
        assert.ok((await beatsOf(db.id)).every((beat: any) => beat.status === UP));
        assert.ok((await beatsOf(cache.id)).every((beat: any) => beat.status === DOWN));
        assert.ok((await beatsOf(queue.id)).every((beat: any) => beat.status === UP));
    });

    test("beat() keeps standalone HTTP and JSON Query monitors unchanged when nobody subscribes", async () => {
        const plain = await createMonitor({ name: "plain", type: "http", url: fixture.url });
        const query = await createSource({
            name: "standalone query",
            jsonPath: "queue",
            jsonPathOperator: ">",
            expectedValue: "2",
        });

        await runSourceCycle(plain.id);
        await runSourceCycle(query.id);

        const [plainBeat] = await beatsOf(plain.id);
        const [queryBeat] = await beatsOf(query.id);
        assert.strictEqual(plainBeat.status, UP);
        assert.strictEqual(plainBeat.msg, "200 - OK");
        assert.strictEqual(queryBeat.status, UP);
        assert.strictEqual(queryBeat.msg, "JSON query passes (comparing 3 > 2)");
        assert.strictEqual(fixture.requests, 2);
    });

    test("beat() stores separate history, uptime and notifications for each dependent", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "up");
        await startMonitor(db.id);
        await startMonitor(cache.id);

        await runSourceCycle(source.id, [db.id, cache.id]);
        notifications.hits = [];
        respondWith(200, { status: "ok", db: "down", cache: "down" });
        await runSourceCycle(source.id, [db.id, cache.id]);

        await waitFor(() => notifications.hits.length >= 1, "notification for db");
        await sleep(200);
        assert.deepStrictEqual(
            notifications.hits,
            [{ monitorId: db.id, status: DOWN }],
            "only the dependent whose status changed notifies"
        );
        assert.deepStrictEqual(
            (await beatsOf(db.id)).map((beat: any) => beat.status),
            [UP, DOWN]
        );
        assert.deepStrictEqual(
            (await beatsOf(cache.id)).map((beat: any) => beat.status),
            [DOWN, DOWN]
        );

        const dbUptime = (await UptimeCalculator.getUptimeCalculator(db.id)).get24Hour().uptime;
        const cacheUptime = (await UptimeCalculator.getUptimeCalculator(cache.id)).get24Hour().uptime;
        assert.strictEqual(dbUptime, 0.5);
        assert.strictEqual(cacheUptime, 0);
    });

    test("status page heartbeat API lists each dependent with its own history and uptime", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "up");
        await startMonitor(db.id);
        await startMonitor(cache.id);
        await runSourceCycle(source.id, [db.id, cache.id]);

        const statusPage = R.dispense("status_page");
        statusPage.slug = "shared-json";
        statusPage.title = "Shared JSON";
        statusPage.icon = "/icon.svg";
        statusPage.theme = "light";
        statusPage.published = 1;
        statusPage.search_engine_index = 0;
        statusPage.show_tags = 0;
        await R.store(statusPage);
        const group = R.dispense("group");
        group.name = "Components";
        group.public = 1;
        group.status_page_id = statusPage.id;
        await R.store(group);
        for (const [weight, monitor] of [db, cache].entries()) {
            const entry = R.dispense("monitor_group");
            entry.monitor_id = monitor.id;
            entry.group_id = group.id;
            entry.weight = weight;
            await R.store(entry);
        }

        const { default: statusPageRouter } = await import("../../server/routers/status-page-router.js");
        const app = express();
        app.use(statusPageRouter);
        const server = app.listen(0, "127.0.0.1");
        await new Promise((resolve) => server.once("listening", resolve));
        try {
            const port = (server.address() as AddressInfo).port;
            const response = await fetch(`http://127.0.0.1:${port}/api/status-page/heartbeat/shared-json`);
            const body = await response.json();

            assert.strictEqual(response.status, 200);
            assert.strictEqual(body.heartbeatList[db.id].length, 1);
            assert.strictEqual(body.heartbeatList[db.id][0].status, UP);
            assert.strictEqual(body.heartbeatList[cache.id][0].status, DOWN);
            assert.strictEqual(body.uptimeList[`${db.id}_24`], 1);
            assert.strictEqual(body.uptimeList[`${cache.id}_24`], 0);
        } finally {
            await new Promise((resolve) => server.close(resolve));
        }
    });

    test("beat() evaluates the body of an accepted non-2xx response", async () => {
        const source = await createSource({ accepted_statuscodes_json: '["200-299","503"]' });
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "up");
        await startMonitor(db.id);
        await startMonitor(cache.id);
        respondWith(503, { status: "degraded", db: "up", cache: "down" });

        await runSourceCycle(source.id, [db.id, cache.id]);

        const [dbBeat] = await beatsOf(db.id);
        const [cacheBeat] = await beatsOf(cache.id);
        assert.strictEqual(dbBeat.status, UP);
        assert.strictEqual(cacheBeat.status, DOWN);
        assert.match(cacheBeat.msg, /JSON query does not pass|Error evaluating JSON query/);
        assert.strictEqual(fixture.requests, 1);
    });

    test("beat() marks every dependent DOWN when the source status code is not accepted", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "down");
        await startMonitor(db.id);
        await startMonitor(cache.id);
        await runSourceCycle(source.id, [db.id, cache.id]);
        const failureStart = await lastBeatId();

        respondWith(503, { status: "degraded", db: "up", cache: "down" });
        await runSourceCycle(source.id, [db.id, cache.id]);

        for (const dependent of [db, cache]) {
            const beats = await beatsOf(dependent.id);
            assert.strictEqual(beats.at(-1).status, DOWN);
            assert.strictEqual(beats.at(-1).msg, "Source request failed: Request failed with status code 503");
            await assertNoStaleUp(dependent.id, failureStart);
        }
    });

    test("beat() marks every dependent DOWN in the same cycle when the source request times out", async () => {
        const source = await createSource({ timeout: 0.3 });
        const db = await createDependent(source.id, "db", "up");
        const cache = await createDependent(source.id, "cache", "down");
        await startMonitor(db.id);
        await startMonitor(cache.id);
        await runSourceCycle(source.id, [db.id, cache.id]);
        const failureStart = await lastBeatId();

        respondWith(200, { status: "ok", db: "up", cache: "down" }, 1500);
        await runSourceCycle(source.id, [db.id, cache.id]);

        for (const dependent of [db, cache]) {
            const latest = (await beatsOf(dependent.id)).at(-1);
            assert.strictEqual(latest.status, DOWN);
            assert.match(latest.msg, /^Source request failed: .*timeout/);
            await assertNoStaleUp(dependent.id, failureStart);
        }
        assert.strictEqual(fixture.requests, 2);
    });

    test("beat() marks every dependent DOWN when the shared body is not valid JSON", async () => {
        const source = await createSource({ type: "http" });
        const db = await createDependent(source.id, "db", "up");
        const anything = await createDependent(source.id, "$", "<html>oops</html>", {
            jsonPathOperator: "contains",
            expectedValue: "oops",
        });
        await startMonitor(db.id);
        await startMonitor(anything.id);
        await runSourceCycle(source.id, [db.id, anything.id]);
        const failureStart = await lastBeatId();

        respondWith(200, "<html>oops</html>");
        await runSourceCycle(source.id, [db.id, anything.id]);

        assert.strictEqual((await beatsOf(source.id)).at(-1).status, UP, "the HTTP source itself is still UP");
        for (const dependent of [db, anything]) {
            const latest = (await beatsOf(dependent.id)).at(-1);
            assert.strictEqual(latest.status, DOWN);
            assert.strictEqual(latest.msg, "Shared response is not valid JSON (HTTP 200)");
            await assertNoStaleUp(dependent.id, failureStart);
        }
    });

    test("beat() keeps a JSON string body for a dependent that resumes while the request is in flight", async () => {
        const source = await createSource({ type: "http" });
        const literal = await createDependent(source.id, "$", "ok");
        respondWith(200, '"ok"', 400);
        let requestSeen = false;
        fixture.onRequest = () => (requestSeen = true);

        const runningSource = await startMonitor(source.id);
        await waitFor(() => requestSeen, "source request in flight");
        await startMonitor(literal.id);
        await waitForBeats(source.id, 1);
        await stopMonitor(runningSource);
        const [beat] = await waitForBeats(literal.id, 1);

        assert.strictEqual(beat.status, UP, beat.msg);
        assert.strictEqual(beat.msg, "JSON query passes (comparing ok == ok)");
    });

    test("beat() recovers on the next valid response and sends one recovery notification", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);
        respondWith(200, "not json");
        await runSourceCycle(source.id, [db.id]);
        notifications.hits = [];

        respondWith(200, { status: "ok", db: "up" });
        await runSourceCycle(source.id, [db.id]);

        const beats = await beatsOf(db.id);
        assert.deepStrictEqual(
            beats.map((beat: any) => beat.status),
            [UP, DOWN, UP]
        );
        assert.strictEqual(beats.at(-1).important, 1);
        await waitFor(() => notifications.hits.length >= 1, "recovery notification");
        assert.deepStrictEqual(notifications.hits, [{ monitorId: db.id, status: UP }]);
    });

    test("beat() counts retries in source cycles and notifies once when they run out", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up", { maxretries: 2 });
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);
        notifications.hits = [];

        respondWith(500, "boom");
        for (let i = 0; i < 3; i++) {
            await runSourceCycle(source.id, [db.id]);
        }

        const beats = await beatsOf(db.id);
        assert.deepStrictEqual(
            beats.map((beat: any) => beat.status),
            [UP, PENDING, PENDING, DOWN]
        );
        assert.deepStrictEqual(
            beats.map((beat: any) => beat.retries),
            [0, 1, 2, 3]
        );
        await waitFor(() => notifications.hits.length >= 1, "DOWN notification");
        await sleep(200);
        assert.deepStrictEqual(notifications.hits, [{ monitorId: db.id, status: DOWN }]);
        assert.strictEqual(fixture.requests, 4, "retries add no requests");

        respondWith(200, { status: "ok", db: "up" });
        await runSourceCycle(source.id, [db.id]);
        const latest = (await beatsOf(db.id)).at(-1);
        assert.strictEqual(latest.status, UP);
        assert.strictEqual(latest.retries, 0);
    });

    test("beat() never turns a failed source into UP for an upside-down dependent", async () => {
        const source = await createSource();
        const inverted = await createDependent(source.id, "db", "down", { upsideDown: 1 });
        await startMonitor(inverted.id);
        await runSourceCycle(source.id, [inverted.id]);
        assert.strictEqual((await beatsOf(inverted.id))[0].status, UP, "a failing expression is UP when upside down");
        const failureStart = await lastBeatId();

        respondWith(503, "unavailable");
        await runSourceCycle(source.id, [inverted.id]);
        respondWith(200, "not json");
        await runSourceCycle(source.id, [inverted.id]);

        await assertNoStaleUp(inverted.id, failureStart);
    });

    test("stop() and start() pause a dependent without rows and resume it on the next cycle", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        const runningDb = await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);

        await stopMonitor(runningDb);
        await runSourceCycle(source.id);
        await sleep(200);
        assert.strictEqual((await beatsOf(db.id)).length, 1, "no beats while paused");
        assert.strictEqual(SharedResponse.subscriberCount(source.id), 0);

        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);
        assert.strictEqual((await beatsOf(db.id)).length, 2);
        assert.strictEqual(fixture.requests, 3);
    });

    test("stop() of a replaced instance keeps the instance that replaced it subscribed", async () => {
        const source = await createSource();
        const db = await createDependent(source.id, "db", "up");
        const first = await startMonitor(db.id);
        await startMonitor(db.id);

        await stopMonitor(first);
        await runSourceCycle(source.id, [db.id]);

        assert.strictEqual(SharedResponse.subscriberCount(source.id), 1);
        assert.strictEqual((await beatsOf(db.id)).length, 1);
    });

    test("watchdog marks a dependent DOWN when its source is paused", async () => {
        SharedResponse.watchdog.graceMs = 100;
        const source = await createSource({ interval: 0.2, retryInterval: 0.2, timeout: 0.1 });
        const db = await createDependent(source.id, "db", "up");
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);
        const failureStart = await lastBeatId();

        await R.exec("UPDATE monitor SET active = 0 WHERE id = ?", [source.id]);
        const beats = await waitForBeats(db.id, 2);

        assert.strictEqual(beats[1].status, DOWN);
        assert.strictEqual(beats[1].msg, `Source monitor #${source.id} is paused`);
        await assertNoStaleUp(db.id, failureStart);
    });

    test("watchdog marks a dependent DOWN when its source is deleted", async () => {
        SharedResponse.watchdog.graceMs = 100;
        const source = await createSource({ interval: 0.2, retryInterval: 0.2, timeout: 0.1 });
        const db = await createDependent(source.id, "db", "up");
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);

        await Monitor.deleteMonitor(source.id);
        const beats = await waitForBeats(db.id, 2);

        assert.strictEqual(beats[1].status, DOWN);
        assert.strictEqual(beats[1].msg, "Source monitor not found");
    });

    test("watchdog marks a dependent DOWN when its source changes to an unsupported type", async () => {
        SharedResponse.watchdog.graceMs = 100;
        const source = await createSource({ interval: 0.2, retryInterval: 0.2, timeout: 0.1 });
        const db = await createDependent(source.id, "db", "up");
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);

        await R.exec("UPDATE monitor SET type = 'port' WHERE id = ?", [source.id]);
        const beats = await waitForBeats(db.id, 2);

        assert.strictEqual(beats[1].status, DOWN);
        assert.strictEqual(
            beats[1].msg,
            `Source monitor #${source.id} is not an HTTP(s), keyword or JSON Query monitor`
        );
    });

    test("watchdog marks a dependent DOWN when an active source stops sending cycles", async () => {
        SharedResponse.watchdog.graceMs = 100;
        const source = await createSource({ interval: 0.2, retryInterval: 0.2, timeout: 0.1 });
        const db = await createDependent(source.id, "db", "up", { maxretries: 1 });
        await startMonitor(db.id);
        await runSourceCycle(source.id, [db.id]);

        const beats = await waitForBeats(db.id, 3);

        assert.deepStrictEqual(
            beats.map((beat: any) => beat.status),
            [UP, PENDING, DOWN],
            "watchdog beats use up retries"
        );
        assert.match(beats[2].msg, new RegExp(`^No response from source monitor #${source.id} within \\d+s$`));
    });

    test("watchdog reports MAINTENANCE when the source is under maintenance", async () => {
        SharedResponse.watchdog.graceMs = 100;
        const source = await createSource({ interval: 0.2, retryInterval: 0.2, timeout: 0.1 });
        const db = await createDependent(source.id, "db", "up");
        const original = Monitor.isUnderMaintenance;
        Monitor.isUnderMaintenance = async (id: number) => id === source.id;
        try {
            await startMonitor(db.id);
            const [beat] = await waitForBeats(db.id, 1);
            assert.strictEqual(beat.status, MAINTENANCE);
            assert.strictEqual(beat.msg, `Source monitor #${source.id} is under maintenance`);
        } finally {
            Monitor.isUnderMaintenance = original;
        }
    });

    describe("SharedResponse", () => {
        test("dispatch() hands a cycle to every dependent even if one of them throws", async () => {
            const received: number[] = [];
            const failing = () => {
                throw new Error("broken dependent");
            };
            const working = (cycle: any) => received.push(cycle.statusCode);
            SharedResponse.subscribe(99901, 1, failing);
            SharedResponse.subscribe(99901, 2, working);

            const count = SharedResponse.dispatch(99901, { ok: true, statusCode: 204 });
            await sleep(10);

            assert.strictEqual(count, 2);
            assert.deepStrictEqual(received, [204]);
            SharedResponse.unsubscribe(99901, 1, failing);
            SharedResponse.unsubscribe(99901, 2, working);
            assert.strictEqual(SharedResponse.subscriberCount(99901), 0);
        });

        test("startSharedDependent() evaluates every cycle that arrives during a running beat, in order", async () => {
            const source = await createSource();
            const db = await createDependent(source.id, "db", "up");
            await startMonitor(db.id);
            const timing = { interval: 3600, retryInterval: 3600, timeout: 2 };

            // Three cycles arrive back to back: the second, a brief failure, lands while the first is evaluated
            SharedResponse.dispatch(source.id, {
                ...timing,
                ok: true,
                statusCode: 200,
                rawBody: '{"db":"up"}',
                ping: 1,
            });
            SharedResponse.dispatch(source.id, {
                ...timing,
                ok: false,
                errorKind: "timeout",
                errorMessage: "timeout of 2000ms exceeded",
            });
            SharedResponse.dispatch(source.id, {
                ...timing,
                ok: true,
                statusCode: 200,
                rawBody: '{"db":"up"}',
                ping: 3,
            });
            await waitForBeats(db.id, 3);
            await sleep(300);

            const beats = await beatsOf(db.id);
            assert.deepStrictEqual(
                beats.map((beat: any) => beat.status),
                [UP, DOWN, UP],
                "the brief failure between two successes is kept in history"
            );
            assert.match(beats[1].msg, /timeout of 2000ms exceeded/);
            await waitFor(() => notifications.hits.length >= 2, "DOWN and recovery notifications");
            assert.deepStrictEqual(notifications.hits, [
                { monitorId: db.id, status: DOWN },
                { monitorId: db.id, status: UP },
            ]);
        });

        test("enqueueCycle() keeps waiting cycles in order and drops the oldest only beyond the limit", () => {
            SharedResponse.cycleQueue.maxLength = 2;
            const queue: any[] = [];

            SharedResponse.enqueueCycle(queue, { cycleId: 1 }, "dep");
            SharedResponse.enqueueCycle(queue, { cycleId: 2 }, "dep");
            assert.deepStrictEqual(
                queue.map((cycle) => cycle.cycleId),
                [1, 2]
            );

            SharedResponse.enqueueCycle(queue, { cycleId: 3 }, "dep");
            assert.deepStrictEqual(
                queue.map((cycle) => cycle.cycleId),
                [2, 3]
            );
        });

        test("validateSharedSource() rejects a missing, foreign, non-HTTP or self source", async () => {
            const source = await createSource({ interval: 45 });
            const foreign = await createSource({ user_id: OTHER_USER });
            const port = await createMonitor({ name: "port", type: "port", hostname: "127.0.0.1", port: 1 });
            const self = await createDependent(source.id, "db", "up");

            /**
             * Dependent bean that is not stored
             * @param sourceMonitorId Source monitor ID
             * @param fields Column overrides
             * @returns Monitor bean
             */
            const draft = (sourceMonitorId: unknown, fields: Record<string, unknown> = {}) => {
                const bean = R.dispense("monitor");
                Object.assign(bean, {
                    type: "json-query-shared",
                    user_id: OWNER,
                    jsonPath: "db",
                    jsonPathOperator: "==",
                    expectedValue: "up",
                    interval: 20,
                    ...fields,
                });
                bean.setConfigValue("sourceMonitorId", sourceMonitorId);
                return bean;
            };

            await assert.rejects(SharedResponse.validateSharedSource(draft(null)), /Source monitor is required/);
            await assert.rejects(SharedResponse.validateSharedSource(draft(987654)), /Source monitor not found/);
            await assert.rejects(SharedResponse.validateSharedSource(draft(foreign.id)), /Source monitor not found/);
            await assert.rejects(SharedResponse.validateSharedSource(draft(port.id)), /must be an HTTP/);
            await assert.rejects(
                SharedResponse.validateSharedSource(draft(self.id, { id: self.id })),
                /cannot use itself/
            );
            await assert.rejects(SharedResponse.validateSharedSource(draft(self.id)), /must be an HTTP/, "no chains");
            await assert.rejects(
                SharedResponse.validateSharedSource(draft(source.id, { jsonPath: "" })),
                /Json Query Expression is required/
            );

            const valid = draft(source.id);
            await SharedResponse.validateSharedSource(valid);
            assert.strictEqual(valid.interval, 45, "the interval follows the source");
        });
    });
});
