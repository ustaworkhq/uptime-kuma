process.env.UPTIME_KUMA_HIDE_LOG = ["info_db", "info_server", "info_monitor", "warn_monitor", "debug"].join(",");

import { describe, test, before, after } from "node:test";
import assert from "node:assert";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { createRequire } from "node:module";

// @ts-ignore
import TestDB from "../mock-testdb";

const require = createRequire(import.meta.url);
const { R } = require("redbean-node");
const Monitor = require("../../server/model/monitor");
const SharedResponse = require("../../server/shared-response");
const { Notification } = require("../../server/notification");
const { Prometheus } = require("../../server/prometheus");
const { Settings } = require("../../server/settings");
const { UptimeCalculator } = require("../../server/uptime-calculator");
const { UP, DOWN, PENDING } = require("../../src/util");

const DB_DIR = "./data/test-shared-json-query";
const testDb = new TestDB(DB_DIR);

type Mode =
    | "partial"
    | "ok"
    | "503-json"
    | "500-json"
    | "slow"
    | "invalid"
    | "plain-ok"
    | "json-string"
    | "json-numeric-string";

/**
 * Local health endpoint; counts every request it receives
 */
const fixture = {
    mode: "partial" as Mode,
    requests: 0,
    port: 0,
    url: "",
    server: null as http.Server | null,
    // While set, health responses wait until it resolves
    hold: null as Promise<void> | null,
};

/**
 * Webhook hits per dependent, keyed by URL path
 */
const notificationHits: string[] = [];
let notificationBase = "";

const io = { to: () => ({ emit: () => {} }), sockets: { adapter: { rooms: new Map() } } };
const userID = "shared-json-query-test-user";
const running: any[] = [];

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Poll until fn() returns a truthy value
 * @param fn Polled function
 * @param timeout Milliseconds before giving up
 * @param label Used in the failure message
 * @returns The truthy value
 */
async function waitFor<T>(fn: () => Promise<T> | T, timeout: number, label: string): Promise<T> {
    const deadline = Date.now() + timeout;
    while (Date.now() < deadline) {
        const value = await fn();
        if (value) {
            return value;
        }
        await sleep(25);
    }
    throw new Error(`Timed out waiting for: ${label}`);
}

/**
 * Body the fixture returns for a mode
 * @param mode Fixture mode
 * @returns JSON payload
 */
function healthBody(mode: Mode) {
    if (mode === "ok") {
        return { checks: { db: "ok", redis: "ok", queue: "ok" } };
    }
    return { checks: { db: "ok", redis: "down", queue: "ok" } };
}

/**
 * Store a monitor row
 * @param fields Columns to set over the defaults
 * @returns Monitor id
 */
async function createMonitor(fields: Record<string, unknown>): Promise<number> {
    const bean = R.dispense("monitor");
    Object.assign(bean, {
        active: 1,
        user_id: userID,
        interval: 3600,
        retryInterval: 3600,
        timeout: 2,
        maxretries: 0,
        resendInterval: 0,
        upsideDown: 0,
        method: "get",
        accepted_statuscodes_json: JSON.stringify(["200-299"]),
        ...fields,
    });
    if (fields.config) {
        bean.config = JSON.stringify(fields.config);
    }
    await R.store(bean);
    return bean.id;
}

/**
 * Create a shared response dependent with a webhook notification of its own
 * @param name Monitor name
 * @param sourceId Source monitor id
 * @param jsonPath JSONata expression
 * @param extra Extra columns
 * @returns Monitor id
 */
async function createDependent(name: string, sourceId: number, jsonPath: string, extra = {}): Promise<number> {
    const id = await createMonitor({
        name,
        type: "json-query-shared",
        jsonPath,
        jsonPathOperator: "==",
        expectedValue: "ok",
        config: { sourceMonitorId: sourceId },
        ...extra,
    });

    const notification = R.dispense("notification");
    notification.name = `webhook-${name}`;
    notification.active = 1;
    notification.user_id = userID;
    notification.config = JSON.stringify({
        type: "webhook",
        webhookURL: `${notificationBase}/notify/${id}`,
        webhookContentType: "json",
    });
    await R.store(notification);

    const link = R.dispense("monitor_notification");
    link.monitor_id = id;
    link.notification_id = notification.id;
    await R.store(link);

    return id;
}

/**
 * Start a fresh instance of a stored monitor, as startMonitor() does
 * @param id Monitor id
 * @returns Running monitor
 */
async function startMonitor(id: number) {
    const monitor = await R.findOne("monitor", " id = ? ", [id]);
    await monitor.start(io);
    running.push(monitor);
    return monitor;
}

/**
 * Heartbeats of one monitor, oldest first
 * @param id Monitor id
 * @returns Heartbeat rows
 */
async function beats(id: number): Promise<any[]> {
    return await R.getAll("SELECT * FROM heartbeat WHERE monitor_id = ? ORDER BY id", [id]);
}

/**
 * Run exactly one request of a source monitor: start it (start() beats at once) and stop
 * it before it schedules another, then wait until the source and the given dependents stored it.
 * @param sourceId Source monitor id
 * @param dependentIds Dependents expected to evaluate this cycle
 * @returns Latest heartbeat per dependent id
 */
async function runOneCycle(sourceId: number, dependentIds: number[]): Promise<Record<number, any>> {
    const before: Record<number, number> = {};
    for (const id of [sourceId, ...dependentIds]) {
        before[id] = (await beats(id)).length;
    }

    const source = await R.findOne("monitor", " id = ? ", [sourceId]);
    await source.start(io);
    await source.stop();

    const latest: Record<number, any> = {};
    for (const id of [sourceId, ...dependentIds]) {
        await waitFor(async () => (await beats(id)).length === before[id] + 1, 10000, `one beat of #${id}`);
        latest[id] = (await beats(id)).at(-1);
    }
    return latest;
}

describe("Shared response JSON Query monitors (json-query-shared)", () => {
    before(async () => {
        fs.rmSync(DB_DIR, { recursive: true, force: true });
        await testDb.create();
        Notification.init();

        Prometheus.prototype.update = () => {};
        Prometheus.prototype.remove = () => {};

        await R.knex("better_auth_user").insert({
            id: userID,
            name: "shared-json-query",
            email: "shared-json-query@noreply.uptime-kuma.internal",
            emailVerified: 1,
            username: "shared-json-query",
            displayUsername: "shared-json-query",
            createdAt: new Date(),
            updatedAt: new Date(),
        });

        fixture.server = http.createServer((req, res) => {
            if (req.url?.startsWith("/notify/")) {
                notificationHits.push(req.url);
                res.end("ok");
                return;
            }

            fixture.requests++;
            if (fixture.hold) {
                const hold = fixture.hold;
                const mode = fixture.mode;
                hold.then(() => {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify(mode === "json-string" ? "ok" : healthBody(mode)));
                });
                return;
            }
            const mode = fixture.mode;
            if (mode === "invalid") {
                res.writeHead(200, { "Content-Type": "text/plain" });
                res.end("<html>Service maintenance</html>");
            } else if (mode === "plain-ok") {
                // The text ok, which is not JSON
                res.writeHead(200, { "Content-Type": "text/plain" });
                res.end("ok");
            } else if (mode === "json-string" || mode === "json-numeric-string") {
                // A top-level JSON string literal, which Axios decodes to a plain string
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify(mode === "json-string" ? "ok" : "123"));
            } else if (mode === "slow") {
                setTimeout(() => {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify(healthBody("ok")));
                }, 1500);
            } else {
                const statusCode = mode === "503-json" ? 503 : mode === "500-json" ? 500 : 200;
                res.writeHead(statusCode, { "Content-Type": "application/json" });
                res.end(JSON.stringify(healthBody(mode)));
            }
        });
        await new Promise<void>((resolve) => fixture.server!.listen(0, "127.0.0.1", resolve));
        const port = (fixture.server.address() as AddressInfo).port;
        fixture.port = port;
        fixture.url = `http://127.0.0.1:${port}/health`;
        notificationBase = `http://127.0.0.1:${port}`;
    });

    after(async () => {
        for (const monitor of running) {
            await monitor.stop();
        }
        // Let in-flight beats finish before the database closes
        await sleep(500);
        Settings.stopCacheCleaner();
        await new Promise((resolve) => fixture.server?.close(resolve));
        await testDb.destroy();
    });

    test("beat() sends one request per scheduled source cycle and each dependent evaluates it independently", async () => {
        SharedResponse.settings.watchdogGraceMs = 2000;
        fixture.mode = "partial";
        fixture.requests = 0;

        // A standalone JSON Query monitor as the source keeps its own check
        const sourceId = await createMonitor({
            name: "scheduled-source",
            type: "json-query",
            url: fixture.url,
            interval: 1,
            retryInterval: 1,
            jsonPath: "checks.db",
            jsonPathOperator: "==",
            expectedValue: "ok",
        });
        const db = await createDependent("scheduled-db", sourceId, "checks.db");
        const redis = await createDependent("scheduled-redis", sourceId, "checks.redis");
        const queue = await createDependent("scheduled-queue", sourceId, "checks.queue");
        const dependents = [db, redis, queue];

        const started = [];
        for (const id of dependents) {
            started.push(await startMonitor(id));
        }
        const source = await startMonitor(sourceId);

        await waitFor(async () => (await beats(sourceId)).length >= 3, 15000, "three source cycles");
        await source.stop();
        // Let the last in-flight cycle finish; the dependents' watchdog (5s) does not fire in this time
        await sleep(1000);
        for (const monitor of started) {
            await monitor.stop();
        }

        // Every cycle the source stored reaches every dependent exactly once
        const sourceBeats = await beats(sourceId);
        for (const id of dependents) {
            assert.strictEqual((await beats(id)).length, sourceBeats.length, `dependent #${id} beats once per cycle`);
        }

        assert.ok(sourceBeats.length >= 3);
        assert.strictEqual(fixture.requests, sourceBeats.length, "one HTTP request per source cycle");
        assert.ok(
            sourceBeats.every((row) => row.status === UP),
            "the source's own JSON query still runs"
        );

        const dbBeats = await beats(db);
        const redisBeats = await beats(redis);
        const queueBeats = await beats(queue);
        assert.ok(dbBeats.every((row) => row.status === UP));
        assert.ok(queueBeats.every((row) => row.status === UP));
        assert.ok(redisBeats.every((row) => row.status === DOWN));
        assert.match(redisBeats.at(-1).msg, /JSON query does not pass \(comparing down == ok\)/);
    });

    describe("dependent outcomes per source cycle", () => {
        let sourceId = 0;
        let db = 0;
        let redis = 0;
        let queue = 0;
        let inverted = 0;
        let dependents: number[] = [];

        before(async () => {
            SharedResponse.settings.watchdogGraceMs = 10000;
            sourceId = await createMonitor({
                name: "cycle-source",
                type: "http",
                url: fixture.url,
                timeout: 0.5,
                accepted_statuscodes_json: JSON.stringify(["200-299", "503"]),
            });
            db = await createDependent("db", sourceId, "checks.db");
            redis = await createDependent("redis", sourceId, "checks.redis");
            queue = await createDependent("queue", sourceId, "checks.queue");
            // Upside down: UP while the db check fails
            inverted = await createDependent("db-not-failing", sourceId, "checks.db", { upsideDown: 1 });
            dependents = [db, redis, queue, inverted];
            for (const id of dependents) {
                await startMonitor(id);
            }
        });

        test("beat() evaluates dependents when the source accepts a 503 response", async () => {
            fixture.mode = "503-json";
            const latest = await runOneCycle(sourceId, dependents);

            assert.strictEqual(latest[sourceId].status, UP);
            assert.strictEqual(latest[db].status, UP);
            assert.strictEqual(latest[queue].status, UP);
            assert.strictEqual(latest[redis].status, DOWN);
            assert.match(latest[redis].msg, /JSON query does not pass/);
            assert.strictEqual(latest[inverted].status, DOWN);
        });

        test("beat() marks every dependent DOWN when the source rejects the status code", async () => {
            fixture.mode = "500-json";
            const latest = await runOneCycle(sourceId, dependents);

            assert.strictEqual(latest[sourceId].status, DOWN);
            for (const id of dependents) {
                assert.strictEqual(latest[id].status, DOWN, `dependent #${id}`);
                assert.strictEqual(latest[id].msg, "Source request failed: Request failed with status code 500");
            }
        });

        test("beat() brings dependents back UP and notifies on the next valid response", async () => {
            fixture.mode = "ok";
            const hitsBefore = notificationHits.length;
            const latest = await runOneCycle(sourceId, dependents);

            for (const id of [db, redis, queue]) {
                assert.strictEqual(latest[id].status, UP, `dependent #${id}`);
                assert.strictEqual(latest[id].important, 1, `recovery of #${id} is important`);
            }
            await waitFor(
                () => [db, redis, queue].every((id) => notificationHits.slice(hitsBefore).includes(`/notify/${id}`)),
                5000,
                "a recovery notification per dependent"
            );
            assert.ok(
                !notificationHits.slice(hitsBefore).includes(`/notify/${inverted}`),
                "no change, no notification"
            );
        });

        test("beat() marks every dependent DOWN when the source request times out", async () => {
            fixture.mode = "slow";
            const failedAt = Date.now();
            const latest = await runOneCycle(sourceId, dependents);

            for (const id of dependents) {
                assert.strictEqual(latest[id].status, DOWN, `dependent #${id}`);
                assert.match(latest[id].msg, /^Source request failed: timeout of 500ms exceeded/);
                const upAfterFailure = (await beats(id)).filter(
                    (row) => row.status === UP && new Date(row.time.replace(" ", "T") + "Z").getTime() >= failedAt
                );
                assert.strictEqual(upAfterFailure.length, 0, `no UP row for #${id} after the failure`);
            }
        });

        test("beat() marks every dependent DOWN when the shared body is not valid JSON", async () => {
            fixture.mode = "ok";
            await runOneCycle(sourceId, dependents);

            fixture.mode = "invalid";
            const latest = await runOneCycle(sourceId, dependents);

            assert.strictEqual(latest[sourceId].status, UP, "the HTTP source itself only checks the status code");
            for (const id of dependents) {
                assert.strictEqual(latest[id].status, DOWN, `dependent #${id}`);
                assert.strictEqual(latest[id].msg, "Shared response is not valid JSON (HTTP 200)");
            }
        });

        test("stop() keeps a paused dependent out of new cycles and start() resumes it", async () => {
            fixture.mode = "ok";
            const pausedId = redis;
            const instance = running.find((monitor) => monitor.id === pausedId && !monitor.isStop);
            await instance.stop();
            const pausedCount = (await beats(pausedId)).length;

            const others = dependents.filter((id) => id !== pausedId);
            await runOneCycle(sourceId, others);
            await sleep(200);
            assert.strictEqual((await beats(pausedId)).length, pausedCount, "no heartbeat while paused");

            await startMonitor(pausedId);
            const latest = await runOneCycle(sourceId, dependents);
            assert.strictEqual(latest[pausedId].status, UP, "evaluates the next cycle after resuming");
            assert.strictEqual((await beats(pausedId)).length, pausedCount + 1);
        });

        test("status page heartbeat API lists each dependent with its own history and uptime", async () => {
            const statusPage = R.dispense("status_page");
            Object.assign(statusPage, { slug: "shared-health", title: "Shared", icon: "/icon.svg", theme: "auto" });
            await R.store(statusPage);
            const group = R.dispense("group");
            Object.assign(group, { name: "Components", public: 1, status_page_id: statusPage.id });
            await R.store(group);
            for (const [weight, id] of [db, redis].entries()) {
                const entry = R.dispense("monitor_group");
                Object.assign(entry, { monitor_id: id, group_id: group.id, weight });
                await R.store(entry);
            }

            const { default: statusPageRouter } = await import("../../server/routers/status-page-router.js");
            const app = express();
            app.use(statusPageRouter);
            const api = app.listen(0, "127.0.0.1");
            await new Promise((resolve) => api.once("listening", resolve));
            try {
                const port = (api.address() as AddressInfo).port;
                const response = await fetch(`http://127.0.0.1:${port}/api/status-page/heartbeat/shared-health`);
                const body = await response.json();

                for (const id of [db, redis]) {
                    const rows = await beats(id);
                    const listed = body.heartbeatList[id];
                    assert.strictEqual(listed.length, rows.length, `#${id} lists its own heartbeats`);
                    assert.strictEqual(listed.at(-1).status, rows.at(-1).status);
                }
                assert.notDeepStrictEqual(
                    body.heartbeatList[db].map((row: any) => row.status),
                    body.heartbeatList[redis].map((row: any) => row.status),
                    "different expressions keep different histories"
                );

                const dbUptime = (await UptimeCalculator.getUptimeCalculator(db)).get24Hour().uptime;
                const redisUptime = (await UptimeCalculator.getUptimeCalculator(redis)).get24Hour().uptime;
                assert.ok(dbUptime > redisUptime, `db ${dbUptime} > redis ${redisUptime}`);
                assert.strictEqual(body.uptimeList[`${db}_24`], dbUptime);
                assert.strictEqual(body.uptimeList[`${redis}_24`], redisUptime);
            } finally {
                await new Promise((resolve) => api.close(resolve));
            }
        });
    });

    test("beat() evaluates a top-level JSON string body and recovers to it from a plain text body", async () => {
        SharedResponse.settings.watchdogGraceMs = 10000;
        const sourceId = await createMonitor({ name: "string-source", type: "http", url: fixture.url });
        const whole = await createDependent("whole-body", sourceId, "$");
        const bodyType = await createDependent("body-type", sourceId, "$type($)", { expectedValue: "string" });
        const dependents = [whole, bodyType];
        for (const id of dependents) {
            await startMonitor(id);
        }

        // The text ok is not JSON, although Axios hands it over as the same string as the JSON "ok"
        fixture.mode = "plain-ok";
        let latest = await runOneCycle(sourceId, dependents);
        for (const id of dependents) {
            assert.strictEqual(latest[id].status, DOWN, `dependent #${id}`);
            assert.strictEqual(latest[id].msg, "Shared response is not valid JSON (HTTP 200)");
        }

        fixture.mode = "json-string";
        latest = await runOneCycle(sourceId, dependents);
        assert.strictEqual(latest[whole].status, UP);
        assert.strictEqual(latest[whole].msg, "JSON query passes (comparing ok == ok)");
        assert.strictEqual(latest[whole].important, 1, "recovery is important");
        assert.strictEqual(latest[bodyType].status, UP);

        // "123" stays a string instead of turning into the number 123
        fixture.mode = "json-numeric-string";
        latest = await runOneCycle(sourceId, dependents);
        assert.strictEqual(latest[bodyType].status, UP, latest[bodyType].msg);
        assert.strictEqual(latest[bodyType].msg, "JSON query passes (comparing string == string)");
        assert.strictEqual(latest[whole].status, DOWN);
    });

    test("beat() evaluates a JSON string body for a dependent that resumes while the source request is in flight", async () => {
        SharedResponse.settings.watchdogGraceMs = 10000;
        const sourceId = await createMonitor({ name: "in-flight-source", type: "http", url: fixture.url });
        const whole = await createDependent("in-flight-whole", sourceId, "$");
        const bodyType = await createDependent("in-flight-type", sourceId, "$type($)", { expectedValue: "string" });
        const dependents = [whole, bodyType];

        // Both dependents see a body that is not JSON, then are paused
        let monitors: any[] = [];
        for (const id of dependents) {
            monitors.push(await startMonitor(id));
        }
        fixture.mode = "plain-ok";
        let latest = await runOneCycle(sourceId, dependents);
        for (const id of dependents) {
            assert.strictEqual(latest[id].status, DOWN, `dependent #${id}`);
        }
        for (const monitor of monitors) {
            await monitor.stop();
        }
        assert.strictEqual(SharedResponse.hasDependents(sourceId), false, "the source has no subscribers");

        // The source starts a request with nobody subscribed; the dependents resume before it answers
        const before: Record<number, number> = {};
        for (const id of [sourceId, ...dependents]) {
            before[id] = (await beats(id)).length;
        }
        let release = () => {};
        fixture.hold = new Promise<void>((resolve) => {
            release = resolve;
        });
        fixture.mode = "json-string";
        const requestsBefore = fixture.requests;
        const source = await R.findOne("monitor", " id = ? ", [sourceId]);
        try {
            await source.start(io);
            await source.stop();
            await waitFor(() => fixture.requests === requestsBefore + 1, 5000, "source request in flight");

            monitors = [];
            for (const id of dependents) {
                monitors.push(await startMonitor(id));
            }
            assert.strictEqual(SharedResponse.hasDependents(sourceId), true, "subscribed while in flight");
        } finally {
            fixture.hold = null;
            release();
        }

        for (const id of [sourceId, ...dependents]) {
            await waitFor(async () => (await beats(id)).length === before[id] + 1, 10000, `one beat of #${id}`);
            latest[id] = (await beats(id)).at(-1);
        }
        for (const monitor of monitors) {
            await monitor.stop();
        }

        assert.strictEqual(fixture.requests, requestsBefore + 1, "no request of the dependents' own");
        assert.strictEqual(latest[whole].status, UP, latest[whole].msg);
        assert.strictEqual(latest[whole].msg, "JSON query passes (comparing ok == ok)");
        assert.strictEqual(latest[whole].important, 1, "recovery is important");
        assert.strictEqual(latest[bodyType].status, UP, latest[bodyType].msg);
        assert.strictEqual(latest[bodyType].msg, "JSON query passes (comparing string == string)");
    });

    describe("dependent retries count source cycles", () => {
        let sourceId = 0;
        let retrying = 0;
        let invertedRetrying = 0;
        let dependents: number[] = [];

        before(async () => {
            SharedResponse.settings.watchdogGraceMs = 10000;
            sourceId = await createMonitor({ name: "retry-source", type: "http", url: fixture.url, timeout: 0.5 });
            retrying = await createDependent("retrying-db", sourceId, "checks.db", { maxretries: 2 });
            // Upside down: UP while the redis check fails
            invertedRetrying = await createDependent("retrying-redis-inverted", sourceId, "checks.redis", {
                maxretries: 2,
                upsideDown: 1,
            });
            dependents = [retrying, invertedRetrying];
            for (const id of dependents) {
                await startMonitor(id);
            }

            fixture.mode = "partial";
            const latest = await runOneCycle(sourceId, dependents);
            for (const id of dependents) {
                assert.strictEqual(latest[id].status, UP, `dependent #${id} starts UP`);
            }
        });

        test("beat() reports PENDING while retries remain, then DOWN with one notification and no extra requests", async () => {
            fixture.mode = "500-json";
            const requestsBefore = fixture.requests;
            const hitsBefore = notificationHits.length;
            const rows: Record<number, any[]> = { [retrying]: [], [invertedRetrying]: [] };

            for (let cycle = 0; cycle < 3; cycle++) {
                const latest = await runOneCycle(sourceId, dependents);
                for (const id of dependents) {
                    rows[id].push(latest[id]);
                }
                if (cycle < 2) {
                    await sleep(200);
                    for (const id of dependents) {
                        assert.ok(
                            !notificationHits.slice(hitsBefore).includes(`/notify/${id}`),
                            `no notification for #${id} while retries remain`
                        );
                    }
                }
            }

            // Upside down mode never turns a failed source request into UP
            for (const id of dependents) {
                assert.deepStrictEqual(
                    rows[id].map((row) => row.status),
                    [PENDING, PENDING, DOWN],
                    `dependent #${id}`
                );
                assert.deepStrictEqual(
                    rows[id].map((row) => row.retries),
                    [1, 2, 3]
                );
                assert.deepStrictEqual(
                    rows[id].map((row) => row.important),
                    [0, 0, 1]
                );
                for (const row of rows[id]) {
                    assert.strictEqual(row.msg, "Source request failed: Request failed with status code 500");
                }
            }
            assert.strictEqual(fixture.requests - requestsBefore, 3, "retries wait for source cycles, no own requests");
            await waitFor(
                () => dependents.every((id) => notificationHits.slice(hitsBefore).includes(`/notify/${id}`)),
                5000,
                "one DOWN notification per dependent"
            );
        });

        test("beat() resets retries on the next valid response", async () => {
            fixture.mode = "partial";
            const hitsBefore = notificationHits.length;
            let latest = await runOneCycle(sourceId, dependents);
            for (const id of dependents) {
                assert.strictEqual(latest[id].status, UP, `dependent #${id}`);
                assert.strictEqual(latest[id].retries, 0);
                assert.strictEqual(latest[id].important, 1);
            }
            await waitFor(
                () => dependents.every((id) => notificationHits.slice(hitsBefore).includes(`/notify/${id}`)),
                5000,
                "one recovery notification per dependent"
            );

            fixture.mode = "500-json";
            latest = await runOneCycle(sourceId, dependents);
            for (const id of dependents) {
                assert.strictEqual(latest[id].status, PENDING, `a new failure of #${id} starts counting again`);
                assert.strictEqual(latest[id].retries, 1);
            }
        });
    });

    test("watchdog beats consume retries while the source is silent", async () => {
        SharedResponse.settings.watchdogGraceMs = 300;
        fixture.mode = "ok";
        const sourceId = await createMonitor({
            name: "silent-source",
            type: "http",
            url: fixture.url,
            interval: 1,
            retryInterval: 1,
            timeout: 0.5,
        });
        const dependent = await createDependent("silent-retrying", sourceId, "checks.db", { maxretries: 2 });
        const monitor = await startMonitor(dependent);
        const source = await startMonitor(sourceId);

        await waitFor(async () => (await beats(dependent)).at(-1)?.status === UP, 5000, "dependent UP");
        await source.stop();
        await sleep(600);
        const requestsAfterStop = fixture.requests;

        const silentBeats = async () => {
            const rows = await beats(dependent);
            const lastUp = rows.findLastIndex((row) => row.status === UP);
            return rows.slice(lastUp + 1);
        };
        const rows = await waitFor(
            async () => {
                const list = await silentBeats();
                return list.length >= 3 ? list.slice(0, 3) : null;
            },
            10000,
            "three watchdog beats"
        );
        await monitor.stop();

        assert.deepStrictEqual(
            rows.map((row) => row.status),
            [PENDING, PENDING, DOWN]
        );
        for (const row of rows) {
            assert.strictEqual(row.msg, `No response from source monitor #${sourceId} within 2s`);
        }
        assert.strictEqual(fixture.requests, requestsAfterStop, "the watchdog makes no request of its own");
    });

    test("dependents report an unsupported source type after their source is edited to another type", async () => {
        SharedResponse.settings.watchdogGraceMs = 10000;
        fixture.mode = "ok";
        const sourceId = await createMonitor({
            name: "retyped-source",
            type: "http",
            url: fixture.url,
            interval: 1,
            retryInterval: 1,
            timeout: 0.5,
        });
        const dependent = await createDependent("retyped-dependent", sourceId, "checks.db");
        const monitor = await startMonitor(dependent);
        let latest = await runOneCycle(sourceId, [dependent]);
        assert.strictEqual(latest[dependent].status, UP);

        // Edit the source into a TCP port monitor; editMonitor stores it, then restarts it
        await R.exec("UPDATE monitor SET type = 'port', hostname = '127.0.0.1', port = ? WHERE id = ?", [
            fixture.port,
            sourceId,
        ]);
        SharedResponse.settings.watchdogGraceMs = 300;
        latest = await runOneCycle(sourceId, [dependent]);
        const unsupported = `Source monitor must be an HTTP(s), HTTP(s) - Keyword or HTTP(s) - Json Query monitor (#${sourceId})`;
        assert.strictEqual(latest[sourceId].status, UP, "the edited source runs its own check");
        assert.strictEqual(latest[dependent].status, DOWN);
        assert.strictEqual(latest[dependent].msg, unsupported);

        // With no further cycle, the watchdog checks the source again instead of reporting silence
        const count = (await beats(dependent)).length;
        const watchdogRow = await waitFor(
            async () => (await beats(dependent))[count],
            5000,
            "watchdog beat after the type change"
        );
        assert.strictEqual(watchdogRow.status, DOWN);
        assert.strictEqual(watchdogRow.msg, unsupported);

        await R.exec("DELETE FROM monitor WHERE id = ?", [sourceId]);
        const deletedRow = await waitFor(
            async () => (await beats(dependent))[count + 1],
            5000,
            "watchdog beat after the deletion"
        );
        await monitor.stop();
        assert.strictEqual(deletedRow.status, DOWN);
        assert.strictEqual(deletedRow.msg, `Source monitor not found (#${sourceId})`);
    });

    test("watchdog marks dependents DOWN when the source stops sending cycles", async () => {
        SharedResponse.settings.watchdogGraceMs = 300;
        fixture.mode = "ok";
        const sourceId = await createMonitor({
            name: "paused-source",
            type: "http",
            url: fixture.url,
            interval: 1,
            retryInterval: 1,
            timeout: 0.5,
        });
        const dependent = await createDependent("watched", sourceId, "checks.db");
        await startMonitor(dependent);
        const source = await startMonitor(sourceId);

        await waitFor(async () => (await beats(dependent)).at(-1)?.status === UP, 5000, "dependent UP");
        await source.stop();
        const pausedAt = Date.now();

        // interval 1s + timeout 0.5s + grace 0.3s
        const latest = await waitFor(
            async () => {
                const row = (await beats(dependent)).at(-1);
                return row?.status === DOWN ? row : null;
            },
            5000,
            "watchdog DOWN"
        );
        assert.strictEqual(latest.msg, `No response from source monitor #${sourceId} within 2s`);
        const upAfterPause = (await beats(dependent)).filter(
            (row) => row.status === UP && new Date(row.time.replace(" ", "T") + "Z").getTime() > pausedAt + 1000
        );
        assert.strictEqual(upAfterPause.length, 0, "no UP once the source went silent");
    });

    test("receiveSharedResult() evaluates only the newest cycle that arrives during a running beat", async () => {
        SharedResponse.settings.watchdogGraceMs = 10000;
        const sourceId = await createMonitor({ name: "manual-source", type: "http", url: fixture.url });
        const dependent = await createDependent("single-flight", sourceId, "checks.db");
        const monitor = await startMonitor(dependent);

        const cycle = (data: unknown) => ({ ok: true, statusCode: 200, data, ping: 1, watchdogMs: 60000 });
        monitor.receiveSharedResult(cycle({ checks: { db: "ok" } }));
        monitor.receiveSharedResult(cycle("not json"));
        monitor.receiveSharedResult(cycle({ checks: { db: "down" } }));

        const rows = await waitFor(
            async () => {
                const list = await beats(dependent);
                return list.length >= 2 ? list : null;
            },
            5000,
            "two beats"
        );
        await sleep(300);
        assert.strictEqual((await beats(dependent)).length, 2, "the superseded cycle is dropped");
        assert.deepStrictEqual(
            rows.map((row) => row.status),
            [UP, DOWN]
        );
        assert.match(rows[1].msg, /comparing down == ok/);
    });

    test("checkSharedJsonQuery() rejects a non-JSON body instead of evaluating it as text", async () => {
        const monitor = Object.assign(Object.create(Monitor.prototype), {
            jsonPath: "$",
            jsonPathOperator: "==",
            expectedValue: "ok",
        });
        const bean: any = {};

        // evaluateJsonQuery() alone would compare the raw text "ok" and pass
        await assert.rejects(
            monitor.checkSharedJsonQuery(bean, { ok: true, statusCode: 200, data: "ok", ping: 1 }),
            (error: any) => error.sharedSourceFailure === true && /not valid JSON/.test(error.message)
        );
        assert.notStrictEqual(bean.status, UP);

        // The raw body tells the decoded JSON string literal "ok" apart from the text ok
        await assert.rejects(
            monitor.checkSharedJsonQuery(bean, { ok: true, statusCode: 200, data: "ok", rawBody: "ok", ping: 1 }),
            (error: any) => error.sharedSourceFailure === true && /not valid JSON/.test(error.message)
        );
        await monitor.checkSharedJsonQuery(bean, { ok: true, statusCode: 200, data: "ok", rawBody: '"ok"', ping: 1 });
        assert.strictEqual(bean.status, UP, "a JSON string body is valid JSON");
    });

    test("validateSharedSource() rejects a missing, foreign, non-HTTP or self source", async () => {
        const httpSource = await createMonitor({ name: "valid-source", type: "http", url: fixture.url });
        const pushSource = await createMonitor({ name: "push-source", type: "push" });
        await R.knex("better_auth_user").insert({
            id: "other-user",
            name: "other",
            email: "other@noreply.uptime-kuma.internal",
            emailVerified: 1,
            username: "other",
            displayUsername: "other",
            createdAt: new Date(),
            updatedAt: new Date(),
        });
        const foreignSource = await createMonitor({
            name: "foreign-source",
            type: "http",
            url: fixture.url,
            user_id: "other-user",
        });

        const dependent = (sourceMonitorId: unknown, id?: number) => {
            const bean = R.dispense("monitor");
            Object.assign(bean, { type: "json-query-shared", user_id: userID });
            if (id) {
                bean.id = id;
            }
            bean.setConfigValue("sourceMonitorId", sourceMonitorId);
            return bean;
        };

        await Monitor.validateSharedSource(dependent(httpSource));
        await assert.rejects(Monitor.validateSharedSource(dependent(undefined)), /Source monitor is required/);
        await assert.rejects(Monitor.validateSharedSource(dependent(999999)), /Source monitor not found/);
        await assert.rejects(Monitor.validateSharedSource(dependent(foreignSource)), /Source monitor not found/);
        await assert.rejects(Monitor.validateSharedSource(dependent(pushSource)), /must be an HTTP\(s\)/);
        await assert.rejects(Monitor.validateSharedSource(dependent(httpSource, httpSource)), /its own source/);
    });

    test("dispatch() hands a cycle to every dependent even if one of them throws", () => {
        const received: number[] = [];
        const ok1 = { id: 1, receiveSharedResult: () => received.push(1) };
        const broken = {
            id: 2,
            receiveSharedResult: () => {
                throw new Error("boom");
            },
        };
        const ok2 = { id: 3, receiveSharedResult: () => received.push(3) };
        for (const monitor of [ok1, broken, ok2]) {
            SharedResponse.register(424242, monitor);
        }

        assert.strictEqual(SharedResponse.dispatch(424242, { ok: true }), 2);
        assert.deepStrictEqual(received, [1, 3]);

        for (const monitor of [ok1, broken, ok2]) {
            SharedResponse.unregister(424242, monitor);
        }
        assert.strictEqual(SharedResponse.hasDependents(424242), false);
    });
});
