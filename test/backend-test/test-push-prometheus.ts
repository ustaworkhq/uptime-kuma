import { test, mock } from "node:test";
import assert from "node:assert";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { createRequire } from "node:module";
import promClient from "prom-client";

// @ts-ignore
import TestDB from "../mock-testdb";
import { UptimeKumaServer } from "../../server/uptime-kuma-server";

const require = createRequire(import.meta.url);
const { R } = require("redbean-node");
const { Prometheus } = require("../../server/prometheus");
const { MonitorStats } = require("../../server/monitor-stats");
const { UptimeCalculator } = require("../../server/uptime-calculator");
const { updatePrometheusStats } = require("../../server/prometheus-monitor");
const { DOWN, UP } = require("../../src/util");

/** Fixed clock: 2026-01-15T12:00:30Z, in the middle of a minute, hour and day */
const NOW = Date.UTC(2026, 0, 15, 12, 0, 30);
const MINUTE = 60;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const nowUnix = Math.floor(NOW / 1000);
const minuteKey = Math.floor(nowUnix / MINUTE) * MINUTE;
const hourKey = Math.floor(nowUnix / HOUR) * HOUR;
const dayKey = Math.floor(nowUnix / DAY) * DAY;

/**
 * Read the exported value of a monitor gauge
 * @param {string} name Metric name
 * @param {number} monitorID Monitor id
 * @param {string} window Window label, or undefined for any
 * @returns {Promise<number | undefined>} Value, or undefined when the series is absent
 */
async function gauge(name: string, monitorID: number, window?: string): Promise<number | undefined> {
    const metric = await promClient.register.getSingleMetric(name)?.get();
    const values = (metric?.values ?? []).filter(
        (v) => String(v.labels.monitor_id) === String(monitorID) && (window === undefined || v.labels.window === window)
    );
    assert.ok(values.length <= 1, `${name} must have one series per monitor and window`);
    return values[0]?.value;
}

/**
 * Assert the exported uptime ratios and windowed averages for 1d, 30d and 365d
 * @param {number} monitorID Monitor id
 * @param {object} expected Expected uptime ratio and average ping (ms) per window
 * @returns {Promise<void>}
 */
async function assertWindows(
    monitorID: number,
    expected: Record<"1d" | "30d" | "365d", { uptime: number; avgPing: number }>
) {
    const stats = MonitorStats.get(monitorID);
    const internal = {
        "1d": { uptime: stats.uptime24, avgPing: stats.avgPing },
        "30d": { uptime: stats.uptime720, avgPing: stats.avgPing720 },
        "365d": { uptime: stats.uptime1y, avgPing: stats.avgPing1y },
    };
    for (const window of ["1d", "30d", "365d"] as const) {
        const ratio = await gauge("monitor_uptime_ratio", monitorID, window);
        const avg = await gauge("monitor_response_time_seconds", monitorID, window);
        assert.ok(ratio !== undefined, `monitor_uptime_ratio{window="${window}"} must be exported`);
        assert.ok(Number.isFinite(avg), `monitor_response_time_seconds{window="${window}"} must be finite, got ${avg}`);
        assert.ok(Math.abs(ratio - expected[window].uptime) < 1e-9, `${window} ratio ${ratio}`);
        assert.ok(Math.abs(avg - expected[window].avgPing / 1000) < 1e-5, `${window} avg ${avg}`);
        // Same numbers as the internal stats the dashboard shows
        assert.ok(Math.abs(ratio - internal[window].uptime) < 1e-9);
        assert.ok(Math.abs(avg - internal[window].avgPing / 1000) < 1e-9);
    }
}

test("Push monitor Prometheus metrics", async (t) => {
    const testDb = new TestDB("./data/test-push-prometheus");
    let apiServer: http.Server;
    let baseUrl = "";
    let monitor;

    /**
     * Send one push heartbeat
     * @param {string} query Query string
     * @returns {Promise<void>}
     */
    const push = async (query: string) => {
        const response = await fetch(`${baseUrl}/api/push/${monitor.push_token}?${query}`);
        const body = await response.json();
        assert.strictEqual(response.status, 200);
        assert.strictEqual(body.ok, true);
    };

    t.before(async () => {
        fs.rmSync("./data/test-push-prometheus", { recursive: true, force: true });
        await testDb.create();
        await Prometheus.init();

        monitor = R.dispense("monitor");
        monitor.name = "push-prometheus";
        monitor.type = "push";
        monitor.push_token = "fake-push-token-prometheus";
        monitor.interval = 90;
        monitor.active = 1;
        monitor.maxretries = 0;
        monitor.resendInterval = 0;
        monitor.upsideDown = false;
        await R.store(monitor);
        // Same bean shape as the push route reads, so both write the same label set
        monitor = await R.findOne("monitor", " id = ? ", [monitor.id]);

        const { default: apiRouter } = await import("../../server/routers/api-router");
        const app = express();
        app.set("query parser", UptimeKumaServer.getInstance().app.get("query parser"));
        app.use(apiRouter);
        apiServer = app.listen(0, "127.0.0.1");
        await new Promise((resolve) => apiServer.once("listening", resolve));
        baseUrl = `http://127.0.0.1:${(apiServer.address() as AddressInfo).port}`;

        mock.timers.enable({ apis: ["Date"], now: NOW });
        // Startup warm-up of the grouped stats cache
        await MonitorStats.refresh([monitor.id]);
    });

    t.after(async () => {
        mock.timers.reset();
        if (apiServer) {
            await new Promise((resolve) => apiServer.close(resolve));
        }
        await testDb.destroy();
    });

    await t.test("on-time pushes export the uptime ratios without a missed heartbeat", async () => {
        await push("status=up&msg=OK&ping=450");
        await push("status=up&msg=OK&ping=450");

        assert.strictEqual(await gauge("monitor_status", monitor.id), UP);
        assert.strictEqual(await gauge("monitor_response_time", monitor.id), 450);
        await assertWindows(monitor.id, {
            "1d": { uptime: 1, avgPing: 450 },
            "30d": { uptime: 1, avgPing: 450 },
            "365d": { uptime: 1, avgPing: 450 },
        });
    });

    await t.test("recovery and later pushes refresh the ratios after a missed heartbeat", async () => {
        // Missed heartbeat: the same calls as the scheduled path in Monitor.beat()
        await MonitorStats.recordBeat(monitor.id, DOWN, NaN);
        updatePrometheusStats(new Prometheus(monitor, []), monitor.id, { status: DOWN, ping: null }, undefined);
        const third = 2 / 3;
        await assertWindows(monitor.id, {
            "1d": { uptime: third, avgPing: 450 },
            "30d": { uptime: third, avgPing: 450 },
            "365d": { uptime: third, avgPing: 450 },
        });

        await push("status=up&msg=OK&ping=750");
        assert.strictEqual(await gauge("monitor_status", monitor.id), UP);
        assert.strictEqual(await gauge("monitor_response_time", monitor.id), 750);
        await assertWindows(monitor.id, {
            "1d": { uptime: 0.75, avgPing: 550 },
            "30d": { uptime: 0.75, avgPing: 550 },
            "365d": { uptime: 0.75, avgPing: 550 },
        });

        await push("status=up&msg=OK&ping=900");
        await assertWindows(monitor.id, {
            "1d": { uptime: 0.8, avgPing: 637.5 },
            "30d": { uptime: 0.8, avgPing: 637.5 },
            "365d": { uptime: 0.8, avgPing: 637.5 },
        });
    });

    await t.test("a fresh process exports the persisted window stats after a push", async () => {
        // Restart: drop the in-memory stats, calculator and exported series
        MonitorStats.cache.clear();
        MonitorStats.windows.clear();
        await UptimeCalculator.remove(monitor.id);
        new Prometheus(monitor, []).remove();

        // Before the startup warm-up, a push only sets status and response time (same as scheduled monitors)
        await push("status=up&msg=OK&ping=100");
        assert.strictEqual(await gauge("monitor_status", monitor.id), UP);
        assert.strictEqual(await gauge("monitor_response_time", monitor.id), 100);
        assert.strictEqual(await gauge("monitor_uptime_ratio", monitor.id, "1d"), undefined);

        // Persisted history: one bucket just inside and one just outside each window
        for (const table of ["stat_minutely", "stat_hourly", "stat_daily"]) {
            await R.exec(`DELETE FROM ${table} WHERE monitor_id = ?`, [monitor.id]);
        }
        const seed = async (table: string, timestamp: number, ping: number, up: number, down: number) => {
            await R.exec(`INSERT INTO ${table} (monitor_id, timestamp, ping, up, down) VALUES (?, ?, ?, ?, ?)`, [
                monitor.id,
                timestamp,
                ping,
                up,
                down,
            ]);
        };
        await seed("stat_minutely", minuteKey - 1439 * MINUTE, 200, 1, 1);
        await seed("stat_minutely", minuteKey - 1440 * MINUTE, 0, 0, 9);
        await seed("stat_hourly", hourKey - 719 * HOUR, 300, 2, 2);
        await seed("stat_hourly", hourKey - 720 * HOUR, 0, 0, 9);
        await seed("stat_daily", dayKey - 364 * DAY, 400, 3, 1);
        await seed("stat_daily", dayKey - 365 * DAY, 0, 0, 9);

        // Startup warm-up, then the next push
        await MonitorStats.refresh([monitor.id]);
        await push("status=up&msg=OK&ping=100");
        await assertWindows(monitor.id, {
            "1d": { uptime: 2 / 3, avgPing: 150 },
            "30d": { uptime: 3 / 5, avgPing: 700 / 3 },
            "365d": { uptime: 4 / 5, avgPing: 325 },
        });

        // One minute later the oldest minutely bucket leaves the 1d window; 30d and 365d keep theirs
        mock.timers.tick(60 * 1000);
        await push("status=up&msg=OK&ping=100");
        await assertWindows(monitor.id, {
            "1d": { uptime: 1, avgPing: 100 },
            "30d": { uptime: 4 / 6, avgPing: 200 },
            "365d": { uptime: 5 / 6, avgPing: 280 },
        });
    });
});
