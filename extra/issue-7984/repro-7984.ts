/*
 * Issue 7984 reproduction harness (controlled time).
 *
 * Drives the fork's real code paths on a disposable SQLite database:
 *   GET /api/push/:token  (server/routers/api-router.js)
 *   Monitor#start beat loop for type "push" (server/model/monitor.js)
 *   MonitorStats cache, UptimeCalculator, stat_* tables
 *   GET /metrics (server/prometheus.js + vendored prometheus-api-metrics)
 *
 * Time is controlled with node:test MockTimers (Date + setTimeout), so the
 * 90 s push-monitor beat loop and 60 s pushes run without waiting.
 *
 * Run from the repository root:
 *   node --import=tsx --import=./test/setup.ts <this file> phase1 <dataDir> <outDir>
 *   node --import=tsx --import=./test/setup.ts <this file> phase2 <dataDir> <outDir>   (simulated restart)
 */
import { mock } from "node:test";
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import type { AddressInfo } from "node:net";

const REPO = process.cwd();
const require = createRequire(path.join(REPO, "package.json"));
const express = require("express");
const dayjs = require("dayjs");
const { R } = require("redbean-node");
const TestDB = require(path.join(REPO, "test/mock-testdb.js"));

const [, , phase = "phase1", dataDir = "./data/repro-7984", outDir = "."] = process.argv;
const SEC = 1000;
const MIN = 60 * SEC;
const HOUR = 60 * MIN;
const DAY = 24 * HOUR;

// Fixed start: 2026-01-01T00:00:00Z
const T0 = Date.UTC(2026, 0, 1, 0, 0, 0);
const stateFile = path.join(outDir, "repro-state.json");
const trace: unknown[] = [];

mock.timers.enable({ apis: ["Date", "setTimeout"], now: phase === "phase1" ? T0 : readState().now });

/**
 * Read state left by phase1
 * @returns {object} state
 */
function readState() {
    return JSON.parse(fs.readFileSync(stateFile, "utf8"));
}

/**
 * Let async work (DB, beat loop) settle using the real setImmediate
 * @returns {Promise<void>}
 */
async function settle() {
    for (let i = 0; i < 300; i++) {
        await new Promise((r) => setImmediate(r));
    }
}

/**
 * Advance controlled time and run due timers (the beat loop)
 * @param {number} ms milliseconds
 * @returns {Promise<void>}
 */
async function advance(ms: number) {
    mock.timers.tick(ms);
    await settle();
}

const rel = () => {
    const ms = Date.now() - T0;
    const d = Math.floor(ms / DAY);
    const s = Math.round((ms % DAY) / 1000);
    return `T0+${d}d+${s}s`;
};

(async () => {
    if (phase === "phase1") {
        fs.rmSync(dataDir, { recursive: true, force: true });
    }
    const testDb = new TestDB(dataDir);
    await testDb.create();

    const { UptimeKumaServer } = await import(path.join(REPO, "server/uptime-kuma-server.ts"));
    const server = UptimeKumaServer.getInstance();
    const { Prometheus, getPrometheusAPIMiddleware } = require(path.join(REPO, "server/prometheus.js"));
    const { MonitorStats } = require(path.join(REPO, "server/monitor-stats.ts"));
    const { UptimeCalculator } = require(path.join(REPO, "server/uptime-calculator.js"));
    const { default: apiRouter } = await import(path.join(REPO, "server/routers/api-router.js"));

    await Prometheus.init();

    const app = express();
    app.set("query parser", server.app.get("query parser"));
    app.use(apiRouter);
    app.get("/metrics", (req, res, next) => getPrometheusAPIMiddleware()(req, res, next));
    const http = app.listen(0, "127.0.0.1");
    await new Promise((r) => http.once("listening", r));
    const base = `http://127.0.0.1:${(http.address() as AddressInfo).port}`;

    let monitorID: number;
    let pushToken: string;
    if (phase === "phase1") {
        const bean = R.dispense("monitor");
        bean.name = "push-7984";
        bean.type = "push";
        bean.push_token = "repro7984token";
        bean.interval = 90;
        bean.retryInterval = 90;
        bean.active = 1;
        bean.maxretries = 0;
        bean.resendInterval = 0;
        bean.upsideDown = false;
        await R.store(bean);
        monitorID = bean.id;
        pushToken = bean.push_token;
        // What the "add monitor" socket handler does (server/server.js)
        await MonitorStats.initialize(monitorID);
    } else {
        const st = readState();
        monitorID = st.monitorID;
        pushToken = st.pushToken;
        // What startStatsRefresh's first run does 5 s after a restart (server/server.js)
        await MonitorStats.refresh([monitorID]);
    }

    // What startMonitors() does (server/server.js)
    const monitor = await R.findOne("monitor", " id = ? ", [monitorID]);
    server.monitorList[monitorID] = monitor;
    await monitor.start(server.io);

    let accepted = 0;
    let notSaved = 0;

    /**
     * Send one push
     * @param {number} ping ping in ms
     * @returns {Promise<object>} response body
     */
    async function push(ping: number) {
        const res = await fetch(`${base}/api/push/${pushToken}?status=up&msg=OK&ping=${ping}`);
        const body = await res.json();
        accepted++;
        if (body.msg === "ping was not saved") {
            notSaved++;
        }
        await settle();
        return body;
    }

    const showNaN = (o: object | undefined) =>
        o ? Object.fromEntries(Object.entries(o).map(([k, v]) => [k, Number.isNaN(v) ? "NaN" : v])) : null;

    /**
     * Snapshot /metrics + internal stats
     * @param {string} label label
     * @returns {Promise<object>} snapshot
     */
    async function snapshot(label: string) {
        const text = await (await fetch(`${base}/metrics`)).text();
        const metrics = text
            .split("\n")
            .filter((l) => /^monitor_(status|response_time|uptime_ratio|response_time_seconds)\{/.test(l))
            .filter((l) => l.includes(`monitor_id="${monitorID}"`))
            .map((l) => l.replace(/\{[^}]*?(window="[^"]+")?\}/, (m, w) => `{${w ?? ""}}`));

        const beats = await R.getAll(
            "SELECT status, COUNT(*) AS n, ROUND(AVG(CASE WHEN status = 1 THEN ping END), 2) AS avg_up_ping FROM heartbeat WHERE monitor_id = ? GROUP BY status",
            [monitorID]
        );
        const last = await R.getRow(
            "SELECT time, status, ping, msg FROM heartbeat WHERE monitor_id = ? ORDER BY id DESC LIMIT 1",
            [monitorID]
        );
        const calc = await UptimeCalculator.getUptimeCalculator(monitorID);
        // what the chart/badge readers do before reading the in-memory buckets
        await calc.ensureHistoryLoaded();
        const round = (r: { uptime: number; avgPing: number | null }) => ({
            uptime: Number(r.uptime.toFixed(6)),
            avgPing: r.avgPing === null ? null : Number(r.avgPing.toFixed(2)),
        });
        const fresh = (await MonitorStats.collect([monitorID], dayjs.utc())).stats[monitorID];
        const snap = {
            label,
            at: new Date(Date.now()).toISOString(),
            rel: rel(),
            pushesSent: accepted,
            pushesNotSaved: notSaved,
            storedHeartbeats: beats,
            lastHeartbeat: last,
            calculator: {
                "24h(1440 min)": round(calc.get24Hour()),
                "30d(720 h)": round(calc.getData(720, "hour")),
                "30d(30 days)": round(calc.get30Day()),
                "365d": round(calc.get1Year()),
            },
            // clone: the cache object is mutated in place by recordBeat; show NaN explicitly
            monitorStatsCache: showNaN(MonitorStats.get(monitorID)),
            monitorStatsFromDb: showNaN(fresh),
            metrics,
        };
        trace.push(snap);
        console.log(`\n### ${label}  (${snap.at}, ${snap.rel})`);
        console.log(JSON.stringify({ ...snap, label: undefined, at: undefined, rel: undefined }, null, 1));
        return snap;
    }

    if (phase === "phase1") {
        // ---- A. initial pushes: every 60 s for 10 minutes, interval 90 s ----
        await snapshot("A0 monitor created, before any push");
        const pings = [40, 50, 60, 40, 50, 60, 40, 50, 60, 40, 50];
        for (let t = 0; t <= 600; t += 30) {
            if (t > 0) {
                await advance(30 * SEC); // fires the 90 s beat loop when due
            }
            if (t % 60 === 0) {
                await push(pings[t / 60]);
            }
            if (t === 0) {
                await snapshot("A1 after first push");
            }
        }
        await snapshot("A2 after 11 pushes in 10 min, no missed heartbeat");

        // ---- B. expiry: stop pushing, let the beat loop miss ----
        await advance(30 * SEC); // 630: beat, last push 30 s ago -> ok
        await advance(90 * SEC); // 720: beat, last push 120 s ago -> DOWN
        await snapshot("B1 first missed heartbeat (DOWN beat from beat loop)");
        await advance(90 * SEC); // 810: DOWN again
        await snapshot("B2 second DOWN beat");

        // ---- C. recovery: pushes every 60 s again ----
        await advance(30 * SEC); // 840
        await push(45);
        await snapshot("C1 first push after recovery");
        for (let i = 0; i < 10; i++) {
            await advance(30 * SEC);
            await advance(30 * SEC);
            await push(55);
        }
        await snapshot("C2 10 min of pushes after recovery");

        fs.writeFileSync(stateFile, JSON.stringify({ now: Date.now(), monitorID, pushToken }));
    } else {
        // ---- D. restart: new process on the same database ----
        await snapshot("D0 after restart, stats cache refreshed, before any push");
        for (let i = 0; i < 5; i++) {
            await advance(30 * SEC);
            await advance(30 * SEC);
            await push(70);
        }
        await snapshot("D1 5 min of pushes after restart");
        await advance(90 * SEC);
        await advance(90 * SEC);
        await snapshot("D2 missed heartbeat after restart (DOWN beat)");
        await push(70);
        await snapshot("D3 recovery push after restart");

        // ---- E. window boundaries (stored history from T0 .. now) ----
        const boundaries: Array<[string, number]> = [
            ["E1 1d boundary: T0 + 1d + 30s (first minutes left the 24h window)", T0 + DAY + 30 * SEC],
            [
                "E2 30d boundary: T0 + 30d + 1h + 30s (first hours left the 720 h window)",
                T0 + 30 * DAY + HOUR + 30 * SEC,
            ],
            ["E3 365d boundary: T0 + 365d + 1d + 30s (first day left the 365 d window)", T0 + 366 * DAY + 30 * SEC],
        ];
        for (const [label, at] of boundaries) {
            mock.timers.setTime(at);
            await push(80);
            await snapshot(`${label} - after a push`);
            await advance(1); // overdue beat timer fires: last push 0 s ago -> ok
            await advance(90 * SEC);
            await advance(90 * SEC); // 180 s without a push -> DOWN beat exports gauges
            await snapshot(`${label} - after the next missed heartbeat`);
        }
    }

    fs.writeFileSync(path.join(outDir, `trace-${phase}.json`), JSON.stringify(trace, null, 2));
    process.exit(0);
})().catch((e) => {
    console.error(e);
    process.exit(1);
});
