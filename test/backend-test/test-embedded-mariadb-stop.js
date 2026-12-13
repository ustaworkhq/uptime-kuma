const { describe, test } = require("node:test");
const assert = require("node:assert");
const { EventEmitter } = require("node:events");
const childProcess = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const { EmbeddedMariaDB } = require("../../server/embedded-mariadb");

/**
 * Create a minimal fake ChildProcess for deterministic stop() unit tests.
 * @param {object} options Optional overrides for kill() behavior and initial exit state
 * @param {Function} options.onKill Callback invoked when kill(signal) is called
 * @param {number|null} options.exitCode Initial exitCode value
 * @param {string|null} options.signalCode Initial signalCode value
 * @returns {EventEmitter & { kill: Function, signals: string[], exitCode: number|null, signalCode: string|null }} Fake child process
 */
function createFakeChild(options = {}) {
    const child = new EventEmitter();
    child.signals = [];
    child.exitCode = options.exitCode ?? null;
    child.signalCode = options.signalCode ?? null;
    child.kill = (signal) => {
        child.signals.push(signal);
        if (options.onKill) {
            return options.onKill(signal, child);
        }
        return true;
    };
    return child;
}

describe("EmbeddedMariaDB.stop()", () => {
    test("sends SIGTERM and waits for child close before resolving", async () => {
        const db = new EmbeddedMariaDB();
        const child = createFakeChild();
        db.childProcess = child;
        db.running = true;
        db.started = true;

        let resolved = false;
        const stopPromise = db.stop().then(() => {
            resolved = true;
        });

        await new Promise((resolve) => setImmediate(resolve));
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(resolved, false);
        assert.strictEqual(db.stopping, true);
        assert.strictEqual(db.started, false);
        assert.strictEqual(db.childProcess, child);

        child.exitCode = 0;
        child.emit("close", 0, null);
        await stopPromise;

        assert.strictEqual(resolved, true);
        assert.strictEqual(db.running, false);
        assert.strictEqual(db.childProcess, null);
    });

    test("reuses the in-flight shutdown promise for concurrent and repeated stop() calls", async () => {
        const db = new EmbeddedMariaDB();
        const child = createFakeChild();
        db.childProcess = child;
        db.running = true;
        db.started = true;

        const firstCall = db.stop();
        const secondCall = db.stop();
        assert.strictEqual(firstCall, secondCall);
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);

        child.exitCode = 0;
        child.emit("close", 0, null);
        await Promise.all([firstCall, secondCall]);

        // A subsequent stop() after close is a clean no-op
        await db.stop();
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(db.childProcess, null);
    });

    test("resolves immediately when no child process is attached or child already exited", async () => {
        const dbWithoutChild = new EmbeddedMariaDB();
        await dbWithoutChild.stop();
        assert.strictEqual(dbWithoutChild.stopping, true);
        assert.strictEqual(dbWithoutChild.started, false);

        const dbWithExitedChild = new EmbeddedMariaDB();
        const exitedChild = createFakeChild({ exitCode: 0 });
        dbWithExitedChild.childProcess = exitedChild;
        dbWithExitedChild.running = true;

        await dbWithExitedChild.stop();
        assert.deepStrictEqual(exitedChild.signals, []);
        assert.strictEqual(dbWithExitedChild.running, false);
        assert.strictEqual(dbWithExitedChild.childProcess, null);
    });

    test("escalates to SIGKILL after stopTimeoutMs and resolves once the child closes", async () => {
        const db = new EmbeddedMariaDB();
        db.stopTimeoutMs = 30;
        db.forceKillTimeoutMs = 200;

        const child = createFakeChild({
            onKill: (signal, target) => {
                if (signal === "SIGKILL") {
                    setTimeout(() => {
                        target.signalCode = "SIGKILL";
                        target.emit("close", null, "SIGKILL");
                    }, 10);
                }
                return true;
            },
        });
        db.childProcess = child;
        db.running = true;

        await db.stop();

        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.strictEqual(db.running, false);
        assert.strictEqual(db.childProcess, null);
    });

    test("rejects after bounded forceKillTimeoutMs when child never closes after SIGKILL", async () => {
        const db = new EmbeddedMariaDB();
        db.stopTimeoutMs = 20;
        db.forceKillTimeoutMs = 30;

        const child = createFakeChild();
        db.childProcess = child;
        db.running = true;

        await assert.rejects(() => db.stop(), /child did not close after SIGKILL/);
        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.strictEqual(db.childProcess, child);
        assert.strictEqual(db.running, true);
    });

    test("rejects when SIGKILL returns false while child is still alive", async () => {
        const db = new EmbeddedMariaDB();
        db.stopTimeoutMs = 20;
        db.forceKillTimeoutMs = 50;

        const child = createFakeChild({
            onKill: (signal) => signal !== "SIGKILL",
        });
        db.childProcess = child;
        db.running = true;

        await assert.rejects(() => db.stop(), /SIGKILL was not delivered/);
        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.strictEqual(db.childProcess, child);
    });

    test("rejects when SIGTERM returns false while child is still alive", async () => {
        const db = new EmbeddedMariaDB();
        const child = createFakeChild({
            onKill: () => false,
        });
        db.childProcess = child;
        db.running = true;

        await assert.rejects(() => db.stop(), /Failed to send SIGTERM to Embedded MariaDB/);
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(db.childProcess, child);
    });

    test("rejects when SIGTERM throws while child is still alive", async () => {
        const db = new EmbeddedMariaDB();
        const child = createFakeChild({
            onKill: () => {
                throw new Error("EPERM");
            },
        });
        db.childProcess = child;
        db.running = true;

        await assert.rejects(() => db.stop(), /Failed to send SIGTERM to Embedded MariaDB: EPERM/);
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(db.childProcess, child);
    });

    test("rejects on child error event when child has not exited", async () => {
        const db = new EmbeddedMariaDB();
        const child = createFakeChild();
        db.childProcess = child;
        db.running = true;

        const stopPromise = db.stop();
        await new Promise((resolve) => setImmediate(resolve));
        child.emit("error", new Error("process pipe broken"));

        await assert.rejects(() => stopPromise, /Embedded MariaDB error during shutdown: process pipe broken/);
        assert.strictEqual(db.childProcess, child);
    });
});

// Opt-in real-process lifecycle test for containers with mariadbd installed:
// Run inside a throwaway container: TEST_EMBEDDED_MARIADB=1 node --test test/backend-test/test-embedded-mariadb-stop.js
const realMariaDBAvailable =
    process.env.TEST_EMBEDDED_MARIADB === "1" &&
    process.platform === "linux" &&
    childProcess.spawnSync("mariadbd", ["--version"]).status === 0;

describe("EmbeddedMariaDB real process stop and restart lifecycle", { skip: !realMariaDBAvailable }, () => {
    test("waits for mariadbd shutdown, cleans up PID and socket files, and restarts without crash recovery", async () => {
        const baseDir = fs.mkdtempSync("/tmp/kuma-embedded-mariadb-stop-");
        fs.chmodSync(baseDir, 0o755);
        const db = new EmbeddedMariaDB();
        db.mariadbDataDir = path.join(baseDir, "mariadb");
        db.runDir = path.join(baseDir, "run");
        db.socketPath = path.join(db.runDir, "mariadb.sock");

        const pidFile = path.join(db.runDir, "mysqld.pid");
        let restartOutput = "";

        try {
            await db.start();
            assert.ok(fs.existsSync(pidFile), "expected mysqld.pid while MariaDB is running");
            assert.ok(fs.existsSync(db.socketPath), "expected mariadb.sock while MariaDB is running");

            await db.stop();
            assert.strictEqual(db.running, false);
            assert.strictEqual(db.childProcess, null);
            assert.strictEqual(fs.existsSync(pidFile), false, "expected mysqld.pid to be removed after stop()");
            assert.strictEqual(fs.existsSync(db.socketPath), false, "expected mariadb.sock to be removed after stop()");

            // Restart against the same data directory and capture mariadbd output
            db.stopping = false;
            const origStartChild = db.startChildProcess.bind(db);
            db.startChildProcess = () => {
                origStartChild();
                if (db.childProcess) {
                    const capture = (chunk) => {
                        restartOutput += chunk.toString("utf-8");
                    };
                    db.childProcess.stdout.on("data", capture);
                    db.childProcess.stderr.on("data", capture);
                }
            };

            await db.start();
            assert.doesNotMatch(restartOutput, /Starting crash recovery from checkpoint/);
            assert.doesNotMatch(restartOutput, /Recovering after a crash using tc\.log/);
            assert.doesNotMatch(restartOutput, /Crash table recovery finished/);

            await db.stop();
        } finally {
            await db.stop().catch(() => {});
            fs.rmSync(baseDir, { recursive: true, force: true });
        }
    });
});
