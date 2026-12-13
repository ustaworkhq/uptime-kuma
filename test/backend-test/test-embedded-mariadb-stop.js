const { describe, test } = require("node:test");
const assert = require("node:assert");
const childProcess = require("node:child_process");
const { EventEmitter } = require("node:events");
const fs = require("node:fs");
const path = require("node:path");
const { EmbeddedMariaDB } = require("../../server/embedded-mariadb");

/**
 * Create a lightweight fake child process for testing shutdown orchestration.
 * @returns {EventEmitter & { kill: Function, exitCode: number | null, signalCode: string | null, signals: string[] }} Fake child process
 */
function createFakeChildProcess() {
    const child = new EventEmitter();
    child.exitCode = null;
    child.signalCode = null;
    child.signals = [];
    child.kill = (signal) => {
        child.signals.push(signal);
        return true;
    };
    return child;
}

describe("EmbeddedMariaDB.stop()", () => {
    test("sends SIGTERM and waits until the MariaDB child process closes", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        instance.childProcess = child;
        instance.running = true;
        instance.started = true;

        let resolved = false;
        const stopPromise = instance.stop(5000).then(() => {
            resolved = true;
        });

        await new Promise((resolve) => setImmediate(resolve));

        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(instance.stopping, true);
        assert.strictEqual(instance.started, false);
        assert.strictEqual(resolved, false, "stop() must not resolve before child closes");

        child.exitCode = 0;
        child.emit("close", 0, null);
        await stopPromise;

        assert.strictEqual(resolved, true);
        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
    });

    test("reuses the in-flight shutdown promise when stop() is called twice", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        instance.childProcess = child;
        instance.running = true;

        const firstStop = instance.stop(5000);
        const secondStop = instance.stop(5000);

        assert.strictEqual(firstStop, secondStop);
        assert.deepStrictEqual(child.signals, ["SIGTERM"]);

        child.exitCode = 0;
        child.emit("close", 0, null);
        await Promise.all([firstStop, secondStop]);

        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
    });

    test("resolves cleanly when no child process is running", async () => {
        const instance = new EmbeddedMariaDB();
        instance.childProcess = null;
        instance.running = false;
        instance.started = true;

        await instance.stop(5000);

        assert.strictEqual(instance.stopping, true);
        assert.strictEqual(instance.started, false);
        assert.strictEqual(instance.childProcess, null);
    });

    test("escalates to SIGKILL on timeout and resolves once child closes after SIGKILL", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.kill = (signal) => {
            child.signals.push(signal);
            if (signal === "SIGKILL") {
                setTimeout(() => {
                    child.signalCode = "SIGKILL";
                    child.emit("close", null, "SIGKILL");
                }, 15);
            }
            return true;
        };
        instance.childProcess = child;
        instance.running = true;

        const startTime = Date.now();
        await instance.stop(40, 500);
        const elapsedMs = Date.now() - startTime;

        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.ok(elapsedMs < 2000, `Expected bounded stop, took ${elapsedMs}ms`);
        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
    });

    test("rejects when child still does not close within the SIGKILL grace period", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        instance.childProcess = child;
        instance.running = true;

        const startTime = Date.now();
        await assert.rejects(() => instance.stop(30, 40), /did not exit within 40ms after SIGKILL/);
        const elapsedMs = Date.now() - startTime;

        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.ok(elapsedMs < 2000, `Expected bounded failure, took ${elapsedMs}ms`);
        assert.strictEqual(instance.childProcess, child);
        assert.strictEqual(instance.running, true);
    });

    test("rejects when SIGKILL delivery returns false during timeout escalation", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.kill = (signal) => {
            child.signals.push(signal);
            return signal !== "SIGKILL";
        };
        instance.childProcess = child;
        instance.running = true;

        await assert.rejects(() => instance.stop(30, 50), /SIGKILL could not be delivered/);

        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.strictEqual(instance.childProcess, child);
        assert.strictEqual(instance.running, true);
    });

    test("resolves immediately if child process has already exited before stop()", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.exitCode = 0;
        instance.childProcess = child;
        instance.running = false;

        await instance.stop(5000);

        assert.deepStrictEqual(child.signals, []);
        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
    });

    test("rejects when child.kill('SIGTERM') returns false", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.kill = (signal) => {
            child.signals.push(signal);
            return false;
        };
        instance.childProcess = child;
        instance.running = true;

        await assert.rejects(() => instance.stop(5000), /SIGTERM could not be delivered/);

        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(instance.childProcess, child);
        assert.strictEqual(instance.running, true);
    });

    test("rejects when child.kill('SIGTERM') throws an error", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.kill = (signal) => {
            child.signals.push(signal);
            throw new Error("EPERM");
        };
        instance.childProcess = child;
        instance.running = true;

        await assert.rejects(() => instance.stop(5000), /Failed to send SIGTERM.*EPERM/);

        assert.deepStrictEqual(child.signals, ["SIGTERM"]);
        assert.strictEqual(instance.childProcess, child);
        assert.strictEqual(instance.running, true);
    });

    test("rejects when child emits an error without exiting", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        instance.childProcess = child;
        instance.running = true;

        const stopPromise = instance.stop(5000);
        await new Promise((resolve) => setImmediate(resolve));
        child.emit("error", new Error("child IPC failed"));

        await assert.rejects(() => stopPromise, /child IPC failed/);
        assert.strictEqual(instance.childProcess, child);
        assert.strictEqual(instance.running, true);
    });
});

// Opt-in real-process lifecycle check matching test-reset-password-embedded.js:
// Run inside a throwaway container with mariadbd installed:
//   TEST_EMBEDDED_MARIADB=1 node --import=tsx --import=./test/setup.ts --test test/backend-test/test-embedded-mariadb-stop.js
const embeddedMariaDBAvailable =
    process.env.TEST_EMBEDDED_MARIADB === "1" &&
    process.platform === "linux" &&
    fs.existsSync("/app/data") &&
    childProcess.spawnSync("mariadbd", ["--version"]).status === 0;

describe("EmbeddedMariaDB real process stop and restart lifecycle", { skip: !embeddedMariaDBAvailable }, () => {
    test("removes PID and socket files on stop() and restarts cleanly without crash recovery", async () => {
        const instance = new EmbeddedMariaDB();
        const pidPath = path.join(instance.runDir, "mysqld.pid");
        const socketPath = instance.socketPath;

        await instance.start();
        assert.strictEqual(fs.existsSync(socketPath), true, "socket file must exist while MariaDB is running");
        assert.strictEqual(fs.existsSync(pidPath), true, "PID file must exist while MariaDB is running");

        await instance.stop(20000);

        assert.strictEqual(instance.running, false);
        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(fs.existsSync(socketPath), false, "socket file must be removed after stop()");
        assert.strictEqual(fs.existsSync(pidPath), false, "PID file must be removed after stop()");

        // Restart against the same data directory and confirm no crash recovery is logged
        const restartLogs = [];
        instance.stopping = false;
        const originalStartChild = instance.startChildProcess.bind(instance);
        instance.startChildProcess = () => {
            originalStartChild();
            const collect = (chunk) => restartLogs.push(chunk.toString("utf8"));
            instance.childProcess.stdout.on("data", collect);
            instance.childProcess.stderr.on("data", collect);
        };

        await instance.start();
        try {
            const combined = restartLogs.join("");
            assert.doesNotMatch(combined, /crash recovery/i);
            assert.doesNotMatch(combined, /Recovering after a crash/i);
            assert.strictEqual(fs.existsSync(socketPath), true);
            assert.strictEqual(fs.existsSync(pidPath), true);
        } finally {
            await instance.stop(20000);
        }
    });
});
