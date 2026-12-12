const { describe, test } = require("node:test");
const assert = require("node:assert");
const { EventEmitter } = require("node:events");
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

    test("bounds shutdown on timeout and escalates to SIGKILL when child does not exit", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        instance.childProcess = child;
        instance.running = true;

        const startTime = Date.now();
        await instance.stop(50);
        const elapsedMs = Date.now() - startTime;

        assert.deepStrictEqual(child.signals, ["SIGTERM", "SIGKILL"]);
        assert.ok(elapsedMs < 2000, `Expected bounded stop, took ${elapsedMs}ms`);
        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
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

    test("resolves cleanly when child.kill('SIGTERM') throws or returns false", async () => {
        const instance = new EmbeddedMariaDB();
        const child = createFakeChildProcess();
        child.kill = () => false;
        instance.childProcess = child;
        instance.running = true;

        await instance.stop(5000);

        assert.strictEqual(instance.childProcess, null);
        assert.strictEqual(instance.running, false);
    });
});
