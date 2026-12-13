const { log } = require("../src/util");
const childProcess = require("child_process");
const fs = require("fs");
const mysqlPromise = require("mysql2/promise");

/**
 * It is only used inside the docker container
 */
class EmbeddedMariaDB {
    static instance = null;

    exec = "mariadbd";

    mariadbDataDir = "/app/data/mariadb";

    runDir = "/app/data/run";

    socketPath = this.runDir + "/mariadb.sock";

    /**
     * The username to connect to the MariaDB
     * @type {string}
     */
    username = null;

    /**
     * @type {ChildProcessWithoutNullStreams}
     * @private
     */
    childProcess = null;
    running = false;

    started = false;

    // Set by stop(), so the child is not restarted on purpose
    stopping = false;

    /**
     * In-flight shutdown promise so concurrent or repeated stop() calls share the same wait
     * @type {Promise<void> | null}
     * @private
     */
    stopPromise = null;

    /**
     * @returns {EmbeddedMariaDB} The singleton instance
     */
    static getInstance() {
        if (!EmbeddedMariaDB.instance) {
            EmbeddedMariaDB.instance = new EmbeddedMariaDB();
        }
        return EmbeddedMariaDB.instance;
    }

    /**
     * @returns {boolean} If the singleton instance is created
     */
    static hasInstance() {
        return !!EmbeddedMariaDB.instance;
    }

    /**
     * Start the embedded MariaDB
     * @throws {Error} If the current user is not "node" or "root"
     * @returns {Promise<void>} A promise that resolves when the MariaDB is started or attached
     */
    async start() {
        // Check if the current user is "node" or "root"
        this.username = require("os").userInfo().username;
        if (this.username !== "node" && this.username !== "root") {
            throw new Error(
                "Embedded Mariadb supports only 'node' or 'root' user, but the current user is: " + this.username
            );
        }

        // Attach to an instance already started by another process, e.g. the running server
        if (await this.isAlreadyRunning()) {
            log.info("mariadb", "Embedded MariaDB is already running, reusing the existing instance");
            this.started = true;
            return;
        }

        this.initDB();

        this.startChildProcess();

        return new Promise((resolve) => {
            let interval = setInterval(() => {
                if (this.started) {
                    clearInterval(interval);
                    resolve();
                } else {
                    log.info("mariadb", "Waiting for Embedded MariaDB to start...");
                }
            }, 1000);
        });
    }

    /**
     * Check if an Embedded MariaDB instance is already running by connecting to its socket
     * @returns {Promise<boolean>} True if the existing instance accepts connections
     */
    async isAlreadyRunning() {
        if (!fs.existsSync(this.socketPath)) {
            return false;
        }

        try {
            const connection = await mysqlPromise.createConnection({
                socketPath: this.socketPath,
                user: this.username,
                connectTimeout: 5000,
            });
            await connection.end();
            return true;
        } catch (e) {
            log.debug("mariadb", "Could not connect to the existing MariaDB socket: " + e.message);
            return false;
        }
    }

    /**
     * Start the child process
     * @returns {void}
     */
    startChildProcess() {
        if (this.childProcess) {
            log.info("mariadb", "Already started");
            return;
        }

        this.running = true;
        log.info("mariadb", "Starting Embedded MariaDB");
        this.childProcess = childProcess.spawn(this.exec, [
            "--user=node",
            "--datadir=" + this.mariadbDataDir,
            `--socket=${this.socketPath}`,
            `--pid-file=${this.runDir}/mysqld.pid`,
            // Don't add the following option, the mariadb will not report message to the console, which affects initDBAfterStarted()
            // "--log-error=" + `${this.mariadbDataDir}/mariadb-error.log`,
        ]);

        this.childProcess.on("close", (code) => {
            this.running = false;
            this.childProcess = null;
            this.started = false;
            log.info("mariadb", "Stopped Embedded MariaDB: " + code);

            if (code !== 0 && !this.stopping) {
                log.error("mariadb", "Try to restart Embedded MariaDB as it is not stopped by user");
                this.startChildProcess();
            }
        });

        this.childProcess.on("error", (err) => {
            if (err.code === "ENOENT") {
                log.error("mariadb", `Embedded MariaDB: ${this.exec} is not found`);
            } else {
                log.error("mariadb", err);
            }
        });

        let handler = (data) => {
            log.info("mariadb", data.toString("utf-8"));
            if (data.toString("utf-8").includes("ready for connections")) {
                this.initDBAfterStarted();
            }
        };

        this.childProcess.stdout.on("data", handler);
        this.childProcess.stderr.on("data", handler);
    }

    /**
     * Stop the embedded MariaDB child process cleanly and wait for it to exit.
     * Uses SIGTERM (which mariadbd handles for normal shutdown, unlike SIGINT which mariadbd blocks/ignores)
     * and bounds the wait with a timeout before escalating to SIGKILL.
     * Rejects if signal delivery fails or the child still has not closed after SIGKILL escalation.
     * @param {number} timeoutMs Maximum milliseconds to wait for graceful exit before escalating to SIGKILL
     * @param {number} killGraceMs Maximum milliseconds to wait for child close after SIGKILL before reporting failure
     * @returns {Promise<void>} Resolves once the child process has exited
     */
    stop(timeoutMs = 20000, killGraceMs = 5000) {
        this.stopping = true;
        this.started = false;

        if (this.stopPromise) {
            return this.stopPromise;
        }

        const child = this.childProcess;
        if (!child) {
            this.running = false;
            return Promise.resolve();
        }

        if (child.exitCode !== null || child.signalCode !== null) {
            this.running = false;
            this.childProcess = null;
            return Promise.resolve();
        }

        this.stopPromise = new Promise((resolve, reject) => {
            let finished = false;
            let timer = null;
            let killTimer = null;

            const cleanup = () => {
                if (timer) {
                    clearTimeout(timer);
                    timer = null;
                }
                if (killTimer) {
                    clearTimeout(killTimer);
                    killTimer = null;
                }
                child.removeListener("close", onClose);
                child.removeListener("error", onError);
                this.stopPromise = null;
            };

            const finalizeSuccess = () => {
                if (finished) {
                    return;
                }
                finished = true;
                cleanup();
                if (this.childProcess === child) {
                    this.childProcess = null;
                }
                this.running = false;
                resolve();
            };

            const finalizeFailure = (error) => {
                if (finished) {
                    return;
                }
                finished = true;
                cleanup();
                if (child.exitCode !== null || child.signalCode !== null) {
                    if (this.childProcess === child) {
                        this.childProcess = null;
                    }
                    this.running = false;
                }
                reject(error);
            };

            const onClose = () => {
                finalizeSuccess();
            };

            const onError = (err) => {
                log.error("mariadb", "Error while stopping Embedded MariaDB: " + err);
                if (child.exitCode !== null || child.signalCode !== null) {
                    finalizeSuccess();
                    return;
                }
                finalizeFailure(
                    err instanceof Error ? err : new Error("Error while stopping Embedded MariaDB: " + err)
                );
            };

            child.once("close", onClose);
            child.once("error", onError);

            timer = setTimeout(() => {
                timer = null;
                log.warn(
                    "mariadb",
                    `Embedded MariaDB did not exit within ${timeoutMs}ms after SIGTERM; sending SIGKILL`
                );
                let killed = false;
                try {
                    killed = child.kill("SIGKILL");
                } catch (err) {
                    log.error("mariadb", "Failed to send SIGKILL to Embedded MariaDB: " + err.message);
                    finalizeFailure(new Error("Failed to send SIGKILL to Embedded MariaDB: " + err.message));
                    return;
                }

                if (!killed) {
                    const err = new Error("SIGKILL could not be delivered to Embedded MariaDB child process");
                    log.error("mariadb", err.message);
                    finalizeFailure(err);
                    return;
                }

                killTimer = setTimeout(() => {
                    const err = new Error(`Embedded MariaDB did not exit within ${killGraceMs}ms after SIGKILL`);
                    log.error("mariadb", err.message);
                    finalizeFailure(err);
                }, killGraceMs);

                if (typeof killTimer.unref === "function") {
                    killTimer.unref();
                }
            }, timeoutMs);

            if (typeof timer.unref === "function") {
                timer.unref();
            }

            log.info("mariadb", "Stopping Embedded MariaDB");
            try {
                const sent = child.kill("SIGTERM");
                if (!sent) {
                    const err = new Error("SIGTERM could not be delivered to Embedded MariaDB child process");
                    log.error("mariadb", err.message);
                    finalizeFailure(err);
                }
            } catch (err) {
                log.error("mariadb", "Failed to send SIGTERM to Embedded MariaDB: " + err.message);
                finalizeFailure(new Error("Failed to send SIGTERM to Embedded MariaDB: " + err.message));
            }
        });

        return this.stopPromise;
    }

    /**
     * Install MariaDB if it is not installed and make sure the `runDir` directory exists
     * @returns {void}
     */
    initDB() {
        if (!fs.existsSync(this.mariadbDataDir)) {
            log.info("mariadb", `Embedded MariaDB: ${this.mariadbDataDir} is not found, create one now.`);
            fs.mkdirSync(this.mariadbDataDir, {
                recursive: true,
            });

            let result = childProcess.spawnSync("mariadb-install-db", [
                "--user=node",
                "--auth-root-socket-user=node",
                "--datadir=" + this.mariadbDataDir,
                "--auth-root-authentication-method=socket",
            ]);

            if (result.status !== 0) {
                let error = result.stderr.toString("utf-8");
                log.error("mariadb", error);
                return;
            } else {
                log.info("mariadb", "Embedded MariaDB: mysql_install_db done:" + result.stdout.toString("utf-8"));
            }
        }

        // Check the owner of the mariadb directory, and change it if necessary
        let stat = fs.statSync(this.mariadbDataDir);
        if (stat.uid !== 1000 || stat.gid !== 1000) {
            fs.chownSync(this.mariadbDataDir, 1000, 1000);
        }

        // Check the permission of the mariadb directory, and change it if it is not 755
        if (stat.mode !== 0o755) {
            fs.chmodSync(this.mariadbDataDir, 0o755);
        }

        if (!fs.existsSync(this.runDir)) {
            log.info("mariadb", `Embedded MariaDB: ${this.runDir} is not found, create one now.`);
            fs.mkdirSync(this.runDir, {
                recursive: true,
            });
        }

        stat = fs.statSync(this.runDir);
        if (stat.uid !== 1000 || stat.gid !== 1000) {
            fs.chownSync(this.runDir, 1000, 1000);
        }
        if (stat.mode !== 0o755) {
            fs.chmodSync(this.runDir, 0o755);
        }
    }

    /**
     * Initialise the "kuma" database in mariadb if it does not exist
     * @returns {Promise<void>}
     */
    async initDBAfterStarted() {
        const connection = await mysqlPromise.createConnection({
            socketPath: this.socketPath,
            user: this.username,
        });

        try {
            let result = await connection.execute("CREATE DATABASE IF NOT EXISTS `kuma`");
            log.debug("mariadb", "CREATE DATABASE: " + JSON.stringify(result));
        } finally {
            await connection.end();
        }

        log.info("mariadb", "Embedded MariaDB is ready for connections");
        this.started = true;
    }
}

module.exports = {
    EmbeddedMariaDB,
};
