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
     * In-flight shutdown promise, reused by concurrent or repeated stop() calls
     * @type {Promise<void>|null}
     */
    stopPromise = null;

    /**
     * Graceful shutdown wait timeout in milliseconds before escalating to SIGKILL
     * @type {number}
     */
    stopTimeoutMs = 20000;

    /**
     * Bounded wait timeout in milliseconds after SIGKILL escalation
     * @type {number}
     */
    forceKillTimeoutMs = 5000;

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
     * Stop the embedded MariaDB child process and wait for it to exit.
     * @returns {Promise<void>} Resolves once the child process has closed, or rejects if shutdown cannot be confirmed within the bounded timeout
     */
    stop() {
        if (this.stopPromise) {
            return this.stopPromise;
        }

        this.stopping = true;
        this.started = false;

        const child = this.childProcess;
        if (!child) {
            return Promise.resolve();
        }

        if (child.exitCode !== null || child.signalCode !== null) {
            this.running = false;
            if (this.childProcess === child) {
                this.childProcess = null;
            }
            return Promise.resolve();
        }

        this.stopPromise = new Promise((resolve, reject) => {
            let settled = false;
            let stopTimer = null;
            let forceKillTimer = null;

            const cleanup = () => {
                if (stopTimer) {
                    clearTimeout(stopTimer);
                    stopTimer = null;
                }
                if (forceKillTimer) {
                    clearTimeout(forceKillTimer);
                    forceKillTimer = null;
                }
                child.removeListener("close", onClose);
                child.removeListener("error", onError);
                this.stopPromise = null;
            };

            const finishSuccess = () => {
                if (settled) {
                    return;
                }
                settled = true;
                cleanup();
                this.running = false;
                if (this.childProcess === child) {
                    this.childProcess = null;
                }
                resolve();
            };

            const finishFailure = (error) => {
                if (settled) {
                    return;
                }
                settled = true;
                cleanup();
                reject(error);
            };

            const onClose = () => {
                finishSuccess();
            };

            const onError = (err) => {
                log.error("mariadb", `Error while stopping Embedded MariaDB: ${err.message}`);
                if (child.exitCode !== null || child.signalCode !== null) {
                    finishSuccess();
                } else {
                    finishFailure(new Error(`Embedded MariaDB error during shutdown: ${err.message}`));
                }
            };

            const waitForForcedExit = (reason) => {
                let killSent = false;
                try {
                    killSent = child.kill("SIGKILL");
                } catch (err) {
                    log.error("mariadb", `Failed to send SIGKILL to Embedded MariaDB: ${err.message}`);
                    finishFailure(new Error(`${reason}; failed to send SIGKILL: ${err.message}`));
                    return;
                }

                if (!killSent) {
                    if (child.exitCode !== null || child.signalCode !== null) {
                        finishSuccess();
                        return;
                    }
                    log.error("mariadb", "Failed to send SIGKILL to Embedded MariaDB");
                    finishFailure(new Error(`${reason}; SIGKILL was not delivered`));
                    return;
                }

                forceKillTimer = setTimeout(() => {
                    if (child.exitCode !== null || child.signalCode !== null) {
                        finishSuccess();
                        return;
                    }
                    log.error("mariadb", "Embedded MariaDB did not close after SIGKILL");
                    finishFailure(new Error(`${reason}; child did not close after SIGKILL`));
                }, this.forceKillTimeoutMs);

                if (typeof forceKillTimer.unref === "function") {
                    forceKillTimer.unref();
                }
            };

            child.once("close", onClose);
            child.once("error", onError);

            stopTimer = setTimeout(() => {
                log.warn("mariadb", "Embedded MariaDB did not stop in time after SIGTERM, sending SIGKILL");
                waitForForcedExit("Embedded MariaDB timed out waiting for SIGTERM shutdown");
            }, this.stopTimeoutMs);

            if (typeof stopTimer.unref === "function") {
                stopTimer.unref();
            }

            let termSent = false;
            try {
                log.info("mariadb", "Stopping Embedded MariaDB");
                termSent = child.kill("SIGTERM");
            } catch (err) {
                log.error("mariadb", `Failed to send SIGTERM to Embedded MariaDB: ${err.message}`);
                if (child.exitCode !== null || child.signalCode !== null) {
                    finishSuccess();
                } else {
                    finishFailure(new Error(`Failed to send SIGTERM to Embedded MariaDB: ${err.message}`));
                }
                return;
            }

            if (!termSent) {
                if (child.exitCode !== null || child.signalCode !== null) {
                    finishSuccess();
                } else {
                    log.error("mariadb", "Failed to send SIGTERM to Embedded MariaDB");
                    finishFailure(new Error("Failed to send SIGTERM to Embedded MariaDB"));
                }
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
