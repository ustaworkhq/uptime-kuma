## Summary
The embedded MariaDB process in Uptime Kuma 3.0.0-beta.4 does not shut down cleanly during Docker container shutdown, because the shutdown logic sends `SIGINT` to `mariadbd`, which ignores it, and exits without waiting for the process to terminate. This causes `mysqld.pid` and `mariadb.sock` to remain in the runtime directory, triggering crash recovery upon the next startup.

This fix:
1. Updates `EmbeddedMariaDB.stop()` to send `SIGTERM` (which `mariadbd` handles for graceful shutdown) and asynchronously wait for the child process to exit.
2. Implements a bounded wait (default 20s) before escalating to `SIGKILL` to ensure the container eventually stops.
3. Refactors the shutdown orchestration in `server.js` and `database.js` to await the asynchronous `stop()` method.
4. Fixes a connection leak in `initDBAfterStarted()` to ensure the database connection used for initialization is closed.

## Related issue
https://github.com/louislam/uptime-kuma/issues/8362

## Verification
- Reproduced the issue with `DUMB_INIT_SETSID=0`, confirmed `mariadbd` ignored `SIGINT`.
- Created a focused unit test (`test/backend-test/test-embedded-mariadb-stop.js`) verifying the new `stop()` logic (sending `SIGTERM`, awaiting exit, bounded timeout).
- Verified the fix with a disposable Docker Compose environment, observing clean `mariadbd` exit and no crash recovery on restart.

## Changed files
- `server/embedded-mariadb.js`
- `server/database.js`
- `server/server.js`
- `test/backend-test/test-embedded-mariadb-stop.js`

Created with USTAWORK.
