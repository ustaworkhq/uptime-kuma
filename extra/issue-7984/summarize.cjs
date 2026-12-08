// Print a compact view of trace-<phase>.json files given as arguments
const fs = require("node:fs");
for (const f of process.argv.slice(2)) {
    for (const s of JSON.parse(fs.readFileSync(f, "utf8"))) {
        const c = s.calculator;
        console.log(`\n## ${s.label}  [${s.at} ${s.rel}] pushes sent=${s.pushesSent} not-saved=${s.pushesNotSaved}`);
        console.log(
            `  stored heartbeats: ${JSON.stringify(s.storedHeartbeats)}; last: ${JSON.stringify(s.lastHeartbeat)}`
        );
        console.log(
            `  UptimeCalculator  24h=${JSON.stringify(c["24h(1440 min)"])} 720h=${JSON.stringify(c["30d(720 h)"])} 30days=${JSON.stringify(c["30d(30 days)"])} 365d=${JSON.stringify(c["365d"])}`
        );
        console.log(`  MonitorStats cache  ${JSON.stringify(s.monitorStatsCache)}`);
        console.log(`  MonitorStats from DB ${JSON.stringify(s.monitorStatsFromDb)}`);
        console.log(
            `  /metrics: ${s.metrics.length ? "\n    " + s.metrics.join("\n    ") : "(no monitor_* series for this monitor)"}`
        );
    }
}
