// Node side of the #72 cross-repo E2E (scripts/noul_harness_e2e.py runs it; do not run it alone).
//
// Imports kafka-sre-harness-local's real src/option-scorer.mjs from the checkout the runner was
// given, and scores each case of the spec file twice: once with the case's scorer options (the
// "jev" backend against a loopback /noul/probes server) and once with the "deterministic" backend,
// so a fallback can be compared with the rules' own numbers. Prints one JSON line per case.
//
// The only network use is the harness's own fetch to the 127.0.0.1 URLs in the spec.

import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const [specPath] = process.argv.slice(2);
const spec = JSON.parse(readFileSync(specPath, "utf8"));
const scorer = await import(pathToFileURL(spec.harnessModule).href);

// A clock that only moves when it is read, so no case depends on wall time.
function counterClock() {
  let t = 0;
  return () => {
    t += 1;
    return t;
  };
}

// The harness's injectable timer, fired at once: the request budget is spent before any reply
// can come, so the timeout path runs without sleeping.
function immediateTimer(run) {
  run();
  return () => undefined;
}

const pick = (score) => ({
  riskPercent: score.riskPercent,
  solvesPercent: score.solvesPercent,
  backendUsed: score.backendUsed,
  reason: score.reason,
  fallbackReason: score.fallbackReason,
  probes: score.probes,
  rawProbes: score.rawProbes,
  calibration: score.calibration,
  uncertainty: score.uncertainty,
  hardReadOnly: score.hardReadOnly,
});

console.log(JSON.stringify({
  kind: "env",
  sandboxEnv: process.env.KAFKA_SRE_SANDBOX ?? null,
  probeIds: scorer.PROBE_IDS,
  riskProbes: scorer.RISK_PROBES.map((p) => ({ id: p.id, question: p.question })),
  solvesProbes: scorer.SOLVES_PROBES.map((p) => ({ id: p.id, question: p.question })),
}));

for (const c of spec.cases) {
  const options = { ...c.scorerOptions, now: counterClock() };
  if (c.immediateTimeout) options.setTimer = immediateTimer;
  if (c.stallTimeout) {
    // The request budget runs out once the server has answered with a head and is holding the
    // body: the stored timer is fired right after fetch resolves. No wall-clock wait.
    const timers = [];
    options.setTimer = (run) => {
      timers.push(run);
      return () => undefined;
    };
    options.fetchImpl = async (url, init) => {
      const response = await fetch(url, init);
      for (const run of timers.splice(0)) run();
      return response;
    };
  }
  const scored = await scorer.scoreAskOption(c.option, c.context ?? {}, options);
  const rules = await scorer.scoreAskOption(c.option, c.context ?? {}, { backend: "deterministic" });
  console.log(JSON.stringify({ kind: "case", name: c.name, scored: pick(scored), deterministic: pick(rules) }));
}
