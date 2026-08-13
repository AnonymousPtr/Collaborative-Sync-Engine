/**
 * Cross-implementation conformance runner.
 *
 * Reads a workload emitted by the Python engine on stdin, replays it through the
 * JavaScript RGA in several shuffled delivery orders, and prints the resulting
 * texts as JSON. tests/test_js_conformance.py compares those against Python's
 * answer.
 *
 * Two ports of the same algorithm are exactly the kind of thing that drifts
 * silently, and a browser peer that disagrees with a server-side replay would be
 * a data-loss bug rather than a cosmetic one. Hence this harness.
 *
 * Input:  {"ops": [<wire ops>], "trials": <n>}
 * Output: {"texts": ["...", ...], "pending": [0, ...]}
 */
const path = require("path");
const { RGA, decodeOp } = require(path.join(__dirname, "..", "demo", "rga.js"));

// Deterministic PRNG so a mismatch is reproducible from the trial index alone.
function mulberry32(seed) {
  return function () {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function shuffled(items, rand) {
  const out = items.slice();
  for (let i = out.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [out[i], out[j]] = [out[j], out[i]];
  }
  return out;
}

let raw = "";
process.stdin.on("data", (chunk) => (raw += chunk));
process.stdin.on("end", () => {
  const { ops, trials = 10 } = JSON.parse(raw);
  const texts = [];
  const pending = [];

  for (let trial = 0; trial < trials; trial++) {
    const replica = new RGA(`js${trial}`);
    const order = trial === 0 ? ops : shuffled(ops, mulberry32(trial * 7919));
    replica.applyMany(order.map(decodeOp));
    texts.push(replica.text);
    pending.push(replica.pendingCount);
  }

  process.stdout.write(JSON.stringify({ texts, pending }));
});
