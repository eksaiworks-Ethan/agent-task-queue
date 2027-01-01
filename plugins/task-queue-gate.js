// Agent Task Queue gate plugin for OpenCode (V1 plugin API).
//
// Installed by `run.bat daemon start` into ~/.config/opencode/plugins/task-queue-gate.js
// (auto-discovered). It asks the Agent Task Queue orchestrator's gate HTTP endpoint before
// EVERY LLM call of a gated (background) session:
//
//   chat.params     -> block until the orchestrator grants the inference slot
//                      (strict "max 1 concurrent inference" enforcement; when
//                      the PRIMARY resumes, a BG session pauses at its next
//                      LLM-call boundary)
//   permission.ask  -> optionally force "ask" for test sessions (--force-ask)
//
// Env (injected into `opencode serve` by the orchestrator):
//   TASK_GATE_URL    e.g. http://127.0.0.1:47831
//   TASK_GATE_TOKEN  shared secret
//
// Fail-open: if the gate is unreachable, inference proceeds (logged once per
// 5s) so a dead orchestrator can never wedge the user's sessions.

const GATE_URL = (process.env.TASK_GATE_URL || "").replace(/\/+$/, "");
const GATE_TOKEN = process.env.TASK_GATE_TOKEN || "";

let inertUntil = 0; // fail-open cache
let warned = false;

async function policy(sessionID) {
  if (!GATE_URL || !sessionID) return null;
  if (Date.now() < inertUntil) return null;
  try {
    const url = `${GATE_URL}/policy?sessionID=${encodeURIComponent(sessionID)}&token=${encodeURIComponent(GATE_TOKEN)}`;
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return await res.json();
  } catch (e) {
    inertUntil = Date.now() + 5000;
    if (!warned) {
      console.error(`[task-queue-gate] gate unreachable (${e}); failing open for 5s`);
      warned = true;
    }
    return null;
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function taskQueueGateServer() {
  return {
    "chat.params": async (input) => {
      const p = await policy(input.sessionID);
      if (!p || !p.gated || p.allow) return; // not managed / not gated / allowed
      const timeoutMs = (p.timeout_s || 1800) * 1000;
      const pollMs = p.poll_ms || 300;
      const t0 = Date.now();
      while (Date.now() - t0 < timeoutMs) {
        await sleep(pollMs);
        const q = await policy(input.sessionID);
        if (!q) return; // gate went away -> fail open
        if (q.allow) return;
      }
      throw new Error(
        `task-queue-gate: timed out after ${timeoutMs / 1000}s waiting for the inference slot`,
      );
    },
    "permission.ask": async (input, output) => {
      const p = await policy(input.sessionID);
      if (p && p.gated && p.force_ask) output.status = "ask";
    },
  };
}

// V1 loader accepts a default-exported function; also expose the
// { id, server } module shape for loaders that expect PluginModule.
taskQueueGateServer.id = "task-queue-gate";
taskQueueGateServer.server = taskQueueGateServer;

export default taskQueueGateServer;