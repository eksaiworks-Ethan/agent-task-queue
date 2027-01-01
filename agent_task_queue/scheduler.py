"""Scheduler core: the state machine that enforces primary-first ordering.

Rules implemented (functional requirement 2):

  R1. While a PRIMARY task is actively runnable (status=PRIMARY, not waiting
      for approval), only the PRIMARY runs. Background tasks stay paused.
  R2. When the PRIMARY enters WAITING_APPROVAL, the oldest QUEUED task is
      immediately promoted to RUNNING_BG and started (fills the idle time).
  R3. When the PRIMARY's approval is resolved, the gate closes: a RUNNING_BG
      task stops at its next LLM-call boundary (plugin) / turn boundary
      (coarse mode) and control returns to the PRIMARY.
  R4. If a RUNNING_BG task itself enters WAITING_APPROVAL and
      scheduler.bg_permission_skip is on, the next QUEUED task is promoted
      to RUNNING_BG so the inference slot keeps being used.
  R5. When the PRIMARY completes / fails / is cancelled, the next task is
      promoted to PRIMARY: the oldest RUNNING_BG task first, else the oldest
      QUEUED task (FIFO head).
  R6. A manually bound TUI session (mode B) counts as the primary: while it
      is busy, background tasks are gated off; while it waits for approval,
      they may run.
"""

from .gate import GatePolicy
from .runner import RunnerManager
from .store import Store


class Scheduler:
    def __init__(self, store: Store, gate: GatePolicy, runners: RunnerManager,
                 settings: dict, log=print):
        self.store = store
        self.gate = gate
        self.runners = runners
        self.settings = settings
        self.log = log

    def tick(self) -> None:
        self._promote_if_slot_free()
        self._advance_bg()
        self._ensure_runners()

    # ------------------------------------------------------------------ R5/R6
    def _promote_if_slot_free(self) -> None:
        if self.store.active_primary() is not None:
            return
        if self.store.bound_session():
            return  # mode B: the bound TUI session is the primary
        promoted = self.store.promote_next_primary()
        if promoted:
            self.log(f"[scheduler] promoted task #{promoted.id} -> PRIMARY "
                     f"({promoted.title[:40]})")

    # --------------------------------------------------------------- R2/R3/R4
    def _advance_bg(self) -> None:
        """Start (or skip to) a background task while the gate is open.

        The gate is open when the PRIMARY is WAITING_APPROVAL (or there is no
        primary / the bound TUI waits). If a RUNNING_BG task already exists it
        keeps the slot; if the whole BG chain is stuck in WAITING_APPROVAL and
        bg_permission_skip is on, the next QUEUED task takes over the slot."""
        ok, _reason = self.gate.bg_allowed()
        if not ok:
            return
        if self.store.runnable_bg() is not None:
            return
        chain = self.store.active_bg_chain()
        if chain and not self.settings.get("scheduler", {}).get(
                "bg_permission_skip", True):
            return  # all waiting for approval and skipping is disabled
        nxt = self.store.oldest_queued()
        if nxt is not None:
            self.store.start_bg(nxt.id)
            self.log(f"[scheduler] started background task #{nxt.id} "
                     f"({nxt.title[:40]}) - primary slot is idle/blocked")

    # ---------------------------------------------------------------------- R1
    def _ensure_runners(self) -> None:
        for t in self.store.tasks_needing_runner():
            self.runners.ensure(t)

    # ---------------------------------------------------------------- display
    def gate_status(self) -> str:
        primary = self.store.active_primary()
        if primary is None:
            bound = self.store.bound_session()
            if bound:
                return f"bound-TUI:{bound}"
            return "no-primary"
        if primary.status == "WAITING_APPROVAL":
            return f"primary#{primary.id}-WAITING_APPROVAL(bg-allowed)"
        return f"primary#{primary.id}-ACTIVE(bg-gated)"