from __future__ import annotations

from dataclasses import replace

from aq_next.contracts import Mode, SessionStatus, SimulationSession, now_iso


class SessionLifecycle:
    def create(self, *, session_id: str, mode: Mode, instrument_id: str, research_run_id: str) -> SimulationSession:
        stamp = now_iso()
        return SimulationSession(session_id, mode, instrument_id, research_run_id, SessionStatus.CREATED, stamp, stamp)

    def start(self, session: SimulationSession) -> SimulationSession:
        if session.status not in (SessionStatus.CREATED, SessionStatus.PAUSED): raise ValueError(f"cannot start session in {session.status}")
        return replace(session, status=SessionStatus.RUNNING, updated_at=now_iso())

    def pause(self, session: SimulationSession) -> SimulationSession:
        if session.status is not SessionStatus.RUNNING: raise ValueError("only RUNNING session can pause")
        return replace(session, status=SessionStatus.PAUSED, updated_at=now_iso())

    def resume(self, session: SimulationSession) -> SimulationSession:
        return self.start(session)

    def stop(self, session: SimulationSession) -> SimulationSession:
        if session.status not in (SessionStatus.RUNNING, SessionStatus.PAUSED): raise ValueError("only active session can stop")
        return replace(session, status=SessionStatus.STOPPED, updated_at=now_iso())

    def reset(self, session: SimulationSession) -> SimulationSession:
        return replace(session, status=SessionStatus.RESET, updated_at=now_iso(), paper_order_ids=(), paper_fill_ids=(), shadow_outcome_ids=())
