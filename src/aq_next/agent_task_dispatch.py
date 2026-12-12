"""Durable dispatch of read-only research tasks for one owned profile."""

from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, wait as wait_futures
from contextlib import nullcontext
from contextvars import ContextVar, copy_context
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
import threading
from time import monotonic
from typing import Any, Callable, Mapping, Sequence
from uuid import uuid4

from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.research.team import V2_ROLE_SPECS
from aq_next.unified_memory import ROLE_KEYS


_TEAM = re.compile(
    r"研究|深度分析|多角色|多代理|多智能体|团队分析|分析|选股|筛选|执行卡|复盘|"
    r"\b(?:research|analy[sz]\w*|analysis|multi[- ](?:role|agent)|stock screen\w*|screen stocks|"
    r"execution card|post[- ]market review|retrospective)\b", re.I,
)
_FAST = re.compile(
    r"行情|股价|现价|最新价|价格|报价|涨跌|持仓|余额|可用资金|可用现金|自选|记忆|提醒|"
    r"\b(?:quotes?|prices?|positions?|holdings|balances?|cash|watchlist|memory|reminders?)\b", re.I,
)
_ACTIVE = {"QUEUED", "RUNNING"}
_RETAIN = 100
_WRITE_FORBIDDEN = "SUBAGENT_WRITE_FORBIDDEN"
_WRITE_RECEIPTS = {"order_submitted", "ledger_written", "write_receipts"}
_WRITE_SWITCHES = {"broker_enabled", "live_enabled", "direct_execute"}
_Progress = Callable[..., bool | None]
_Runner = Callable[[dict, threading.Event, _Progress], Mapping[str, Any]]
_DISPATCH_WORKER = ContextVar("dispatch_worker", default=None)


def classify_route_mode(message: str) -> str:
    """Use the fast route for recognized simple requests, with research taking precedence."""
    return "fast_tool" if _FAST.search(message) and not _TEAM.search(message) else "dispatched_team"


def v2_research_roles() -> tuple[dict[str, Any], ...]:
    """Export detached copies of the frozen v2 specifications."""
    return tuple({**asdict(spec), "read_only": True} for spec in V2_ROLE_SPECS)


def assert_subagent_read_only_result(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate the exact JSON data that can cross the role-result boundary."""
    if not isinstance(payload, Mapping):
        raise TypeError("研究角色必须返回映射")
    if contains_sensitive_home_text(payload):
        raise ValueError("研究结果包含敏感内容")
    result = json.loads(json.dumps(dict(payload), allow_nan=False))
    pending = [result]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            for key, item in value.items():
                name = key.strip().casefold()
                if name in _WRITE_RECEIPTS or (name in _WRITE_SWITCHES and item is not False):
                    raise ValueError(_WRITE_FORBIDDEN)
                pending.extend((key, item))
        elif isinstance(value, list):
            pending.extend(value)
        elif isinstance(value, str):
            if value.strip().casefold() in _WRITE_RECEIPTS:
                raise ValueError(_WRITE_FORBIDDEN)
            if contains_sensitive_home_text(value):
                raise ValueError("研究结果包含敏感内容")
    return result


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _error(exc: Exception) -> str:
    if isinstance(exc, ValueError) and exc.args == (_WRITE_FORBIDDEN,):
        return _WRITE_FORBIDDEN
    if isinstance(exc, LocalSandboxError):
        return exc.code
    return type(exc).__name__


def dispatch_progress_reply(root, task_id, *, profile_lease=None):
    task = dispatch_snapshot(root, task_id, profile_lease=profile_lease)
    response = {"kind": "STATUS", "read_only": True}
    if task is None:
        return {**response, "summary": f"未找到派发任务 {task_id}。"}
    result = task.get("result") or {}
    summary = result.get("summary") or result.get("weixin_brief") or result.get("reply") or task.get("error") or "暂无摘要"
    artifacts = [entry["card"]["card_id"] for entry in result.get("execution_cards") or ()]
    artifacts = artifacts or result.get("artifacts") or result.get("report_refs") or []
    quality = task.get("research_status") or (research_status_for_result(result) if result else None)
    if quality in ("DEGRADED", "FAILED"):
        summary = f"研究状态：{quality}（{'降级' if quality == 'DEGRADED' else '失败'}）\n{summary}"
    if result.get("quant_fallback"):
        summary = f"量化降级：已使用量化兜底结果。\n{summary}"
    return {**response, "dispatch_task_id": task_id, "summary": (
        f"{task_id} · 状态 {task['status']} · 阶段 {task['stage']} · 进度 {task['progress']}%\n"
        f"{summary}" + (f"\n产物：{artifacts}" if artifacts else ""))}


def research_status_for_result(result):
    status = result.get("research_status")
    if status in ("COMPLETED", "DEGRADED", "FAILED"):
        return status
    status = result.get("status")
    if status == "DEGRADED" or result.get("degraded") or result.get("quant_fallback") or result.get("model_failure"):
        return "DEGRADED"
    if status not in (None, "SUCCESS", "ANSWERED", "COMPLETED"):
        return "FAILED"
    run = result.get("run") or {}
    decision = run.get("decision") or {}
    return "FAILED" if run.get("synth_failed") or decision.get("structured_parsed") is False else "COMPLETED"


def _close_role_trace(row, status, detail):
    return [
        {**entry, "status": status, "finished_at": _now(), "error_detail": detail,
         "elapsed_ms": max(0, int((datetime.now(timezone.utc)
                                  - datetime.fromisoformat(entry["started_at"])).total_seconds() * 1000))}
        if entry["status"] == "RUNNING" else entry for entry in row.get("role_trace", ())
    ]


def _read_dispatch_tasks(path):
    assert_owned_directory(path.parent, allow_missing=True)
    if assert_regular_owned_file(path, allow_missing=True) is None:
        return {}
    return {row["task_id"]: row for row in json.loads(path.read_text(encoding="utf-8"))}


class AgentTaskDispatchCenter:
    """One writer per profile. Close signals cooperative cancellation of active runners."""

    def __init__(self, profile_root: Path, *, max_workers: int = 2, profile_lease=None):
        self._path = Path(profile_root).absolute() / "workspace" / "dispatch_tasks.json"
        self._profile_lease = profile_lease
        self._changed = threading.Condition()
        self._events: dict[str, threading.Event] = {}
        self._futures: set[Future] = set()
        self._role_threads: set[threading.Thread] = set()
        self._closed = False
        self._tasks = _read_dispatch_tasks(self._path)
        self._interrupted = [row for row in self._tasks.values() if row["status"] in _ACTIVE]
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="agent-dispatch")

    def recover_interrupted(self):
        with self._changed:
            if self._interrupted:
                self._commit(*(self._recover_task(row) for row in self._interrupted))
                self._interrupted.clear()

    def _recover_task(self, row):
        from aq_next.execution_card import read_execution_card, render_weixin_brief

        failed = dict(row, status="FAILED", error="派发中心中断", research_status="FAILED",
                      role_trace=_close_role_trace(row, "FAILED", "派发中心中断"), updated_at=_now())
        if row["stage"] != "publishing":
            return failed
        if (row.get("result") or {}).get("execution_cards"):
            return dict(row, status="COMPLETED", stage="completed", progress=100,
                        research_status=research_status_for_result(row["result"]), updated_at=_now())
        directory = self._path.parent / "symbols"
        cards = []
        for ref in row.get("publication", ()):
            stem = f"{ref['symbol']}_card_{ref['card_id']}"
            if not re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)_card_CARD-[A-F0-9]{8}", stem):
                raise ValueError("执行卡归档标识无效")
            if not (directory / f"{stem}.json").exists():
                continue
            card = read_execution_card(self._path.parent.parent, symbol=ref["symbol"], card_id=ref["card_id"])
            if card.get("task_id") != row["task_id"]:
                raise ValueError("执行卡归档与派发任务不一致")
            paths = {}
            for suffix in ("json", "md", "html"):
                path = directory / f"{stem}.{suffix}"
                if path.exists():
                    assert_regular_owned_file(path)
                    paths[suffix] = str(path)
            cards.append({"card": card, "paths": paths, "disagreements": ref["disagreements"]})
        if cards:
            failed["result"] = assert_subagent_read_only_result({
                "execution_cards": cards, "research_status": "FAILED", "degraded": True,
                "research_detail": "派发中心中断，已找回归档执行卡，发布未确认完成。",
                "weixin_brief": "\n\n".join(render_weixin_brief(entry["card"]) for entry in cards),
            })
        return failed

    def _commit(self, *updates: dict) -> None:
        tasks = {**self._tasks, **{row["task_id"]: row for row in updates}}
        active = {key for key, row in tasks.items() if row["status"] in _ACTIVE}
        finished = sorted(
            (row for row in reversed(tasks.values()) if row["status"] not in _ACTIVE),
            key=lambda row: row["updated_at"], reverse=True,
        )
        retained = active | {row["task_id"] for row in finished[:_RETAIN]}
        tasks = {key: row for key, row in tasks.items() if key in retained}
        raw = json.dumps(list(tasks.values()), ensure_ascii=False, allow_nan=False).encode("utf-8")
        lease = self._profile_lease
        with lease.commit_operation() if lease is not None else nullcontext():
            self._write_verified(raw)
        self._tasks = tasks
        self._changed.notify_all()

    def _write_verified(self, raw: bytes) -> None:
        assert_owned_directory(self._path.parent, allow_missing=True)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with NamedTemporaryFile(dir=self._path.parent, prefix=".dispatch-", delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            assert_regular_owned_file(temporary)
            assert_regular_owned_file(self._path, allow_missing=True)
            os.replace(temporary, self._path)
            temporary = None
            assert_regular_owned_file(self._path)
            if self._path.read_bytes() != raw:
                raise OSError("派发任务写入后读回不一致")
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def submit_task(
        self, *, goal: str, kind: str = "deep_research", symbols: Sequence[str] = (),
        role_key: str = "researcher", origin_channel: str = "desktop", runner: _Runner,
        sync: bool = False, risk_budget_pct=None,
    ) -> dict:
        symbols = list(symbols)
        if role_key not in ROLE_KEYS or any(map(contains_sensitive_home_text, (goal, kind, origin_channel, *symbols))):
            raise ValueError("任务角色或内容无效")
        with self._changed:
            if self._closed:
                raise RuntimeError("派发中心已关闭")
            self.recover_interrupted()
            task_id = f"DISP-{uuid4().hex[:8].upper()}"
            while task_id in self._tasks:
                task_id = f"DISP-{uuid4().hex[:8].upper()}"
            now = _now()
            row = dict(task_id=task_id, goal=goal, kind=kind, symbols=symbols, role_key=role_key,
                       origin_channel=origin_channel, status="QUEUED", progress=0, stage="queued",
                       result=None, error=None, research_status=None, role_trace=[], created_at=now, updated_at=now)
            if risk_budget_pct is not None:
                row["risk_budget_pct"] = risk_budget_pct
            event = threading.Event()
            self._commit(row)
            self._events[task_id] = event
            self._futures = {future for future in self._futures if not future.done()}
            if not sync:
                self._futures.add(self._executor.submit(self._run, row, event, runner))
                return deepcopy(row)
            future = Future()
            self._futures.add(future)
        try:
            return self._run(row, event, runner)
        finally:
            future.set_result(None)

    def _run(self, submitted: dict, event: threading.Event, runner: _Runner) -> dict:
        token = _DISPATCH_WORKER.set(self)
        try:
            return self._run_task(submitted, event, runner)
        finally:
            _DISPATCH_WORKER.reset(token)

    def _run_task(self, submitted: dict, event: threading.Event, runner: _Runner) -> dict:
        task_id = submitted["task_id"]

        def report_progress(stage: str, progress: int, *, role_record=None, publication=None) -> bool:
            with self._changed:
                row = self._tasks.get(task_id)
                if event.is_set() or row is None or row["status"] != "RUNNING":
                    return False
                if contains_sensitive_home_text(stage):
                    raise ValueError("任务进度包含敏感内容")
                trace = row["role_trace"]
                if publication is not None:
                    row = dict(row, **assert_subagent_read_only_result({"publication": publication}))
                if role_record is not None:
                    entry = assert_subagent_read_only_result(role_record)
                    trace = {item["role_id"]: item for item in trace}
                    trace[entry["role_id"]] = entry
                    trace = list(trace.values())[-len(V2_ROLE_SPECS):]
                self._commit(dict(row, stage=stage, progress=max(row["progress"], min(100, progress)),
                                  role_trace=trace,
                                  updated_at=_now()))
                return True

        try:
            with self._changed:
                if event.is_set():
                    return deepcopy(self._tasks.get(task_id, dict(submitted, status="CANCELLED")))
                running = dict(submitted, status="RUNNING", stage="running", updated_at=_now())
                self._commit(running)
            try:
                lease = self._profile_lease
                with lease.operation() if lease is not None else nullcontext():
                    if event.is_set():
                        return self.get_task(task_id) or dict(running, status="CANCELLED")
                    result = assert_subagent_read_only_result(runner(deepcopy(running), event, report_progress))
                changes = dict(status="COMPLETED", result=result, progress=100,
                               research_status=research_status_for_result(result))
            except Exception as exc:
                changes = dict(status="FAILED", error=_error(exc), research_status="FAILED")
                if isinstance(exc, LocalSandboxError) and not contains_sensitive_home_text(str(exc)):
                    changes["error_detail"] = str(exc)
            with self._changed:
                if event.is_set():
                    return deepcopy(self._tasks.get(task_id, dict(running, status="CANCELLED")))
                row = self._tasks[task_id]
                if row["stage"] == "publishing" and changes["status"] == "FAILED":
                    changes["result"] = self._recover_task(row).get("result")
                if row["stage"] == "publishing" and changes["status"] == "COMPLETED":
                    if result.get("execution_cards"):
                        self._commit(dict(row, result=result, updated_at=_now()))
                    changes["stage"] = "completed"
                final = dict(row, **changes, updated_at=_now())
                self._commit(final)
                return deepcopy(final)
        except Exception as exc:
            # Expose a failed store write to waiters even when the disk cannot be updated.
            with self._changed:
                row = self._tasks.get(task_id)
                if row is not None and row["status"] in _ACTIVE:
                    self._tasks[task_id] = dict(row, status="FAILED", error=_error(exc), updated_at=_now())
                    self._changed.notify_all()
            raise
        finally:
            with self._changed:
                self._events.pop(task_id, None)

    def get_task(self, task_id: str) -> dict | None:
        with self._changed:
            return deepcopy(self._tasks.get(task_id))

    def list_tasks(self, *, status: str | None = None, limit: int = 20) -> list[dict]:
        with self._changed:
            rows = [row for row in reversed(self._tasks.values()) if status is None or row["status"] == status]
            return deepcopy(rows[:max(0, limit)])

    def cancel_task(self, task_id: str) -> dict | None:
        with self._changed:
            self.recover_interrupted()
            row = self._tasks.get(task_id)
            if row is None:
                return None
            if row["status"] not in _ACTIVE or row["stage"] == "publishing":
                reason = "正在发布结果" if row["status"] in _ACTIVE else "任务已结束"
                return dict(deepcopy(row), changed=False, reason=reason)
            row = dict(row, status="CANCELLED", role_trace=_close_role_trace(row, "CANCELLED", "任务已取消"),
                       updated_at=_now())
            self._commit(row)
            self._events[task_id].set()
            return dict(deepcopy(row), changed=True)

    def wait_task(self, task_id: str, timeout: float = 5.0) -> dict | None:
        """Wait for a terminal status and return the latest snapshot on timeout."""
        with self._changed:
            self._changed.wait_for(lambda: self._tasks.get(task_id, {}).get("status") not in _ACTIVE, timeout)
            return deepcopy(self._tasks.get(task_id))

    def _start_role_thread(self, thread: threading.Thread) -> None:
        with self._changed:
            self._role_threads = {worker for worker in self._role_threads if worker.is_alive()}
            thread.start()
            self._role_threads.add(thread)

    def shutdown(self, wait: bool = True, timeout: float = 15.0) -> bool:
        """Cancel active jobs and report whether every runner has exited."""
        deadline = monotonic() + max(0.0, timeout)
        if not self._changed.acquire(timeout=max(0.0, deadline - monotonic()) if wait else 0.0):
            return False
        try:
            self._closed = True
            pending = [dict(row, status="CANCELLED", role_trace=_close_role_trace(row, "CANCELLED", "派发中心关闭"),
                            updated_at=_now())
                       for row in self._tasks.values() if row["task_id"] in self._events
                       and row["status"] in _ACTIVE and row["stage"] != "publishing"]
            lease = self._profile_lease
            if pending:
                if getattr(lease, "lifecycle_state", None) == "CLOSED":
                    self._tasks.update((row["task_id"], row) for row in pending)
                    self._changed.notify_all()
                else:
                    self._commit(*pending)
                for row in pending:
                    self._events.pop(row["task_id"]).set()
            futures = tuple(self._futures)
        finally:
            self._changed.release()
            self._executor.shutdown(wait=False, cancel_futures=True)

        active = [future for future in futures if not future.done()]
        if active and (not wait or wait_futures(active, timeout=max(0.0, deadline - monotonic())).not_done):
            return False
        with self._changed:
            threads = tuple(self._role_threads)
        for thread in threads:
            if wait and thread is not threading.current_thread():
                thread.join(timeout=max(0.0, deadline - monotonic()))
        with self._changed:
            return not any(thread.is_alive() for thread in self._role_threads)

    def close(self) -> None:
        if not self.shutdown():
            raise RuntimeError("AGENT_TASK_DISPATCH_SHUTDOWN_BUSY")


_DISPATCH_CENTERS: dict[Path, AgentTaskDispatchCenter] = {}
_DISPATCH_CENTERS_LOCK = threading.Lock()


def dispatch_snapshot(profile_root: Path, task_id=None, *, profile_lease=None):
    root = Path(profile_root)
    assert_owned_directory(root, allow_missing=True)
    key = root.resolve()
    with _DISPATCH_CENTERS_LOCK:
        center = _DISPATCH_CENTERS.get(key)
        if center is not None:
            lease = center._profile_lease
            if profile_lease is None or lease is None or lease is profile_lease:
                return center.get_task(task_id) if task_id else center.list_tasks()
            if getattr(lease, "lifecycle_state", None) != "CLOSED":
                raise ValueError("派发中心已绑定其他工作区租约")
        rows = _read_dispatch_tasks(key / "workspace" / "dispatch_tasks.json")
        return rows.get(task_id) if task_id else list(reversed(rows.values()))[:20]


def shared_dispatch_center(profile_root: Path, *, profile_lease=None) -> AgentTaskDispatchCenter:
    root = Path(profile_root)
    assert_owned_directory(root, allow_missing=True)
    key = root.resolve()
    with _DISPATCH_CENTERS_LOCK:
        center = _DISPATCH_CENTERS.get(key)
        if center is not None and profile_lease is not None:
            with center._changed:
                lease = center._profile_lease
                if lease is None:
                    center._profile_lease = profile_lease
                elif lease is not profile_lease:
                    if getattr(lease, "lifecycle_state", None) != "CLOSED":
                        raise ValueError("派发中心已绑定其他工作区租约")
                    if not center.shutdown(wait=False):
                        raise RuntimeError("AGENT_TASK_DISPATCH_SHUTDOWN_BUSY")
                    del _DISPATCH_CENTERS[key]
                    center = None
        if center is None:
            center = AgentTaskDispatchCenter(key, profile_lease=profile_lease)
            _DISPATCH_CENTERS[key] = center
        return center


def drain_owned_dispatch_center(profile_root: Path, timeout: float = 15.0, *, profile_lease=None) -> bool:
    key = Path(profile_root).resolve()
    with _DISPATCH_CENTERS_LOCK:
        center = _DISPATCH_CENTERS.get(key)
        if center is None or (profile_lease is not None and center._profile_lease is not None
                              and center._profile_lease is not profile_lease):
            return True
    if not center.shutdown(timeout=timeout):
        return False
    with _DISPATCH_CENTERS_LOCK:
        if _DISPATCH_CENTERS.get(key) is center:
            del _DISPATCH_CENTERS[key]
    return True


def close_dispatch_center(profile_root: Path, *, profile_lease=None) -> None:
    if not drain_owned_dispatch_center(profile_root, profile_lease=profile_lease):
        raise RuntimeError("AGENT_TASK_DISPATCH_SHUTDOWN_BUSY")


def start_dispatch_thread(thread: threading.Thread) -> None:
    center = _DISPATCH_WORKER.get()
    if center is None:
        thread.start()
    else:
        center._start_role_thread(thread)


def _run_role(runner: Callable, context: dict, cancel_event: threading.Event,
              timeout: float) -> dict | None:
    result = Future()
    role_cancel = threading.Event()
    center = _DISPATCH_WORKER.get()

    def invoke() -> None:
        try:
            lease = center._profile_lease if center is not None else None
            with lease.operation() if lease is not None else nullcontext():
                result.set_result(assert_subagent_read_only_result(runner(context, role_cancel)))
        except Exception as exc:
            result.set_exception(exc)

    deadline = monotonic() + timeout
    thread = threading.Thread(target=copy_context().run, args=(invoke,), daemon=True)
    start_dispatch_thread(thread)
    try:
        while not cancel_event.is_set():
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            if wait_futures((result,), timeout=min(remaining, 0.05)).done:
                return result.result()
        return None
    finally:
        role_cancel.set()


def run_v2_team_stages(
    *, symbols: Sequence[str], goal: str, role_runners: Mapping[str, Callable],
    cancel_event: threading.Event, report_progress: _Progress, role_timeout_seconds: float = 30.0,
    research_context: Mapping[str, Any] | None = None, report_role=None,
) -> dict:
    """A runner receives (context, role_cancel_event) with available dependency results."""
    results: dict[str, dict] = {}
    errors: dict[str, str] = {}
    trace = []
    for index, spec in enumerate(V2_ROLE_SPECS):
        if cancel_event.is_set():
            break
        role_id = spec.role_id
        progress = index * 100 // len(V2_ROLE_SPECS)
        started = monotonic()
        record = dict(role_id=role_id, status="RUNNING", depends_on=list(spec.depends_on),
                      started_at=_now(), finished_at=None, elapsed_ms=None, summary="",
                      evidence_refs=[], tool_trace_summary=[], error_detail=None)
        if report_role is None:
            report_progress(role_id, progress)
        else:
            report_role(role_id, progress, role_record=record)
        runner = role_runners.get(role_id)
        # Partially scoped results remain available but are also a dependency gap.
        context = dict(symbols=list(symbols), goal=goal, role_id=role_id,
                       role_results=deepcopy({key: results[key] for key in spec.depends_on if key in results}),
                       missing_roles=[key for key in spec.depends_on if key not in results or key in errors])
        if research_context is not None:
            context["research"] = deepcopy(research_context)
        output = {}
        error_detail = None
        try:
            if runner is None:
                raise LocalSandboxError("未提供角色执行器")
            output = _run_role(runner, context, cancel_event, role_timeout_seconds) or {}
            if output.get("error_detail"):
                error_detail = output["error_detail"]
                errors[role_id] = output["detail"]
            if not cancel_event.is_set() and (not error_detail or output.get("by_symbol")):
                results[role_id] = {key: value for key, value in output.items() if key != "tool_trace"}
        except Exception as exc:
            errors[role_id] = _error(exc)
            error_detail = (str(exc) if isinstance(exc, LocalSandboxError)
                            else "角色在规定时间内未完成，请稍后重试。" if isinstance(exc, TimeoutError)
                            else errors[role_id])
        views = [_pipeline_role_view(output, symbol, len(symbols) == 1) for symbol in symbols]
        summary = "｜".join(str(view["rationale"]) for view in views if view.get("rationale"))
        record = {**record, "status": ("CANCELLED" if cancel_event.is_set() else
                                       "DEGRADED" if error_detail and output.get("by_symbol") else
                                       "FAILED" if error_detail else "COMPLETED"),
                  "finished_at": _now(), "elapsed_ms": int((monotonic() - started) * 1000),
                  "summary": summary[:480] or ("已核对行情来源与证据缺口" if role_id == "evidence_service" and not error_detail else ""),
                  "evidence_refs": [item for view in views for item in _pipeline_items(view.get("evidence_refs"))][:16],
                  "tool_trace_summary": output.get("tool_trace", [])[:12], "error_detail": error_detail}
        trace.append(record)
        if report_role is not None:
            report_role(role_id, progress, role_record=record)
    return dict(role_results=results, missing_roles=[spec.role_id for spec in V2_ROLE_SPECS
                                                     if spec.role_id not in results or spec.role_id in errors],
                role_errors=errors, role_trace=trace, cancelled=cancel_event.is_set())


_CARD_DIRECTIONS = {"BUY": "BUY", "ADD": "BUY", "SELL": "SELL", "REDUCE": "SELL",
                    "EXIT": "SELL", "HOLD": "HOLD", "WATCH": "WATCH"}


def _pipeline_market_row(symbol, quote_fetcher, bars_fetcher, *, context=None):
    from aq_next.data.freshness import assess_market_freshness
    from aq_next.quant_toolkit import (
        _number, compute_technical_indicators, daily_bar_freshness, evaluate_fundamentals_and_events, evaluate_holding_radar,
    )

    errors = {}
    try:
        quote = quote_fetcher(symbol) or {}
        if quote.get("ok") is False:
            errors["quote"] = "行情不可用"
            quote = {}
        elif quote.get("symbol", symbol) != symbol:
            raise ValueError("行情标的不匹配")
    except Exception as exc:
        errors["quote"], quote = _error(exc), {}
    try:
        daily = quote if quote.get("bar_interval") == "1d" and "bars" not in (context or {}) else bars_fetcher(symbol)
        if not isinstance(daily, Mapping):
            daily = {"bars": daily}
        if daily.get("ok") is False or daily.get("symbol", symbol) != symbol or (
            (daily.get("interval") or daily.get("bar_interval") or "1d") != "1d"
        ):
            raise ValueError("日线标的、周期或状态无效")
        bars = [bar for bar in daily.get("bars") or () if bar.get("completion_status") != "UNFINISHED"]
        technical = compute_technical_indicators(bars)
        if not bars:
            errors["bars"] = "缺少日线"
    except Exception as exc:
        errors["bars"], daily, bars = _error(exc), {}, []
        technical = compute_technical_indicators(bars)
    layers = (daily.get("snapshot") or {}, daily, quote.get("snapshot") or {}, quote, context or {})
    snapshot = {}
    risks = set()
    for layer in layers:
        snapshot.update({key: value for key, value in layer.items() if value is not None and value != ""})
        risks.update(evaluate_fundamentals_and_events(layer)["risk_flags"])
    if risks:
        snapshot["risk_flags"] = sorted(risks)
    basics = evaluate_fundamentals_and_events(snapshot)
    name = snapshot.get("name") or ""
    daily_freshness = daily_bar_freshness(bars, daily.get("source"), daily.get("daily_freshness") or daily.get("freshness"))
    daily_source = daily_freshness["source"]
    quote_price = _number(quote.get("price"))
    freshness = assess_market_freshness(
        source=quote.get("source") if quote_price and quote_price > 0 else None,
        observed_at=quote.get("observed_at") or quote.get("as_of"), max_age_seconds=120,
    )
    supplied = quote.get("freshness") or {}
    if freshness["freshness_status"] == "FRESH" and supplied.get("freshness_status") in {"STALE", "UNKNOWN"}:
        freshness["freshness_status"] = supplied["freshness_status"]
    radar = evaluate_holding_radar(symbol, bars, name=name, position=snapshot.get("position"),
                                   snapshot=snapshot, source=daily_source,
                                   observed_at=daily_freshness["observed_at"], freshness=daily_freshness)
    if snapshot.get("risk_flags") is None:
        basics["risk_flags"] = basics["risk_flags"] or None
    return {**technical, **basics, "symbol": symbol, "name": radar["name"],
            "source": daily_source, "as_of": daily_freshness["observed_at"],
            "holding_radar": radar, "quote_price": quote_price if quote_price and quote_price > 0 else None,
            "quote_freshness": freshness, "daily_freshness": daily_freshness, "market_errors": errors}


def _pipeline_role_view(output, symbol, single_symbol):
    """Select a symbol's output from a role runner's JSON result."""
    scoped = output.get("by_symbol")
    if scoped is not None:
        view = scoped.get(symbol) if isinstance(scoped, dict) else None
        return view if isinstance(view, dict) else {}
    if output.get("symbol"):
        return output if output["symbol"] == symbol else {}
    instrument_id = f"CN.{symbol[-2:]}.{symbol[:6]}"
    for key in ("items", "intents"):
        items = output.get(key)
        if isinstance(items, list):
            matching = [item for item in items if isinstance(item, dict) and (
                item.get("symbol") == symbol or item.get("instrument_id") == instrument_id
            )]
            if matching:
                return matching[0]
    if "instrument_id" in output or "items" in output or "intents" in output:
        return output if output.get("instrument_id") == instrument_id else {}
    return output if single_symbol else {}


def _pipeline_items(value):
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value] if value else []


def run_configured_quant_dispatch(task, cancel, report, *, sandbox, team, runtime, memory=None, payload=None):
    """Bind the same read-only six-stage runner for desktop and model-dispatched research."""
    from aq_next.local_sandbox_paper import chat_projection
    from aq_next.quant_toolkit import _FUNDAMENTAL_NUMBERS
    from aq_next.sandbox_agent_runtime import (
        _agent_quote_fetcher, _failure, parse_dispatch_role_reply, run_configured_sandbox_agent_turn,
    )

    with chat_projection():
        account = sandbox.status()
    if not account["enabled"]:
        raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先在桌面开启本地沙盒，再发起研究。")
    settings = team.status()
    autopilot = settings["autopilot"]
    specs = {spec.role_id: spec for spec in V2_ROLE_SPECS}
    evidence_fields = {"symbol", "name", "as_of", "source", "missing_fields", "risk_flags", "market_errors"}
    projections = {"fundamental_analyst": evidence_fields | set(_FUNDAMENTAL_NUMBERS) | {"sector", "is_st"},
                   "news_announcement_analyst": evidence_fields}

    def role_runner(context, signal):
        spec = specs[context["role_id"]]
        context.pop("goal")
        if fields := projections.get(spec.role_id):
            context["research"] = {
                "market": [{key: row[key] for key in row.keys() & fields} for row in context["research"]["market"]],
                "screens": {},
            }
        else:
            for row in context["research"]["market"]:
                row["holding_radar"].pop("position", None)
        turn = run_configured_sandbox_agent_turn(
            f"{spec.label}：{spec.responsibility}\n研究目标：{task['goal']}",
            sandbox_store=sandbox, team_store=team, runtime=runtime,
            payload={**(payload or {}), "channel": task.get("origin_channel", "desktop")},
            read_only=True, allow_proposals=False, task_mode="research", unified_memory=memory,
            role_key=spec.role_id, cancel_event=signal, research_context=context,
        )
        trace = [{key: item[key] for key in ("tool", "ok", "summary", "news_evidence", "qualified_news_symbols")
                  if key in item}
                 for item in turn.get("tool_trace", ())][:12]
        if turn["status"] != "SUCCESS":
            return {"detail": turn["detail"], "error_detail": turn["reply"], "tool_trace": trace}
        views = turn.get("by_symbol")
        if views is None:
            views = parse_dispatch_role_reply(
                turn.get("reply"), context["symbols"], role_key=spec.role_id,
                resolve_mentions=team._directory.extract_mentions_from_text,
            )
        output = {"by_symbol": views, "tool_trace": trace}
        if missing := [symbol for symbol in context["symbols"] if symbol not in views]:
            output.update(detail="AGENT_INVALID_RESPONSE", error_detail=(
                "未取得有效的逐票结构化观点（" + "、".join(missing) + "）。"
                + _failure("AGENT_INVALID_RESPONSE")["reply"]
            ))
        for row in context["research"]["market"]:
            view = views.get(row["symbol"])
            if view is None:
                continue
            if spec.role_id == "fundamental_analyst" and not any(
                    row.get(key) is not None for key in ("revenue_yoy_pct", "net_profit_yoy_pct", "pe_ttm", "pb")):
                view["evidence_gap"] = "缺少可核验的基本面数据。"
            elif spec.role_id == "news_announcement_analyst":
                refs = list(dict.fromkeys(ref for item in trace
                                          for ref in item.get("news_evidence", {}).get(row["symbol"], ())))
                view["evidence_refs"] = refs
                if not any(row["symbol"] in item.get("qualified_news_symbols", ()) for item in trace):
                    view["evidence_gap"] = "缺少可核验的新闻公告或发布时间；可补充数据后重新研判。"
        if not output.get("error_detail") and (gap := next((view["evidence_gap"] for view in views.values()
                                                           if "evidence_gap" in view), None)):
            output.update(detail="AGENT_EVIDENCE_UNAVAILABLE", error_detail=gap)
        return output

    bars_fetcher = runtime.get("research_bars_fetcher")
    if bars_fetcher is None and runtime.get("allow_network_quotes") is False:
        bars_fetcher = lambda _: []
    result = run_quant_team_pipeline(
        runtime["profile_root"], symbols=task["symbols"], goal=task["goal"], role_runners=role_runner,
        quote_fetcher=_agent_quote_fetcher(runtime, runtime.get("pingan_client")), bars_fetcher=bars_fetcher,
        account_equity=account["total_equity"], available_cash=account["available_cash"],
        max_position_pct=autopilot["max_position_pct"],
        risk_budget_pct=task.get("risk_budget_pct", autopilot.get("risk_budget_pct")),
        position_values={row["symbol"]: row["market_value"] for row in account["positions"]},
        task_id=task["task_id"], cancel_event=cancel, report_progress=report, report_role=report,
        begin_publish=lambda refs: report("publishing", 90, publication=refs),
    )
    result["model_routing_mode"] = settings["model_routing_mode"]
    return result


def run_quant_team_pipeline(
    profile_root, *, symbols, goal, quote_fetcher=None, bars_fetcher=None, role_runners=None,
    account_equity=None, available_cash=None, risk_budget_pct=None, max_position_pct=None,
    position_values=None, task_id=None, cancel_event=None, report_progress=None, report_role=None,
    memory_writer=None, begin_publish=None,
) -> dict:
    """Run research and archive local cards. A callable shares one model runner.

    A mapping binds runners by V2 role ID. Runners receive (context, cancel_event)
    and can return symbol-scoped results as by_symbol. Fetchers take one symbol.
    The optional memory writer receives one conclusion and counter-evidence record per card.
    """
    from aq_next.ashare_symbol_resolver import normalize_ashare_code_or_symbol
    from aq_next.data.silent_quote_pool import fetch_quote_silent_failover
    from aq_next.execution_card import archive_execution_card, build_execution_card, render_weixin_brief
    from aq_next.market_terminal import MarketTerminal
    from aq_next.strategy_presets import StrategyPresetStore
    from aq_next.unified_memory import write_workspace_note

    if isinstance(symbols, str):
        raise ValueError("请提供 A 股标的列表")
    symbols = list(dict.fromkeys(normalize_ashare_code_or_symbol(symbol) for symbol in symbols))
    if not symbols or None in symbols or not isinstance(goal, str) or not goal.strip() or contains_sensitive_home_text(goal):
        raise ValueError("研究目标或 A 股标的无效")
    profile_root = Path(profile_root)
    cancel_event = cancel_event or threading.Event()
    report = report_progress or (lambda *_: None)
    result = {"ok": False, "cancelled": False, "market": [], "screens": {}, "execution_cards": [],
              "weixin_brief": "", "memory": []}
    run_id = task_id or f"RUN-{uuid4().hex[:8].upper()}"

    def cancelled():
        result["cancelled"] = cancel_event.is_set()
        return result["cancelled"]

    if bars_fetcher is None:
        terminal = MarketTerminal()

        def bars_fetcher(symbol):
            return terminal.read(symbol, interval="1d", limit=120, provider_id="AKSHARE")

    report("market_and_quant", 0)
    for symbol in symbols:
        if cancelled():
            return result
        result["market"].append(_pipeline_market_row(symbol, quote_fetcher or fetch_quote_silent_failover, bars_fetcher))
    if cancelled():
        return result
    store = StrategyPresetStore(profile_root)
    result["screens"] = store.run_active_presets(result["market"])
    result["active_preset_ids"] = list(result["screens"])
    result["model_routing_mode"] = "single" if callable(role_runners) else "per_role" if role_runners else None
    runners = ({spec.role_id: role_runners for spec in V2_ROLE_SPECS if spec.role_id != "evidence_service"}
               if callable(role_runners) else dict(role_runners or {}))

    def evidence_service(context, _cancel):
        return {"by_symbol": {row["symbol"]: {"market_errors": row["market_errors"],
                                             "missing_fields": row["missing_fields"],
                                             "evidence_refs": [data["source"] for data in (
                                                 row["quote_freshness"], row["daily_freshness"]
                                             ) if data["source"]],
                                             "quote_freshness": row["quote_freshness"],
                                             "daily_freshness": row["daily_freshness"]}
                              for row in context["research"]["market"]}}

    runners.setdefault("evidence_service", evidence_service)
    def report_role_progress(stage, progress, *, role_record):
        report_role(stage, 25 + progress // 2, role_record=role_record)

    team = run_v2_team_stages(
        symbols=symbols, goal=goal, role_runners=runners, cancel_event=cancel_event,
        report_progress=lambda stage, progress: report(stage, 25 + progress // 2),
        research_context={"market": result["market"], "screens": result["screens"]},
        report_role=report_role_progress if report_role is not None else None,
    )
    result.update(team)
    if cancelled():
        return result

    report("execution_card_and_memory", 80)
    briefs = []
    prepared = []
    research_states = []
    role_details = {entry["role_id"]: entry["error_detail"] for entry in team["role_trace"]}
    for row in result["market"]:
        if cancelled():
            return result
        symbol, radar = row["symbol"], row["holding_radar"]
        views = {}
        for role, output in team["role_results"].items():
            view = _pipeline_role_view(output, symbol, len(symbols) == 1)
            if view:
                views[role] = view
        synthesis = views.get("synthesizer", {})
        reviewer = views.get("counter_reviewer", {})
        opinions = {role: _CARD_DIRECTIONS.get(str(view.get("direction") or view.get("action")).upper())
                    for role, view in views.items()}
        opinions = {role: opinion for role, opinion in opinions.items() if opinion}
        disagreements = opinions if len(set(map(str, opinions.values()))) > 1 else {}
        counter = (_pipeline_items(reviewer.get("counter_evidence") or reviewer.get("counter_items")
                                   or reviewer.get("items"))
                   + _pipeline_items(synthesis.get("counter_evidence")))
        invalidation = [
            item for view in (synthesis, reviewer, *(view for role, view in views.items()
                                                    if role not in {"synthesizer", "counter_reviewer"}))
            for item in _pipeline_items(view.get("invalidation_conditions"))
        ]
        missing = [spec.label for spec in V2_ROLE_SPECS if spec.role_id not in views]
        evidence_gaps = [view["evidence_gap"] for view in views.values() if view.get("evidence_gap")]
        counter.extend(f"缺少角色证据：{label}" for label in missing)
        counter.extend(evidence_gaps)
        if disagreements:
            counter.append("角色分歧：" + "；".join(f"{role} {opinion}" for role, opinion in disagreements.items()))
        quote, daily = row["quote_freshness"], row["daily_freshness"]
        direction = opinions.get("synthesizer", "WATCH")
        fresh = all(record["freshness_status"] == "FRESH" for record in (quote, daily))
        if not fresh:
            counter.append(f"行情新鲜度：快照 {quote['freshness_status']}，日线 {daily['freshness_status']}")
        reasons = []
        if "synthesizer" not in opinions:
            reasons.append("本次未生成有效策略，先观望不下单。")
        if disagreements:
            reasons.append("角色观点有分歧，先观望。")
        if not fresh:
            reasons.append("行情时点未满足要求，先观望。")
        if reasons:
            direction = "WATCH"
        stop, zone = radar["stop_loss"], radar["buy_zone"]
        if direction == "BUY" and (not zone or stop is None):
            direction = "WATCH"
            reasons.append("量化雷达未给出完整买区和止损，先观望。")
        rationale = " ".join(reasons) or synthesis.get("rationale") or radar["summary_line"]
        research_status = ("FAILED" if not row["bar_count"] or "synthesizer" not in opinions else
                           "DEGRADED" if missing or reasons or evidence_gaps else "COMPLETED")
        research_states.append(research_status)
        cent = Decimal("0.01")
        zone = {key: Decimal(str(value)).quantize(cent) for key, value in zone.items()} if zone else None
        stop = Decimal(str(stop)).quantize(cent) if stop is not None else None
        trigger = zone["high"] if zone else None
        if direction == "BUY" and (not stop or stop >= trigger):
            direction = "WATCH"
            rationale = "量化点位取交易报价单位后无法形成有效止损，先观望。"
            research_status = research_states[-1] = "DEGRADED"
        take_profit = radar["take_profit"]
        freshness = {**quote, "max_age_seconds": 120}
        card = build_execution_card(
            symbol=symbol, name=radar["name"], direction=direction, trigger_price=trigger, trigger_zone=zone,
            stop_loss_price=stop, take_profit_price=take_profit["price"] if take_profit else None,
            trailing_take_profit_pct=(
                take_profit["trailing_distance"] / radar["latest_close"] * 100 if take_profit else None
            ), account_equity=account_equity, available_cash=available_cash, risk_budget_pct=risk_budget_pct,
            max_position_pct=max_position_pct, existing_position_value=(position_values or {}).get(symbol, 0),
            run_id=run_id, task_id=task_id, research_status=research_status,
            rationale=rationale, counter_evidence=counter, invalidation_conditions=invalidation,
            role_views={spec.role_id: views.get(spec.role_id) or {
                "evidence_gap": role_details[spec.role_id] or "本标的未获得角色观点。",
            } for spec in V2_ROLE_SPECS}, technical_snapshot={**radar, "daily_freshness": daily}, freshness=freshness,
            data_sources=[record["source"] for record in (quote, daily) if record["source"]],
            source_chain=[{"label": label, **record} for label, record in (("快照", quote), ("日线", daily))],
        )
        memory = {"card_id": card["card_id"], "symbol": symbol, "goal": goal, "conclusion": rationale,
                  "direction": direction, "counter_evidence": card["counter_evidence"],
                  "invalidation_conditions": card["invalidation_conditions"]}
        prepared.append((card, disagreements, memory))
    references = [{"symbol": card["symbol"], "card_id": card["card_id"], "disagreements": disagreements}
                  for card, disagreements, _ in prepared]
    if cancelled() or (begin_publish is not None and not begin_publish(references)):
        result["cancelled"] = True
        return result
    for card, disagreements, memory in prepared:
        try:
            paths = archive_execution_card(profile_root, card)
            result["execution_cards"].append({"card": card, "disagreements": disagreements,
                                              "paths": {key: str(path) for key, path in paths.items()}})
            briefs.append(render_weixin_brief(card))
            note = json.dumps(memory, ensure_ascii=False, indent=2)
            path = write_workspace_note(profile_root, name=card["card_id"], text=note)
            if json.loads(path.read_text(encoding="utf-8")) != memory:
                raise OSError("研究记忆写入后读回不一致")
        except (OSError, ValueError) as exc:
            if not result["execution_cards"]:
                raise
            result["publication_error"] = {"symbol": card["symbol"], "detail": _error(exc)}
            break
        receipt = {"card_id": card["card_id"], "path": str(path)}
        result["memory"].append(receipt)
        if memory_writer is not None:
            try:
                if memory_writer(deepcopy(memory)) is False:
                    raise ValueError("记忆回调未确认写入")
            except Exception as exc:
                receipt["callback_error"] = _error(exc)
    result["weixin_brief"] = "\n\n".join(briefs)
    result["research_status"] = ("FAILED" if all(state == "FAILED" for state in research_states) else
                                 "DEGRADED" if result.get("publication_error") or
                                 any(state != "COMPLETED" for state in research_states) else "COMPLETED")
    result["degraded"] = result["research_status"] != "COMPLETED"
    if result["degraded"]:
        failed_stage = role_details.get("synthesizer") or next(
            (entry["error_detail"] for entry in team["role_trace"] if entry["status"] == "FAILED"), None,
        ) or next((detail for detail in role_details.values() if detail), None)
        result["research_detail"] = failed_stage or "行情证据或角色结论不完整，请核对数据来源与研报中的缺口。"
    if failed := result.get("publication_error"):
        result["research_detail"] = f"{failed['symbol']} 发布未完成（{failed['detail']}），已保留成功写入的卡。请检查本地工作区。"
    result["ok"] = (result["research_status"] != "FAILED" and not result.get("publication_error")
                    and not any("callback_error" in item for item in result["memory"]))
    if begin_publish is None:
        report("completed", 100)
    return result
