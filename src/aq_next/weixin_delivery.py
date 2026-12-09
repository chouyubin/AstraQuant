"""Account-scoped, read-only inspection of Weixin workflow receipts."""
from collections.abc import Mapping
import re

from aq_next.providers.invocation_diagnostics import ModelErrorCode, safe_model_attempts


_TRACE_COMMAND = re.compile(r"/trace(?:\s+#?([A-Fa-f0-9]{16}))?\Z")
_RUN_ID = re.compile(r"[A-F0-9]{16}\Z")
_STATUS = {
    "RUNNING": "运行中", "COMPLETED": "已完成", "FAILED": "失败",
    "INTERRUPTED": "已中断", "MISSED": "漏跑", "QUEUED": "已受理",
}
_STAGE = {"FINAL_SYNTHESIS": "最终报告合成", "TOOL_EXCHANGE": "工具交互", "PREPARE": "模型准备"}
_SAFE_REASON = {item.value for item in ModelErrorCode}


def scheduled_receipt_command(text: str) -> tuple[str, str | None] | None:
    if text.strip() == "/last":
        return "last", None
    if match := _TRACE_COMMAND.fullmatch(text.strip()):
        ref = match[1]
        return "trace", ref.upper() if ref else None
    if text.strip().split(maxsplit=1)[:1] == ["/trace"]:
        return "usage", None
    return None


def format_scheduled_receipt(command, runs):
    kind, requested = command
    if kind == "usage":
        return "用法：/trace 或 /trace #任务号。"
    run = next((row for row in reversed(runs)
                if isinstance(row, Mapping) and isinstance(row.get("run_id"), str)
                and _RUN_ID.fullmatch(row["run_id"]) and (not requested or row["run_id"] == requested)), None)
    if run is None:
        return "当前账户没有对应的定时任务回执。"

    status = _STATUS.get(str(run.get("status")), "状态未知")
    lines = [f"定时任务 #{run['run_id']} · {status}"]
    diagnostic = run.get("model_diagnostic")
    if isinstance(diagnostic, Mapping):
        stage = diagnostic.get("stage")
        code = diagnostic.get("error_code")
        if isinstance(stage, str) and stage in _STAGE and isinstance(code, str) and code in _SAFE_REASON:
            lines.append(f"{_STAGE[stage]}：{code}")
    attempts = safe_model_attempts(run.get("model_attempts"))
    if kind == "last" and len(lines) == 1 and attempts:
        latest = attempts[-1]
        if latest["phase"] == "PREPARE" and latest["error_code"]:
            lines.append(f"模型准备：{latest['error_code']}")
    if kind == "trace":
        for item in attempts[-4:]:
            phase = "调用" if item["phase"] == "DISPATCH" else "准备"
            route = "备模" if item["fallback_used"] else "主模"
            result = item["error_code"] or "完成"
            line = f"{route}{phase} · {result} · {item['latency_ms']}ms"
            if "attempt_id" in item:
                line += f" · {item.get('provider_label', 'unknown')} · {item['attempt_id']}"
            lines.append(line)
        if not attempts and len(lines) == 1:
            lines.append("该任务没有留存模型调用诊断。")
    return "\n".join(lines)


_LOCAL_PATH = re.compile(r"(?i)(?:\b[A-Z]:[\\/]|\\\\[A-Za-z0-9]|(?:^|\s)/(?:home|users|tmp|var|workspace|mnt)/)")


def safe_weixin_run_text(value, fallback):
    from aq_next.home_conversation import contains_sensitive_home_text

    if not isinstance(value, str) or not value.strip() or contains_sensitive_home_text(value) or _LOCAL_PATH.search(value):
        return fallback
    return value
