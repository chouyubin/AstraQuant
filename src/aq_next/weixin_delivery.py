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


# Display only stable local classifications, never arbitrary upstream text.
_REPORT_FAILURE_HINTS = {
    "AUTH_INVALID": "核对该模型连接的密钥与权限。",
    "QUOTA_EXHAUSTED": "检查供应商余额或额度。",
    "RATE_LIMITED": "等限流窗口过去后再手动发起。",
    "NETWORK_TIMEOUT": "核对网络和模型服务状态，确认后再发起。",
    "LOCAL_RUNTIME_OFFLINE": "启动模型服务或改用可用连接。",
    "LOCAL_BUDGET_CAP": "查看本地模型用量与预算。",
    "CONTEXT_OVERFLOW": "缩小研究范围或减少输入资料。",
    "SSL_CERT_ERROR": "检查模型服务证书和本机时间。",
    "MODEL_NOT_FOUND": "在模型设置中核对连接和模型名称。",
    "REQUEST_INVALID": "检查模型设置和服务的协议兼容性。",
    "RESPONSE_INVALID": "检查模型输出能力，或改用另一个已授权模型。",
    "UPSTREAM_5XX": "在模型设置中检查供应商服务状态。",
    "RESULT_UNKNOWN": "先查运行回执，不要立即重发。",
    "DISPATCH_FINAL_REQUEST_INVALID": "最终合成请求未发出。请检查模型协议设置。",
    "SCREENING_MODEL_INVALID": "未形成可用候选，请检查模型返回格式。",
    "SCREENING_QUOTE_FAILED": "请检查投研行情来源；本轮没有生成候选。",
    "SOURCE_CIRCUIT_OPEN": "行情服务暂时不可用，请稍后再查。",
    "WEIXIN_BINDING_CHANGED": "请在桌面重新核对微信绑定。",
    "SANDBOX_TASK_INTERRUPTED": "先核对原回执，需要时再手动发起。",
    "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED": "请在桌面核对该研究模型的沙盒授权。",
}

_REPORT_FAILURE_STATUS = {"FAILED", "INTERRUPTED", "ERROR", "TIMEOUT", "BLOCKED"}


def report_failure_hint(run):
    """Project one actionable sentence for a terminal refusal."""
    if run.get("status") not in _REPORT_FAILURE_STATUS:
        return None
    diagnostic = run.get("model_diagnostic") or {}
    attempts = safe_model_attempts(run.get("model_attempts"))
    code = (diagnostic.get("error_code") or (attempts[-1]["error_code"] if attempts else None)
            or run.get("error_code"))
    if isinstance(code, str) and code in _REPORT_FAILURE_HINTS:
        return f"未完成（{code}）：{_REPORT_FAILURE_HINTS[code]}"
    return "未完成：请按任务号查询回执，核对后再决定是否重试。"
