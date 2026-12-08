"""Run the vendored TradingAgents graph against one immutable AQ snapshot.

The vendor graph owns topology and analyst/debate nodes. Its ordinary data
tools are replaced for the lifetime of the graph with snapshot-bound tools;
there is no yfinance, news, macro, or other network fallback in this path.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import sys
from threading import Lock
from time import monotonic
from typing import Any, Iterator

from aq_next.contracts import ResearchDecision
from aq_next.data.snapshots import Snapshot
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.engine import TradingAgentsResearchAdapter
from aq_next.runtime_paths import resource_root

_GRAPH_SCOPE_LOCK = Lock()
_GRAPH_HTTP_INPUT_BYTES: ContextVar[int | None] = ContextVar(
    "aq_graph_http_input_bytes", default=None,
)


class ControlledGraphError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


class _GraphUsageStore:
    """Bind vendor HTTP receipts to the current configured-model owner policy."""

    def __init__(self, store, *, expected_policy_hash: str, revalidate) -> None:
        self._store = store
        self._expected_policy_hash = expected_policy_hash
        self._revalidate = revalidate

    def __getattr__(self, name: str):
        return getattr(self._store, name)

    def reserve(
        self, grant_id, request_id, payload_hash, worst_case_cost, output_token_limit,
        *, enforce_budget=True, output_token_capacity=None, **kwargs,
    ):
        input_bytes = _GRAPH_HTTP_INPUT_BYTES.get()
        if type(input_bytes) is not int or input_bytes < 0:
            raise ControlledGraphError("GRAPH_INPUT_BYTES_UNAVAILABLE")
        if "input_bytes" in kwargs or "expected_policy_hash" in kwargs:
            raise ControlledGraphError("GRAPH_MODEL_POLICY_BINDING_INVALID")
        try:
            current = self._revalidate()
            if current["policy_hash"] != self._expected_policy_hash:
                raise ControlledGraphError("GRAPH_MODEL_POLICY_STALE")
            if input_bytes > current["max_input_bytes"]:
                raise ControlledGraphError("GRAPH_INPUT_BYTES_LIMIT")
            if output_token_limit > current["max_output_tokens"]:
                raise ControlledGraphError("GRAPH_OUTPUT_TOKENS_LIMIT")
            if enforce_budget is not current["enforce_budget"]:
                raise ControlledGraphError("GRAPH_MODEL_BUDGET_MODE_INVALID")
            return self._store.reserve(
                grant_id, request_id, payload_hash, worst_case_cost, output_token_limit,
                enforce_budget=enforce_budget,
                output_token_capacity=output_token_capacity,
                input_bytes=input_bytes,
                expected_policy_hash=self._expected_policy_hash,
                **kwargs,
            )
        except ControlledGraphError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise ControlledGraphError(f"GRAPH_MODEL_BUDGET_{code}") from exc


def _graph_error_code(error: BaseException) -> str | None:
    """Recover our safe refusal code through the SDK's exception wrapper."""
    from openai import APIStatusError
    from aq_next.research.graph_receipts import GraphReceiptError
    seen = set()
    current = error
    for _ in range(8):
        if id(current) in seen:
            break
        seen.add(id(current))
        if isinstance(current, (ControlledGraphError, GraphReceiptError)):
            return current.code
        if isinstance(current, APIStatusError) and current.status_code == 429:
            return "REMOTE_RATE_LIMITED"
        current = current.__cause__ or current.__context__
        if current is None:
            break
    return None


from langchain_core.callbacks import BaseCallbackHandler


class _GraphCallBudget(BaseCallbackHandler):
    """LangChain guard and account-budget ledger for Graph calls."""

    # LangChain otherwise logs a callback refusal and may continue dispatching.
    raise_error = True

    def __init__(self, maximum: int = 8, *, store=None, grant_id: str | None = None,
                 worst_case_cost=None, output_token_limit: int = 128, run_id: str = "graph",
                 enforce_budget: bool = True, expected_policy_hash: str | None = None) -> None:
        self.maximum = maximum
        self.calls = 0
        self.store = store
        self.grant_id = grant_id
        self.worst_case_cost = worst_case_cost
        self.output_token_limit = output_token_limit
        self.run_id = run_id
        self.enforce_budget = enforce_budget
        self.expected_policy_hash = expected_policy_hash
        self._active: dict[str, str] = {}
        self._lock = Lock()

    def on_llm_start(self, serialized: Any = None, prompts: Any = None, *, run_id=None, **_kwargs: Any) -> None:
        with self._lock:
            if self.calls >= self.maximum:
                raise ControlledGraphError("GRAPH_LLM_CALL_BUDGET_EXCEEDED")
            self.calls += 1
            call_number = self.calls
        if self.store is None:
            return
        request_id = f"{self.run_id}:llm:{call_number}"
        payload_bytes = json.dumps(
            {"serialized": serialized, "prompts": prompts}, default=str, sort_keys=True,
        ).encode()
        payload_hash = hashlib.sha256(payload_bytes).hexdigest()
        try:
            if (type(self.expected_policy_hash) is not str
                    or len(self.expected_policy_hash) != 64):
                raise ControlledGraphError("GRAPH_MODEL_POLICY_OWNER_REQUIRED")
            reservation = self.store.reserve(
                self.grant_id, request_id, payload_hash, self.worst_case_cost, self.output_token_limit,
                enforce_budget=self.enforce_budget,
                output_token_capacity=self.output_token_limit if not self.enforce_budget else None,
                input_bytes=len(payload_bytes),
                expected_policy_hash=self.expected_policy_hash,
            )
            if not reservation.newly_created:
                # A callback cannot replay an entire graph from one LLM receipt.
                # Refuse instead of resending a successful or uncertain call.
                raise ControlledGraphError("GRAPH_MODEL_REQUEST_ALREADY_RECORDED")
            dispatched = self.store.mark_dispatched(self.grant_id, request_id)
            from aq_next.providers.budgeted import ReservationStatus
            if dispatched.status is not ReservationStatus.DISPATCHED:
                raise ControlledGraphError("GRAPH_MODEL_DISPATCH_NOT_AUTHORIZED")
        except ControlledGraphError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise ControlledGraphError(f"GRAPH_MODEL_BUDGET_{code}") from exc
        with self._lock:
            self._active[str(run_id or request_id)] = request_id

    @staticmethod
    def _response_text(response: Any) -> str:
        for generation_group in getattr(response, "generations", []) or []:
            for generation in generation_group or []:
                text = getattr(generation, "text", None)
                if isinstance(text, str) and text.strip():
                    return text
        return "graph call completed"

    @staticmethod
    def _output_tokens(response: Any) -> int:
        usage = getattr(response, "llm_output", None) or {}
        if isinstance(usage, dict):
            raw = usage.get("token_usage", usage)
            if isinstance(raw, dict):
                for key in ("completion_tokens", "output_tokens"):
                    if isinstance(raw.get(key), int) and raw[key] >= 0:
                        return raw[key]
        return 0

    def on_llm_end(self, response: Any, *, run_id=None, **_kwargs: Any) -> None:
        if self.store is None:
            return
        key = str(run_id or "")
        with self._lock:
            request_id = self._active.pop(key, None)
            if request_id is None and len(self._active) == 1:
                active_key, request_id = next(iter(self._active.items()))
                self._active.pop(active_key, None)
        if request_id:
            self.store.finish_success(self.grant_id, request_id, self._response_text(response), self._output_tokens(response))

    def on_llm_error(self, error: BaseException, *, run_id=None, **_kwargs: Any) -> None:
        if self.store is None:
            return
        key = str(run_id or "")
        with self._lock:
            request_id = self._active.pop(key, None)
            if request_id is None and len(self._active) == 1:
                active_key, request_id = next(iter(self._active.items()))
                self._active.pop(active_key, None)
        if request_id:
            code = _graph_error_code(error)
            known_refusal = code in {
                "GRAPH_INPUT_BYTES_LIMIT", "GRAPH_MODEL_REDIRECT_NOT_ALLOWED", "REMOTE_RATE_LIMITED",
            }
            self.store.finish_failure(self.grant_id, request_id, code or "GRAPH_LLM_ERROR", indeterminate=not known_refusal)


def _tool(fn):
    from langchain_core.tools import tool

    if not fn.__doc__:
        fn.__doc__ = "Read only from the immutable AQ research snapshot."
    return tool(fn)


@contextmanager
def _graph_llm_scope(graph_module, *, base_url: str, api_key: str, max_input_bytes: int,
                     timeout_seconds: float = 60.0, max_response_bytes: int = 2_000_000,
                     receipts=None,
                     profile_lease: ProfileLease | None = None):
    """Reuse the vendor HTTP-client hook; bound the complete outgoing body.

    Serialize the existing process-global vendor/tool/environment patch scope
    so concurrent research cannot exchange their endpoints or credentials.
    """
    import httpx
    from urllib.error import HTTPError
    from urllib.request import Request
    from aq_next.providers import budgeted

    if type(max_input_bytes) is not int or max_input_bytes < 1:
        raise ControlledGraphError("GRAPH_INPUT_CAPACITY_INVALID")
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)) or not 0 < timeout_seconds <= 60:
        raise ControlledGraphError("GRAPH_MODEL_TIMEOUT_INVALID")
    expected = httpx.URL(base_url)

    class BoundedTransport(httpx.BaseTransport):
        def handle_request(self, request):
            # Use the same direct socket watchdog and framed, bounded reader
            # as BudgetedModelClient. The SDK remains responsible for parsing.
            deadline = monotonic() + timeout_seconds
            if receipts is not None:
                token = _GRAPH_HTTP_INPUT_BYTES.set(len(request.content))
                try:
                    saved = receipts.prepare(request)
                finally:
                    _GRAPH_HTTP_INPUT_BYTES.reset(token)
                if saved is not None:
                    return httpx.Response(saved["status"],
                        headers={"Content-Type": saved["content_type"]},
                        content=saved["body"].encode("utf-8"), request=request)
            outgoing = Request(str(request.url), data=request.content,
                               headers=dict(request.headers), method=request.method)
            outgoing.add_header("Accept-Encoding", "identity")
            status = 200
            response = None
            try:
                try:
                    response = budgeted._default_opener(outgoing, timeout=timeout_seconds)
                except HTTPError as error:
                    status = error.code
                    response = error
                raw = budgeted._read_bounded_response(response, max_response_bytes, deadline)
                if len(raw) > max_response_bytes:
                    raise ControlledGraphError("GRAPH_RESPONSE_TOO_LARGE")
                headers = dict(getattr(response, "headers", None) or {})
                if str(next((value for key, value in headers.items() if key.lower() == "content-encoding"), "")).lower() not in {"", "identity"}:
                    raise ControlledGraphError("GRAPH_RESPONSE_ENCODING_UNSUPPORTED")
                if receipts is not None:
                    receipts.received(status=status, raw=raw, headers=headers)
                return httpx.Response(status, headers=headers, content=raw, request=request)
            except TimeoutError as error:
                raise ControlledGraphError("GRAPH_MODEL_TIMEOUT") from error
            finally:
                if response is not None:
                    response.close()

    def check_request(request):
        if (request.url.scheme, request.url.host, request.url.port) != (expected.scheme, expected.host, expected.port):
            raise ControlledGraphError("GRAPH_MODEL_REDIRECT_NOT_ALLOWED")
        if len(request.content) > max_input_bytes:
            raise ControlledGraphError("GRAPH_INPUT_BYTES_LIMIT")

    with _GRAPH_SCOPE_LOCK, httpx.Client(event_hooks={"request": [check_request]},
                                        transport=BoundedTransport(),
                                        follow_redirects=False, trust_env=False) as client:
        previous_factory = graph_module.create_llm_client
        checkpoint_module = None
        previous_graph_checkpointer = None
        previous_module_checkpointer = None
        previous_graph_checkpoint_step = None
        previous_module_checkpoint_step = None
        previous_graph_clear_checkpoint = None
        previous_module_clear_checkpoint = None
        memory_class = None
        previous_store_decision = None
        graph_class = None
        previous_log_state = None
        env_names = ("OPENAI_COMPATIBLE_API_KEY", "OPENAI_API_KEY")
        previous_env = {name: os.environ.get(name) for name in env_names}
        graph_checkpointer_patched = False
        module_checkpointer_patched = False
        graph_checkpoint_helpers_patched = False
        module_checkpoint_helpers_patched = False
        memory_patched = False
        graph_log_patched = False

        def bounded_factory(*args, **kwargs):
            kwargs["http_client"] = client
            wrapped = previous_factory(*args, **kwargs)
            if receipts is not None:
                original_get_llm = wrapped.get_llm
                def get_llm():
                    llm = original_get_llm()
                    # Every model effect uses this run's audited HTTP receipt.
                    # A process-global LangChain cache cannot bypass that seam.
                    llm.cache = False
                    return llm
                wrapped.get_llm = get_llm
            return wrapped

        try:
            if receipts is not None and hasattr(graph_module, "get_checkpointer"):
                if type(profile_lease) is not ProfileLease:
                    raise ControlledGraphError("GRAPH_PROFILE_LEASE_REQUIRED")
                from tradingagents.graph import checkpointer as checkpoint_module
                from aq_next.research.graph_checkpoints import (
                    clear_profile_checkpoint,
                    get_profile_checkpointer,
                    profile_checkpoint_step,
                )

                previous_graph_checkpointer = graph_module.get_checkpointer
                previous_module_checkpointer = checkpoint_module.get_checkpointer
                previous_graph_checkpoint_step = graph_module.checkpoint_step
                previous_module_checkpoint_step = checkpoint_module.checkpoint_step
                previous_graph_clear_checkpoint = graph_module.clear_checkpoint
                previous_module_clear_checkpoint = checkpoint_module.clear_checkpoint

                def leased_checkpointer(data_dir, ticker):
                    return get_profile_checkpointer(
                        data_dir, ticker, profile_lease=profile_lease
                    )

                def leased_checkpoint_step(data_dir, ticker, trade_date, signature=""):
                    return profile_checkpoint_step(
                        data_dir,
                        ticker,
                        str(trade_date),
                        signature,
                        profile_lease=profile_lease,
                    )

                def leased_clear_checkpoint(data_dir, ticker, trade_date, signature=""):
                    return clear_profile_checkpoint(
                        data_dir,
                        ticker,
                        str(trade_date),
                        signature,
                        profile_lease=profile_lease,
                    )

                # The vendor graph imported get_checkpointer into its own module at
                # import time, so both references must be patched for this bounded
                # run and restored before another profile can enter.
                graph_module.get_checkpointer = leased_checkpointer
                graph_checkpointer_patched = True
                checkpoint_module.get_checkpointer = leased_checkpointer
                module_checkpointer_patched = True
                graph_module.checkpoint_step = leased_checkpoint_step
                graph_module.clear_checkpoint = leased_clear_checkpoint
                graph_checkpoint_helpers_patched = True
                checkpoint_module.checkpoint_step = leased_checkpoint_step
                checkpoint_module.clear_checkpoint = leased_clear_checkpoint
                module_checkpoint_helpers_patched = True
                graph_class = getattr(graph_module, "TradingAgentsGraph", None)
                if graph_class is not None:
                    previous_log_state = graph_class._log_state

                    def leased_log_state(graph, trade_date, final_state):
                        from tradingagents.dataflows.utils import safe_ticker_component

                        ticker_component = safe_ticker_component(graph.ticker)
                        log_path = (
                            Path(graph.config["results_dir"])
                            / ticker_component
                            / "TradingAgentsStrategy_logs"
                            / f"full_states_log_{trade_date}.json"
                        )
                        with profile_lease.commit_operation():
                            profile_lease.assert_store_path(log_path)
                            return previous_log_state(graph, trade_date, final_state)

                    graph_class._log_state = leased_log_state
                    graph_log_patched = True
                from tradingagents.agents.utils.memory import TradingMemoryLog

                memory_class = TradingMemoryLog
                previous_store_decision = memory_class.store_decision

                def leased_store_decision(memory, *args, **kwargs):
                    path = getattr(memory, "_log_path", None)
                    with profile_lease.commit_operation():
                        if path is not None:
                            profile_lease.assert_store_path(path)
                        return previous_store_decision(memory, *args, **kwargs)

                memory_class.store_decision = leased_store_decision
                memory_patched = True
            graph_module.create_llm_client = bounded_factory
            for name in env_names:
                os.environ[name] = api_key
            yield
        finally:
            graph_module.create_llm_client = previous_factory
            if graph_checkpointer_patched:
                graph_module.get_checkpointer = previous_graph_checkpointer
            if module_checkpointer_patched:
                checkpoint_module.get_checkpointer = previous_module_checkpointer
            if graph_checkpoint_helpers_patched:
                graph_module.checkpoint_step = previous_graph_checkpoint_step
                graph_module.clear_checkpoint = previous_graph_clear_checkpoint
            if module_checkpoint_helpers_patched:
                checkpoint_module.checkpoint_step = previous_module_checkpoint_step
                checkpoint_module.clear_checkpoint = previous_module_clear_checkpoint
            if memory_patched:
                memory_class.store_decision = previous_store_decision
            if graph_log_patched:
                graph_class._log_state = previous_log_state
            for name, value in previous_env.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value


def _snapshot_bars(snapshot: Snapshot, symbol: str, cutoff: str) -> list[dict[str, Any]]:
    instrument = next((item for item in snapshot.instruments if item.symbol == symbol.upper()), None)
    if instrument is None:
        raise ControlledGraphError("GRAPH_INSTRUMENT_NOT_IN_SNAPSHOT")
    end = date.fromisoformat(cutoff)
    bars = [
        bar for bar in snapshot.research_prices
        if bar.instrument_id == instrument.instrument_id and bar.trade_date <= end
    ]
    if not bars:
        raise ControlledGraphError("GRAPH_PRICE_EVIDENCE_MISSING")
    return [
        {
            "date": bar.trade_date.isoformat(), "open": str(bar.open), "high": str(bar.high),
            "low": str(bar.low), "close": str(bar.close), "volume": bar.volume,
            "basis": bar.basis.value, "available_at": bar.available_at.isoformat(),
        }
        for bar in bars[-64:]
    ]


@contextmanager
def _snapshot_tool_scope(snapshot: Snapshot, symbol: str, cutoff: str) -> Iterator[None]:
    """Patch every vendor reference used while constructing the graph.

    TradingAgents keeps tool imports in both ``graph.trading_graph`` and the
    analyst module. Patching only the former leaves the market analyst's
    closure pointing at the vendor's ordinary network route, which defeats
    the immutable-snapshot boundary and can hang on an offline product host.
    """
    import importlib

    from tradingagents.graph import trading_graph as module
    market_module = importlib.import_module("tradingagents.agents.analysts.market_analyst")

    bars = _snapshot_bars(snapshot, symbol, cutoff)
    evidence = f"snapshot={snapshot.snapshot_id};revision={snapshot.revision_id};hash={snapshot.content_hash}"
    instrument = next(item for item in snapshot.instruments if item.symbol == symbol.upper())

    def unavailable(name: str) -> str:
        return f"{name}: UNAVAILABLE_IN_SNAPSHOT; {evidence}; do not infer missing evidence."

    def stock_data(symbol_: str, start_date: str, end_date: str) -> str:
        selected = [row for row in bars if start_date <= row["date"] <= end_date]
        return json.dumps({"source": "AQ_SNAPSHOT", "evidence": evidence, "symbol": symbol_, "bars": selected}, ensure_ascii=False)

    def indicators(symbol_: str, indicator: str, curr_date: str, look_back_days: int = 30) -> str:
        del symbol_, look_back_days
        return json.dumps({"source": "AQ_SNAPSHOT_DERIVED", "evidence": evidence, "indicator": indicator, "as_of": curr_date, "bars": bars[-32:]}, ensure_ascii=False)

    def verified(symbol_: str, curr_date: str, look_back_days: int = 30) -> str:
        del symbol_, look_back_days
        return json.dumps({"source": "AQ_SNAPSHOT", "evidence": evidence, "as_of": curr_date, "bars": bars[-32:]}, ensure_ascii=False)

    def identity(symbol_: str) -> dict[str, Any]:
        return {"symbol": symbol_, "shortName": instrument.name, "exchange": instrument.exchange, "currency": "CNY"}

    def context(symbol_: str, asset_type: str, identity_: dict[str, Any] | None = None) -> str:
        del identity_
        return f"Instrument {symbol_} ({instrument.name}), exchange {instrument.exchange}, asset_type={asset_type}. Evidence is bound to {evidence}."

    def wrap(name: str, fn):
        fn.__name__ = name
        return _tool(fn)

    replacements = {
        "get_stock_data": wrap("get_stock_data", stock_data),
        "get_indicators": wrap("get_indicators", indicators),
        "get_verified_market_snapshot": wrap("get_verified_market_snapshot", verified),
        "get_news": wrap("get_news", lambda ticker, start_date, end_date: unavailable("news")),
        "get_global_news": wrap("get_global_news", lambda curr_date, look_back_days=None, limit=None: unavailable("global_news")),
        "get_insider_transactions": wrap("get_insider_transactions", lambda ticker: unavailable("insider_transactions")),
        "get_macro_indicators": wrap("get_macro_indicators", lambda indicator, curr_date, look_back_days=None: unavailable("macro")),
        "get_prediction_markets": wrap("get_prediction_markets", lambda topic, limit=None: unavailable("prediction_markets")),
        "get_fundamentals": wrap("get_fundamentals", lambda ticker, curr_date: unavailable("fundamentals")),
        "get_balance_sheet": wrap("get_balance_sheet", lambda ticker, freq="quarterly", curr_date=None: unavailable("balance_sheet")),
        "get_cashflow": wrap("get_cashflow", lambda ticker, freq="quarterly", curr_date=None: unavailable("cashflow")),
        "get_income_statement": wrap("get_income_statement", lambda ticker, freq="quarterly", curr_date=None: unavailable("income_statement")),
        "resolve_instrument_identity": identity,
        "build_instrument_context": context,
    }
    targets = (module, market_module)
    previous = {
        (target, name): getattr(target, name)
        for target in targets
        for name in replacements
        if hasattr(target, name)
    }
    try:
        for target in targets:
            for name, value in replacements.items():
                if hasattr(target, name):
                    setattr(target, name, value)
        yield
    finally:
        for (target, name), value in previous.items():
            setattr(target, name, value)


class ControlledTradingAgentsGraphRunner:
    # The first product validation is deliberately bounded to the market
    # analyst.  It still traverses the real TradingAgents debate, manager,
    # trader and portfolio nodes; the full four-analyst product scope remains
    # a later qualification, not a silently discarded requirement.
    BOUNDED_ANALYST_SCOPE = ("market",)

    def __init__(self, vendor_root: str | Path, *, capability: Any, profile: Path,
                 profile_lease: ProfileLease,
                 budget_store=None, budget_grant_id: str | None = None,
                 budget_request_cost=None, budget_output_tokens: int = 128,
                 enforce_budget: bool = True):
        root = str(Path(vendor_root).resolve())
        if Path(root).name.casefold() == "tradingagents":
            root = str(Path(root).parent)
        if root not in sys.path:
            sys.path.insert(0, root)
        self._capability = capability
        self._profile = Path(profile).resolve()
        if type(profile_lease) is not ProfileLease:
            raise ControlledGraphError("GRAPH_PROFILE_LEASE_REQUIRED")
        try:
            profile_lease.assert_owner()
            if self._profile != profile_lease.profile_root.resolve():
                raise ControlledGraphError("GRAPH_PROFILE_LEASE_MISMATCH")
            if (budget_store is not None
                    and getattr(budget_store, "_profile_lease", None) is not profile_lease):
                raise ControlledGraphError("GRAPH_BUDGET_LEASE_MISMATCH")
        except ControlledGraphError:
            raise
        except Exception as exc:
            raise ControlledGraphError("GRAPH_PROFILE_LEASE_NOT_OWNER") from exc
        self._profile_lease = profile_lease
        self._adapter = TradingAgentsResearchAdapter()
        self._budget_store = budget_store
        self._budget_grant_id = budget_grant_id
        self._budget_request_cost = budget_request_cost
        self._enforce_budget = enforce_budget
        self._budget_output_tokens = budget_output_tokens

    @property
    def model_location(self) -> str:
        return getattr(self._capability, "model_location", "LOCAL")

    def _graph_usage_context(self) -> dict[str, Any]:
        """Revalidate the original account, credential and budget owners before dispatch."""
        if self._budget_store is None or not self._budget_grant_id:
            raise ControlledGraphError("GRAPH_USAGE_STORE_NOT_READY")
        try:
            from aq_next.providers.budgeted import (
                BudgetKind,
                BudgetStore,
                ConsumptionPolicy,
                _LOCAL_MODEL_USAGE_POLICY_OWNER_ID,
                _MODEL_USAGE_POLICY_OWNER_ID,
                _local_model_usage_source_config,
            )
            from aq_next.paper_account_config import inspect_account_configuration

            grant = self._budget_store.grant(self._budget_grant_id)
            self._budget_store.assert_active(self._budget_grant_id)
            policy = self._budget_store.effective_policy(self._budget_grant_id)
            if grant.kind is not BudgetKind.MODEL:
                raise ControlledGraphError("GRAPH_MODEL_BUDGET_KIND_MISMATCH")
            if policy.profile_binding_hash != self._budget_store._profile_binding_hash():
                raise ControlledGraphError("GRAPH_MODEL_POLICY_PROFILE_MISMATCH")
            account_result = inspect_account_configuration(self._profile)
            configuration = account_result.get("configuration")
            if account_result.get("status") != "CONFIGURED" or not isinstance(configuration, dict):
                raise ControlledGraphError("GRAPH_MODEL_ACCOUNT_OWNER_REQUIRED")
            if (
                configuration.get("model_grant_id") != grant.grant_id
                or configuration.get("model_grant_version") != grant.grant_version
                or configuration.get("model_account_id") != grant.account_id
            ):
                raise ControlledGraphError("GRAPH_MODEL_ACCOUNT_BINDING_MISMATCH")

            if grant.currency == "USER_MODEL_CALL_UNITS":
                from aq_next.providers.configured_model import (
                    ConfiguredModelCapability,
                    _CREDENTIAL_BINDING_KEY,
                    _ModelCredentialBinding,
                    endpoint_identity,
                    public_connection_digest,
                )
                from aq_next.providers.settings import LLMSettingsStore

                capability = self._capability
                if type(capability) is not ConfiguredModelCapability:
                    raise ControlledGraphError("GRAPH_MODEL_OWNER_REQUIRED")
                binding = capability._credential_binding
                if (
                    type(binding) is not _ModelCredentialBinding
                    or binding._token is not _CREDENTIAL_BINDING_KEY
                    or binding._lease_ref() is not self._profile_lease
                    or tuple(binding._root_identity) != tuple(self._profile_lease._root_identity)
                ):
                    raise ControlledGraphError("GRAPH_MODEL_CREDENTIAL_BINDING_INVALID")
                try:
                    saved_config, saved_key, artifact_digest, revision = (
                        LLMSettingsStore(
                            self._profile, profile_lease=self._profile_lease,
                        )._connection_settings_with_credential_binding()
                    )
                except Exception as exc:
                    raise ControlledGraphError("GRAPH_MODEL_SETTINGS_OWNER_UNAVAILABLE") from exc
                if (
                    saved_config != capability.config
                    or saved_key != capability.api_key
                    or artifact_digest != binding._artifact_digest
                    or revision != binding._revision
                    or capability.provider_id != configuration.get("model_provider_id")
                    or configuration.get("model_name") != capability.config.deep_model
                ):
                    raise ControlledGraphError("GRAPH_MODEL_CONFIGURATION_STALE")
                if (
                    policy.owner_id != _MODEL_USAGE_POLICY_OWNER_ID
                    or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                ):
                    raise ControlledGraphError("GRAPH_MODEL_POLICY_OWNER_REQUIRED")

                # The vendor graph uses one fixed route across multiple graph
                # nodes and carries no per-role/fallback selection identity.
                # A saved five-role route set must go through the exact typed
                # role owner; matching only provider/model here would discard
                # route options, capacity, timeout and role membership.
                if configuration.get("team_role_routes") is not None:
                    raise ControlledGraphError("GRAPH_MODEL_ROLE_ROUTE_OWNER_REQUIRED")
                if policy.source_config_hash != BudgetStore.source_config_hash(capability.config):
                    raise ControlledGraphError("GRAPH_MODEL_POLICY_ROUTE_SET_MISMATCH")
                return {
                    "policy_hash": policy.event_hash,
                    "grant_version": grant.grant_version,
                    "account_id": grant.account_id,
                    "max_input_bytes": min(policy.max_input_bytes, capability.config.max_input_bytes),
                    "max_output_tokens": min(policy.max_output_tokens, capability.config.max_output_tokens),
                    "timeout_seconds": min(float(capability.config.timeout), 60.0),
                    "max_response_bytes": 2_000_000,
                    "enforce_budget": self._enforce_budget,
                }

            from aq_next.providers.local_llama import LocalLlamaProcessCapability

            if (
                grant.currency == "LOCAL_CONTEXT_TOKEN_CAPACITY"
                and type(self._capability) is LocalLlamaProcessCapability
            ):
                self._capability._issuance_record()
                if (
                    configuration.get("model_provider_id") != "llama-cpp"
                    or configuration.get("model_name") != self._capability.model_alias
                ):
                    raise ControlledGraphError("GRAPH_MODEL_CONFIGURATION_STALE")
                if (
                    policy.owner_id != _LOCAL_MODEL_USAGE_POLICY_OWNER_ID
                    or policy.consumption_policy is not ConsumptionPolicy.UNLIMITED
                    or policy.source_config_hash != BudgetStore.source_config_hash(
                        _local_model_usage_source_config(self._capability)
                    )
                ):
                    raise ControlledGraphError("GRAPH_MODEL_POLICY_OWNER_REQUIRED")
                config = self._capability.provider_config(timeout_seconds=60.0)
                return {
                    "policy_hash": policy.event_hash,
                    "grant_version": grant.grant_version,
                    "account_id": grant.account_id,
                    "max_input_bytes": min(policy.max_input_bytes, config.max_input_bytes),
                    "max_output_tokens": min(policy.max_output_tokens, grant.max_output_tokens),
                    "timeout_seconds": min(float(config.timeout), 60.0),
                    "max_response_bytes": 2_000_000,
                    # The verified process binds the per-request context and
                    # output capacities; historical cumulative limits do not
                    # cap ordinary MODEL usage.
                    "enforce_budget": True,
                }
            raise ControlledGraphError("GRAPH_MODEL_OWNER_REQUIRED")
        except ControlledGraphError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            raise ControlledGraphError(f"GRAPH_MODEL_OWNER_{code}") from exc

    def run(self, *, snapshot: Snapshot, symbol: str, execution_id: str) -> tuple[ResearchDecision, dict[str, Any]]:
        with self._profile_lease.operation():
            return self._run_under_lease(
                snapshot=snapshot, symbol=symbol, execution_id=execution_id
            )

    def _run_under_lease(self, *, snapshot: Snapshot, symbol: str,
                         execution_id: str) -> tuple[ResearchDecision, dict[str, Any]]:
        if not isinstance(execution_id, str) or not execution_id.strip() or len(execution_id) > 256:
            raise ControlledGraphError("GRAPH_EXECUTION_ID_INVALID")
        if snapshot.source.origin.value != "OBSERVED_FREE" or not snapshot.research_eligible:
            raise ControlledGraphError("GRAPH_SNAPSHOT_NOT_RESEARCH_ELIGIBLE")
        if not hasattr(self._capability, "graph_connection"):
            raise ControlledGraphError("GRAPH_LOCAL_CAPABILITY_REQUIRED")
        usage_context = self._graph_usage_context()
        cutoff = snapshot.knowledge_cutoff.date().isoformat()
        bars = _snapshot_bars(snapshot, symbol, cutoff)
        trade_date = bars[-1]["date"]
        base_url, model, api_key = self._capability.graph_connection()
        protocol = getattr(self._capability, "protocol", "openai-chat-completions")
        graph_provider = "openai_responses" if protocol == "openai-responses" else "openai_compatible"
        model_location = getattr(self._capability, "model_location", "LOCAL")
        reasoning_effort = getattr(getattr(self._capability, "config", None), "reasoning_effort", None)
        timeout_seconds = usage_context["timeout_seconds"]
        max_input_bytes = usage_context["max_input_bytes"]
        max_output_tokens = min(128, self._budget_output_tokens, usage_context["max_output_tokens"])
        execution_hash = hashlib.sha256(execution_id.encode()).hexdigest()
        legacy_run_id = f"{execution_hash}:{snapshot.content_hash}:{symbol.upper()}:{trade_date}"
        if self._budget_store is None or not self._budget_grant_id:
            raise ControlledGraphError("GRAPH_USAGE_STORE_NOT_READY")
        if self._budget_store.has_recorded_request_prefix(self._budget_grant_id, legacy_run_id + ":llm:"):
            # Historical text receipts cannot reconstruct SDK tool messages.
            raise ControlledGraphError("GRAPH_MODEL_REQUEST_ALREADY_RECORDED")
        run_root = self._profile / "research-graph" / "executions" / execution_hash / snapshot.content_hash[:24] / symbol.upper()
        with self._profile_lease.commit_operation():
            self._profile_lease.assert_store_path(run_root)
            run_root.mkdir(parents=True, exist_ok=True)
            self._profile_lease.assert_store_path(run_root)
            memory_parent = self._profile / "research-graph"
            self._profile_lease.assert_store_path(memory_parent)
            memory_parent.mkdir(parents=True, exist_ok=True)
            self._profile_lease.assert_store_path(memory_parent)
        config = {
            "llm_provider": graph_provider, "backend_url": base_url,
            "deep_think_llm": model, "quick_think_llm": model,
            # Keep the real vendor graph topology, but bound the first product
            # integration to one analyst and one bull/bear turn.  The graph
            # still reaches manager, trader and risk/portfolio nodes; this is
            # an integration scope limit, not a canned decision or HOLD path.
            "max_debate_rounds": 1, "max_risk_discuss_rounds": 0,
            "max_recur_limit": 16, "llm_max_retries": 0,
            "max_tokens": max_output_tokens,
            # Honor a shorter current service setting under the existing
            # hard upper bound. Traversal is independent of usage totals.
            "timeout": timeout_seconds,
            "temperature": 0.0, "checkpoint_enabled": True,
            "data_cache_dir": str(run_root / "cache"), "results_dir": str(run_root / "results"),
            # ``memory_log_path`` is the only key TradingMemoryLog reads, and
            # ``TradingAgentsGraph`` does NOT merge a supplied config with
            # DEFAULT_CONFIG -- so omitting it silently disabled the vendor's
            # decision log (path=None made store_decision a no-op and
            # load_entries return []).  Point it at a profile-level file, not
            # ``run_root``: run_root is keyed by snapshot hash, so per-run paths
            # would never accumulate any history across runs.
            "memory_type": "file", "memory_dir": str(run_root / "memory"),
            "memory_log_path": str(self._profile / "research-graph" / "trading_memory.md"),
        }
        if reasoning_effort:
            config["openai_reasoning_effort"] = reasoning_effort
        from aq_next.contracts import digest
        from aq_next.research.graph_records import GraphResearchRecordStore
        from aq_next.research.graph_receipts import GraphCallReceipts
        binding = digest({"execution_id": execution_id, "snapshot_hash": snapshot.content_hash,
            "symbol": symbol.upper(), "protocol": protocol, "config": config,
            "input_capacity": max_input_bytes,
            "provider_id": self._capability.provider_id, "model_location": model_location,
            "usage_grant_id": self._budget_grant_id,
            "usage_grant_version": usage_context["grant_version"],
            "usage_account_id": usage_context["account_id"],
            "usage_policy_hash": usage_context["policy_hash"]})
        try:
            GraphResearchRecordStore(
                self._profile, profile_lease=self._profile_lease
            ).bind_execution("runtime:" + execution_hash + ":" + symbol.upper(), binding)
        except ValueError as error:
            if str(error) == "GRAPH_RESEARCH_COMMAND_CONFLICT":
                raise ControlledGraphError("GRAPH_RECOVERY_BINDING_CONFLICT") from error
            raise
        receipt_store = _GraphUsageStore(
            self._budget_store,
            expected_policy_hash=usage_context["policy_hash"],
            revalidate=self._graph_usage_context,
        )
        receipts = GraphCallReceipts(store=receipt_store, grant_id=self._budget_grant_id,
            run_id=legacy_run_id + ":v2", worst_case_cost=self._budget_request_cost,
            output_token_limit=max_output_tokens, enforce_budget=usage_context["enforce_budget"],
            error_code=_graph_error_code)
        graph_module = __import__("tradingagents.graph.trading_graph", fromlist=["TradingAgentsGraph"])
        try:
            with _graph_llm_scope(graph_module, base_url=base_url, api_key=api_key,
                                  max_input_bytes=max_input_bytes, timeout_seconds=timeout_seconds,
                                  max_response_bytes=usage_context["max_response_bytes"],
                                  receipts=receipts, profile_lease=self._profile_lease), _snapshot_tool_scope(snapshot, symbol, trade_date):
                call_budget = _GraphCallBudget(
                    # This is a bound on one graph traversal, independent of
                    # historical cumulative model quotas.
                    maximum=8,
                    grant_id=self._budget_grant_id, worst_case_cost=self._budget_request_cost,
                    output_token_limit=max_output_tokens,
                    enforce_budget=usage_context["enforce_budget"],
                    run_id=legacy_run_id,
                )
                graph = graph_module.TradingAgentsGraph(
                    selected_analysts=self.BOUNDED_ANALYST_SCOPE,
                    config=config, debug=False, callbacks=[call_budget, receipts],
                )
                graph._resolve_pending_entries = lambda ticker: None
                # The product result is saved by Workbench after this returns.
                # Keep the successful checkpoint across that crash window;
                # vendor memory logging already deduplicates ticker/day.
                graph.clear_checkpoint_on_success = lambda *_args, **_kwargs: None
                state, signal = graph.propagate(symbol, trade_date, asset_type="stock")
        except ControlledGraphError:
            raise
        except Exception as exc:
            code = _graph_error_code(exc)
            if code is not None:
                raise ControlledGraphError(code) from exc
            raise ControlledGraphError("GRAPH_RECOVERY_REQUIRED", type(exc).__name__) from exc
        decision = self._adapter.from_graph_state(
            state, signal=signal, instrument_id=next(i.instrument_id for i in snapshot.instruments if i.symbol == symbol.upper()),
            dataset_revision_id=snapshot.revision_id, as_of_time=snapshot.knowledge_cutoff.isoformat(),
            research_run_id="RR-" + digest([execution_id, snapshot.content_hash, symbol.upper()])[:24],
            analyst_scope=self.BOUNDED_ANALYST_SCOPE,
        )
        evidence = {
            "execution": "TRADINGAGENTS_GRAPH", "vendor_root": str(resource_root() / "vendor" / "tradingagents"),
            "provider_id": self._capability.provider_id, "model": model, "model_location": model_location,
            "protocol": protocol,
            "snapshot_id": snapshot.snapshot_id, "snapshot_hash": snapshot.content_hash,
            "revision_id": snapshot.revision_id, "trade_date": trade_date,
            "signal": signal, "controlled_tools": True,
            "analyst_scope": list(self.BOUNDED_ANALYST_SCOPE),
            "scope_status": "BOUNDED_INTEGRATION_VALIDATION",
            "missing_domains": ["news", "fundamentals", "macro", "events", "capacity"],
            "state_fields": sorted(str(key) for key in state if key not in {"messages"}),
            "llm_calls": call_budget.calls,
            "model_network_calls": receipts.network_calls,
            "model_receipt_replays": receipts.replayed_calls,
            "recovery": "LANGGRAPH_SQLITE_WITH_MODEL_HTTP_RECEIPTS",
            "checkpoint_retained": True,
            "run_binding_digest": binding,
        }
        return decision, evidence


__all__ = ["ControlledGraphError", "ControlledTradingAgentsGraphRunner"]
