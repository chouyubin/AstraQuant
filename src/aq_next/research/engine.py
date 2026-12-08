from __future__ import annotations

from decimal import Decimal
from typing import Any
import uuid

from aq_next.contracts import ActionBias, ResearchDecision, digest
from aq_next.research.replay_provider import LocalReplayProvider


def _run_id(symbol: str, revision_id: str, direction: str = "") -> str:
    return "RR-" + digest({"symbol": symbol, "revision": revision_id, "direction": direction})[:20]


class ReplayResearchEngine:
    """TradingAgents-shaped offline research slice.

    The four analyst views and bull/bear debate use the exact same output
    boundary as the TradingAgents graph. The local replay path is intentionally
    deterministic so a customer can operate the product without credentials.
    ``TradingAgentsResearchAdapter`` below accepts a real graph state when an
    LLM provider is configured.
    """

    def __init__(self, provider: LocalReplayProvider | None = None):
        self.provider = provider or LocalReplayProvider()

    def run(self, symbol: str, direction: str = "") -> ResearchDecision:
        instrument = self.provider.instrument(symbol)
        envelope = self.provider.envelope(symbol)
        revision = self.provider.dataset_revision(symbol)
        quality = self.provider.quality(envelope)
        if quality.status != "PASS":
            raise ValueError(f"LocalReplayProvider quality failed: {quality.errors}")
        closes = [bar.close for bar in envelope.bars]
        # ``quality`` above already rejected any non-positive volume, so the
        # ratio below cannot divide by zero on a PASS envelope.
        volumes = [bar.volume for bar in envelope.bars]
        recent_closes = closes[-3:]
        recent_volumes = volumes[-3:]
        change = (recent_closes[-1] - recent_closes[0]) / recent_closes[0]
        volume_change = (
            Decimal(recent_volumes[-1]) - Decimal(recent_volumes[0])
        ) / Decimal(recent_volumes[0])
        rising = all(a <= b for a, b in zip(recent_closes, recent_closes[1:]))
        if rising and change > Decimal("0.02"):
            bias, confidence = ActionBias.BUY, Decimal("0.78")
        elif change < Decimal("-0.02"):
            bias, confidence = ActionBias.SELL, Decimal("0.72")
        else:
            bias, confidence = ActionBias.HOLD, Decimal("0.58")
        evidence = (
            f"{revision.dataset_revision_id}:daily_ohlcv:{envelope.bars[-1].trade_date}",
            f"{revision.dataset_revision_id}:quality:{quality.status}",
        )
        analysts = {
            "fundamental": f"{instrument.name}（{instrument.symbol}）本地演示基本面摘要：待接入合法财务数据源，当前不将缺失财报伪装成确定性利好。",
            "technical": f"近三根收盘价 {', '.join(map(str, recent_closes))}；区间变化 {change:+.2%}，短线趋势{'向上' if rising else '不明'}；近三根成交量 {', '.join(str(v) for v in recent_volumes)}，变化 {volume_change:+.2%}。",
            "news": "LocalReplayProvider 未提供新闻正文；新闻结论标记为数据缺失，不外推实时事件。",
            "sentiment": "LocalReplayProvider 未提供情绪流；情绪结论标记为数据缺失，不伪造市场情绪。",
        }
        # Only facts this engine actually measured may appear here.  The old
        # wording claimed "趋势和成交量同步改善" and "上升至" regardless of the
        # bars, and named the decision bias inside a bull argument; none of the
        # three was computed.  Volume is now read from the same envelope that
        # the technical view quotes, and the direction words are derived from
        # the measured endpoints rather than assumed.
        bull = (
            f"多头：近三根收盘价 {recent_closes[0]} → {recent_closes[-1]}（变化 {change:+.2%}），"
            f"近三根成交量 {recent_volumes[0]} → {recent_volumes[-1]}（变化 {volume_change:+.2%}）；"
            "多头论点只引用本地重放已实测的日线量价，不含未获取的新闻、财报与盘口。"
        )
        bear = "空头：本地重放不含实时新闻、财报和盘口，任何方向都受数据覆盖限制，必须由 Risk/PreTrade 再次约束。"
        return ResearchDecision(
            research_run_id=_run_id(instrument.symbol, revision.dataset_revision_id, direction),
            instrument_id=instrument.instrument_id,
            as_of_time=envelope.as_of_time,
            dataset_revision_id=revision.dataset_revision_id,
            fundamental_view=analysts["fundamental"],
            technical_view=analysts["technical"],
            news_view=analysts["news"],
            sentiment_view=analysts["sentiment"],
            bull_thesis=bull,
            bear_thesis=bear,
            action_bias=bias,
            confidence=confidence,
            time_horizon="SWING_3_TO_10_TRADING_DAYS",
            invalidators=("dataset_quality_not_pass", "price_breaks_replay_assumption", "new_fundamental_or_news_evidence"),
            evidence_refs=evidence,
            model_manifest={
                "framework": "TradingAgents", "version": "0.4.2",
                "mode": "LOCAL_REPLAY_DETERMINISTIC",
                # 0.78 / 0.72 / 0.58 are three constants chosen with the bias
                # rule below.  They are not frequencies observed over trades and
                # not calibrated probabilities, and a reader of this manifest
                # must be able to tell that without reading the source.
                "confidence_source": "DETERMINISTIC_FIXED_SCORE",
            },
            prompt_manifest={"analysts": ["fundamentals", "market", "news", "sentiment"], "debate_rounds": 1, "source": "AstraQuant Next adapter", "user_direction": direction or "default balanced research"},
            analyst_reports=analysts,
            debate_history=(bull, bear, f"研究主持人：本轮额外方向为“{direction}”。" if direction else "研究主持人：按默认均衡方向收敛。"),
        )


class TradingAgentsResearchAdapter:
    """Converts a real TradingAgentsGraph final state to AQ authority.

    No execution field is accepted from the graph. The graph may reason about
    a trade, but only this adapter emits ResearchDecision and AQ owns quantity,
    account, risk and submission permissions.
    """

    REQUIRED_GRAPH_FIELDS = ("company_of_interest", "trade_date", "market_report", "sentiment_report", "news_report", "fundamentals_report", "investment_debate_state", "final_trade_decision")

    def from_graph_state(self, state: dict[str, Any], *, instrument_id: str, dataset_revision_id: str, as_of_time: str, research_run_id: str | None = None, signal: str | None = None, analyst_scope: tuple[str, ...] | None = None) -> ResearchDecision:
        reports = {"market": "market_report", "social": "sentiment_report", "news": "news_report", "fundamentals": "fundamentals_report"}
        scope_manifest = {}
        required = self.REQUIRED_GRAPH_FIELDS
        if analyst_scope is not None:
            if (type(analyst_scope) is not tuple or not analyst_scope or
                any(type(name) is not str or name not in reports for name in analyst_scope) or
                len(set(analyst_scope)) != len(analyst_scope)):
                raise ValueError("TradingAgents adapter rejected INVALID_ANALYST_SCOPE")
            omitted = [field for name, field in reports.items() if name not in analyst_scope]
            required = tuple(field for field in required if field not in omitted)
            scope_manifest = {"analyst_scope": list(analyst_scope),
                "omitted_report_fields": omitted, "scope_status": "EXPLICIT_BOUNDED_RESEARCH"}
        missing = [key for key in required if key not in state or state[key] in (None, "")]
        if missing:
            raise ValueError(f"TradingAgents adapter rejected MISSING fields: {','.join(missing)}")
        debate = state["investment_debate_state"]
        if not isinstance(debate, dict) or not debate.get("bull_history") or not debate.get("bear_history"):
            raise ValueError("TradingAgents adapter rejected MISSING debate evidence")
        raw_signal = signal or str(state.get("final_trade_decision", ""))
        text = raw_signal.lower()
        if "review" in text or not any(word in text for word in ("buy", "overweight", "hold", "underweight", "sell")):
            raise ValueError("TradingAgents adapter rejected INVALID_ACTION")
        bias = ActionBias.BUY if "buy" in text or "overweight" in text else ActionBias.SELL if "sell" in text or "underweight" in text else ActionBias.HOLD
        # Keep the two sources apart.  ``state["confidence"]`` is the model's own
        # claim, which is not calibrated and may be absent; 0.50 is this
        # adapter's default and carries no information from the model.  Recording
        # them under one name ("graph_or_adapter_default") let a downstream
        # reader treat an adapter constant as a model statement.
        raw_confidence = state.get("confidence")
        declared = raw_confidence is not None and str(raw_confidence).strip() != ""
        try:
            confidence = Decimal(str(raw_confidence) if declared else "0.50")
        except (ArithmeticError, ValueError) as exc:
            # Decimal() raises decimal.InvalidOperation for a non-numeric claim,
            # which is an ArithmeticError and not a ValueError, so an
            # unparseable model output used to escape as an unhandled
            # InvalidOperation past this adapter's documented rejections.
            raise ValueError("TradingAgents adapter rejected INVALID_CONFIDENCE") from exc
        if not confidence.is_finite() or not Decimal("0") < confidence <= Decimal("1"):
            raise ValueError("TradingAgents adapter rejected INVALID_CONFIDENCE")
        confidence_source = "MODEL_DECLARED" if declared else "ADAPTER_DEFAULT"
        def view(field):
            text = str(state.get(field, ""))
            if not text.strip() and field in scope_manifest.get("omitted_report_fields", ()):
                return "未运行此分析角色；此维度没有模型报告。"
            return text
        return ResearchDecision(
            research_run_id=research_run_id or "RR-" + uuid.uuid4().hex[:20], instrument_id=instrument_id,
            as_of_time=as_of_time, dataset_revision_id=dataset_revision_id,
            fundamental_view=view("fundamentals_report"), technical_view=view("market_report"),
            news_view=view("news_report"), sentiment_view=view("sentiment_report"),
            bull_thesis=str(debate["bull_history"]),
            bear_thesis=str(debate["bear_history"]), action_bias=bias,
            confidence=confidence, time_horizon="MODEL_DECLARED", invalidators=("model_output_requires_review",),
            evidence_refs=(dataset_revision_id, f"TradingAgents:{state['trade_date']}"),
            model_manifest={
                "framework": "TradingAgents", "version": "0.4.2", "source": "graph_state",
                # MODEL_DECLARED = the graph supplied the number (still not
                # calibrated); ADAPTER_DEFAULT = the graph supplied none and
                # 0.50 is this adapter's own constant.
                "confidence_source": confidence_source,
                **scope_manifest,
            },
            prompt_manifest={"source": "TradingAgentsGraph"}, analyst_reports={
                "fundamental": str(state.get("fundamentals_report", "")), "technical": str(state.get("market_report", "")),
                "news": str(state.get("news_report", "")), "sentiment": str(state.get("sentiment_report", "")),
            }, debate_history=(str(state.get("investment_debate_state", {}).get("bull_history", "")), str(state.get("investment_debate_state", {}).get("bear_history", ""))),
        )
