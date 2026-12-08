from __future__ import annotations

import sys
import os
from pathlib import Path
from typing import Any

from aq_next.contracts import ResearchDecision
from aq_next.research.engine import TradingAgentsResearchAdapter


class TradingAgentsGraphRunner:
    """Optional real-provider bridge, kept behind the AQ research boundary.

    The bundled framework remains the sole owner of topology, analysts,
    debate, trader reasoning and checkpoints. The result is immediately
    converted to AQ ResearchDecision; no graph state can reach execution.
    """

    def __init__(self, vendor_root: str | Path):
        root = str(Path(vendor_root).resolve())
        if root not in sys.path: sys.path.insert(0, root)
        from tradingagents.graph.trading_graph import TradingAgentsGraph
        self._graph_type = TradingAgentsGraph
        self.adapter = TradingAgentsResearchAdapter()

    def run(self, *, symbol: str, trade_date: str, instrument_id: str, dataset_revision_id: str, as_of_time: str, config: dict[str, Any], api_key: str) -> ResearchDecision:
        # The generic TradingAgents provider reads OPENAI_COMPATIBLE_API_KEY.
        # Keep OPENAI_API_KEY in sync for compatibility with older vendored
        # graphs, but restore both values after construction and execution.
        env_names = ("OPENAI_COMPATIBLE_API_KEY", "OPENAI_API_KEY")
        previous = {name: os.environ.get(name) for name in env_names}
        for name in env_names:
            os.environ[name] = api_key
        try:
            graph = self._graph_type(config=config, debug=False)
            state, signal = graph.propagate(symbol, trade_date, asset_type="stock")
        finally:
            for name, value in previous.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
        return self.adapter.from_graph_state(state, signal=signal, instrument_id=instrument_id, dataset_revision_id=dataset_revision_id, as_of_time=as_of_time)
