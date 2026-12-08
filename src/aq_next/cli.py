from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from decimal import Decimal

from aq_next.contracts import Mode
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.repository import encode
from aq_next.service import AstraQuantNextService


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="AstraQuant Next Phase 1 local paper/shadow demo")
    parser.add_argument("--symbol", default="600519.SH", choices=("600519.SH", "000001.SZ"))
    parser.add_argument("--mode", default="PAPER", choices=("PAPER", "SHADOW"))
    parser.add_argument("--profile", default="data/profile")
    args = parser.parse_args(argv)
    with ProfileLease.acquire(args.profile) as lease:
        record = AstraQuantNextService(
            lease.profile_root, profile_lease=lease,
        ).run(args.symbol, Mode(args.mode))
    decision = record["research_decision"]
    print(f"ResearchDecision {decision.research_run_id}: {decision.action_bias} confidence={decision.confidence}")
    print(f"TradeProposal {record['trade_proposal'].proposal_id}: {record['trade_proposal'].side} qty={record['trade_proposal'].requested_quantity}")
    print(f"Risk={record['risk'].status} PreTrade={record['pretrade'].status}")
    if record["fill"]: print(f"Paper Fill {record['fill'].fill_id}: {record['fill'].quantity}@{record['fill'].price}")
    if record["shadow_outcome"]: print(f"ShadowOutcome {record['shadow_outcome'].label}: {record['shadow_outcome'].simulated_quantity}@{record['shadow_outcome'].simulated_price}")
    print(json.dumps(encode(record), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    import multiprocessing

    multiprocessing.freeze_support()
    main()
