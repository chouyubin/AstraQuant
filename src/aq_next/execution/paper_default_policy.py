"""Paper-default execution policy for C15-initialized accounts.

This policy is the versioned execution object for origin=PAPER_DEFAULT
accounts. It accepts synthetic partial-fill evidence only when a policy
manifest explicitly names the configured local minute replay contract.
That exception remains a simulation rule and does not authorize natural Paper
data use or real executable capacity.
"""

from __future__ import annotations

# Keep the original POLICY_SOURCE owner identity and fence across module reloads.
if "_CONFIG6_POLICY_OWNER_STATE" not in globals():
    from contextlib import contextmanager as _policy_contextmanager
    import hashlib as _policy_hashlib
    import os as _policy_os
    from pathlib import Path as _policy_path
    import secrets as _policy_secrets
    from threading import RLock as _policy_rlock, get_ident as _policy_get_ident
    from types import SimpleNamespace as _policy_simple_namespace
    import weakref as _policy_weakref

    _CONFIG6_POLICY_OWNER_STATE = _policy_simple_namespace(
        lock=_policy_rlock(), process_id=_policy_os.getpid(), nonce=None,
        generation=None, last_state_digest=None, revocation_generation=0,
        observations={}, pin_depth={}, loaded=False, reloading=False, recovery_required=False,
        healthy=True,
    )
else:
    _config6_policy_reload_begin(_CONFIG6_POLICY_OWNER_STATE)


def _config6_policy_reload_abort(state: object) -> None:
    try:
        state.lock.acquire()
    except BaseException:
        state.healthy = False
        state.recovery_required = True
        state.reloading = False
        return
    try:
        state.nonce = None
        state.revocation_generation += 1
        state.observations.clear()
        state.pin_depth.clear()
        state.recovery_required = True
        state.reloading = False
    except BaseException:
        state.healthy = False
        state.recovery_required = True
        state.reloading = False
    finally:
        state.lock.release()
try:
    from dataclasses import asdict, dataclass, replace
    from datetime import timedelta
    from decimal import Decimal, localcontext
    import json
    from aq_next.contracts import digest

    from aq_next.core import (
        BoundRequest,
        CalendarProjection,
        ComputationPolicy,
        FeeContext,
        FeeProfile,
        GridPriceDomain,
        MonotoneCoverageClaim,
        PriceModelProjection,
        RuleProjection,
        Rounding,
        Subject,
        bound_partial_sell_fee_shortfall,
        calculate_fee,
        calculate_fee_for_gross,
        compute_resource_bound,
        recompute_verified_resources,
    )
    from aq_next.execution.fee_schedule import (
        CN_A_SHARE_PAPER_FEE_SCHEDULE,
        SCHEDULE_ID,
        FeeScheduleNotCertified,
        build_fee_profile,
        fee_schedule_binding,
        select_fee_schedule_version,
    )
    from aq_next.execution.finite_policy import SimulationRule
    from aq_next.core.covering import CoverageUnproven, check_coverage
    from aq_next.execution.lot_rules import (
        A_SHARE_QUANTITY_CONTRACT, EXCHANGE_RULE_VERSION, board_lot_for, quantity_rule_for,
    )
    from aq_next.persistence.ledger import (
        DECLARED_CAPACITY_EVENT_ALLOCATION,
        INTRADAY_MARKET_EVENT_TIMING,
        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
        ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        PAPER_CONTINUOUS_BAR_RULE_VERSION,
        PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
        PAPER_MINUTE_PARTICIPATION,
        PAPER_PARTIAL_FILL,
        PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        PAPER_SIMULATED_BAR_VOLUME_BUDGET,
        PAPER_SIMULATED_COMMIT_DEADLINE,
        PAPER_SIMULATION_REFERENCE_SECONDS,
        PAPER_SIMULATION_SETTLE_SECONDS,
        LedgerError,
        OrderTerms,
        Resources,
        instant,
        minute_bar_source_capability,
        phase_continuous_source_capability,
        money,
        partial_fill_capability,
        canonical_instrument_identity,
    )


    _PAPER_MARKET = "CN"
    _PAPER_SECURITY_CLASS = "A_SHARE_EQUITY"
    _PAPER_INVESTOR_CLASS = "PAPER_DEFAULT_ONLY"
    _PAPER_ORIGIN = "OBSERVED_FREE"
    CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID = (
        "AQN-BACKTEST-CONFIGURED-MINUTE-REPLAY-PARTIAL/1"
    )
    _CONFIGURED_MINUTE_REPLAY_PROVIDER_ID = "BACKTEST-HISTORY-REPLAY"
    _COMPUTATION = ComputationPolicy(100000, 24, 10, 12)
    _CONFIG6_POLICY_OWNER_ID = "POLICY_SOURCE"
    _CONFIG6_POLICY_IMPLEMENTATIONS = tuple(
        f"paper-default-policy/{version}" for version in range(2, 10)
    )
    _CONFIG6_POLICY_SHA256_HEX = frozenset("0123456789abcdef")
    _CONFIG6_POLICY_MAX_ORDER_QUANTITY = 1_000_000
    _CONFIG6_POLICY_MAX_BOARD_LOT = 200
    _CONFIG6_POLICY_PARTICIPATION_RATE = "0.10"
    _MIN_LISTING_CALENDAR_MONTHS = (1, 120)
    _LISTING_AGE_POLICY_SCHEMA_ID = "AQN-PAPER-LISTING-AGE-POLICY/1"


    def _config6_policy_error(code: str) -> LedgerError:
        return LedgerError(code)


    def _config6_policy_new_nonce() -> str:
        try:
            nonce = _policy_secrets.token_hex(32)
        except Exception as exc:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_OWNER_NONCE_UNAVAILABLE"
            ) from exc
        if (
            type(nonce) is not str or len(nonce) != 64
            or any(character not in _CONFIG6_POLICY_SHA256_HEX for character in nonce)
        ):
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_OWNER_NONCE_UNAVAILABLE"
            )
        return nonce


    def _config6_policy_reload_begin(state: object) -> None:
        try:
            state.lock.acquire()
            try:
                if state.process_id != _policy_os.getpid():
                    raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_PROCESS_MISMATCH")
                if not state.healthy:
                    raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE")
                if state.pin_depth.get(_policy_get_ident(), 0) or state.pin_depth:
                    raise _config6_policy_error("PAPER_DEFAULT_POLICY_RELOAD_DURING_PIN")
                if state.reloading:
                    raise _config6_policy_error("PAPER_DEFAULT_POLICY_RELOAD_ALREADY_ACTIVE")
                state.reloading = True
            finally:
                state.lock.release()
        except LedgerError:
            raise
        except Exception as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE") from exc


    @_policy_contextmanager
    def _config6_policy_owner_lock():
        state = _CONFIG6_POLICY_OWNER_STATE
        if state.process_id != _policy_os.getpid():
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_PROCESS_MISMATCH")
        try:
            state.lock.acquire()
        except Exception as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE") from exc
        try:
            if state.process_id != _policy_os.getpid():
                raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_PROCESS_MISMATCH")
            if not state.healthy or state.reloading or getattr(state, "recovery_required", False):
                raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE")
            yield state
        finally:
            state.lock.release()


    def _config6_policy_lot_rule_binding() -> dict[str, object]:
        try:
            lot_functions = (board_lot_for, quantity_rule_for)
            if any(
                function.__module__ != "aq_next.execution.lot_rules"
                for function in lot_functions
            ):
                raise TypeError("canonical lot-rule owner mismatch")
            paths = {
                _policy_path(function.__code__.co_filename).resolve(strict=True)
                for function in lot_functions
            }
            if len(paths) != 1:
                raise TypeError("canonical lot-rule paths disagree")
            source_path = next(iter(paths))
            with source_path.open("rb") as source_file:
                before = _policy_os.fstat(source_file.fileno())
                source_bytes = source_file.read()
                after = _policy_os.fstat(source_file.fileno())
            before_identity = (
                before.st_dev, before.st_ino, before.st_size,
                before.st_mtime_ns, before.st_ctime_ns,
            )
            after_identity = (
                after.st_dev, after.st_ino, after.st_size,
                after.st_mtime_ns, after.st_ctime_ns,
            )
            if before_identity != after_identity or len(source_bytes) != after.st_size:
                raise OSError("lot-rule source changed during snapshot")
            return {
                "module": "aq_next.execution.lot_rules",
                "source_sha256": _policy_hashlib.sha256(source_bytes).hexdigest(),
                "quantity_contract": A_SHARE_QUANTITY_CONTRACT,
                "exchange_rule_version": EXCHANGE_RULE_VERSION,
            }
        except LedgerError:
            raise
        except Exception as exc:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE"
            ) from exc
    def _config6_policy_source_state_digest_locked(state: object) -> str:
        try:
            source_path = _policy_path(__file__).resolve(strict=True)
            with source_path.open("rb") as source_file:
                before = _policy_os.fstat(source_file.fileno())
                source_bytes = source_file.read()
                after = _policy_os.fstat(source_file.fileno())
            before_identity = (
                before.st_dev, before.st_ino, before.st_size,
                before.st_mtime_ns, before.st_ctime_ns,
            )
            after_identity = (
                after.st_dev, after.st_ino, after.st_size,
                after.st_mtime_ns, after.st_ctime_ns,
            )
            if before_identity != after_identity or len(source_bytes) != after.st_size:
                raise OSError("policy source changed during snapshot")
            fee_binding = fee_schedule_binding()
            lot_binding = _config6_policy_lot_rule_binding()
            if type(fee_binding) is not dict:
                raise TypeError("canonical fee binding is not a dict")
            return digest({
                "schema": "AQN-PAPER-POLICY-SOURCE-STATE/1",
                "owner_source_sha256": _policy_hashlib.sha256(source_bytes).hexdigest(),
                "implementations": _CONFIG6_POLICY_IMPLEMENTATIONS,
                "fee_schedule_binding": fee_binding,
                "lot_rule_binding": lot_binding,
                "revocation_generation": state.revocation_generation,
            })
        except LedgerError:
            raise
        except Exception as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE") from exc


    def _config6_policy_snapshot_locked(state: object) -> tuple[int, str]:
        if state.nonce is None:
            state.nonce = _config6_policy_new_nonce()
        state_digest = _config6_policy_source_state_digest_locked(state)
        if state.generation is None:
            state.generation = 1
        elif state.last_state_digest != state_digest:
            state.generation += 1
        state.last_state_digest = state_digest
        return state.generation, state_digest


    def _config6_policy_observation_snapshot(observation: object) -> tuple[object, ...]:
        return (
            observation.schema, observation.owner_id, observation.owner_instance_nonce,
            observation.observation_generation, observation.subject_digest,
            observation.source_state_digest, observation.state,
            tuple((item.owner, item.code) for item in observation.blockers),
        )


    def _config6_policy_drop_observation(owner_state: object, identity: int, reference: object) -> None:
        with owner_state.lock:
            current = owner_state.observations.get(identity)
            if current is not None and current[0] is reference:
                owner_state.observations.pop(identity, None)


    def observe_config6_generation(
        *, subject: "Config6ProspectiveSubject",
    ) -> "Config6OwnerGenerationObservation":
        """Observe canonical policy source content without building an account/runtime."""
        from aq_next.paper_account_config import (
            CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation, PaperAccountConfigError,
            validate_config6_owner_generation_observation,
            validate_config6_prospective_subject,
        )
        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_SUBJECT_INVALID") from exc

        with _config6_policy_owner_lock() as state:
            generation, state_digest = _config6_policy_snapshot_locked(state)
            observation = Config6OwnerGenerationObservation(
                schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                owner_id=_CONFIG6_POLICY_OWNER_ID,
                owner_instance_nonce=state.nonce,
                observation_generation=generation,
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=state_digest,
                state="READY",
                blockers=(),
            )
            try:
                validate_config6_owner_generation_observation(
                    observation, expected_owner=_CONFIG6_POLICY_OWNER_ID,
                    expected_subject_digest=verified_subject.prospective_candidate_digest,
                )
            except PaperAccountConfigError as exc:
                raise _config6_policy_error("PAPER_DEFAULT_POLICY_OBSERVATION_INVALID") from exc
            identity = id(observation)
            reference = _policy_weakref.ref(
                observation,
                lambda current, observation_id=identity, owner_state=state:
                    _config6_policy_drop_observation(owner_state, observation_id, current),
            )
            state.observations[identity] = (
                reference, _config6_policy_observation_snapshot(observation),
            )
            return observation


    def admit_candidate(
        candidate: object, *, subject: "Config6ProspectiveSubject",
    ) -> dict[str, object]:
        """Project one exact CONFIG/6 V2 candidate through the original policy owner."""
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            dispatch_config6_prospective_candidate,
            validate_config6_candidate_admission,
            validate_config6_prospective_subject,
        )

        try:
            verified_candidate = dispatch_config6_prospective_candidate(candidate)
        except PaperAccountConfigError as exc:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_CANDIDATE_INVALID"
            ) from exc
        if type(verified_candidate) is not Config6ProspectiveCandidateV2:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_CANDIDATE_INVALID")

        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_SUBJECT_INVALID"
            ) from exc
        if (
            verified_subject.account_id != verified_candidate.account_id
            or verified_subject.initial_cash_minor != verified_candidate.initial_cash_minor
            or verified_subject.profile_binding_hash
                != verified_candidate.profile_binding_hash
            or verified_subject.prospective_candidate_digest
                != verified_candidate.prospective_candidate_digest
        ):
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_SUBJECT_INVALID")

        choices = verified_candidate.canonical_choices
        closeout_policy_id = (
            PAPER_SIMULATED_COMMIT_DEADLINE
            if choices["closeout_choice"] == "AFTER_WINDOW_PLUS_2_MINUTES"
            else None
        )
        max_order_quantity = min(
            _CONFIG6_POLICY_MAX_ORDER_QUANTITY,
            choices["max_position_lots"] * _CONFIG6_POLICY_MAX_BOARD_LOT,
        )
        try:
            known_at = (
                f"{verified_candidate.server_defaults['trading_days'][0]}T00:00:00+08:00"
            )
        except (KeyError, IndexError, TypeError) as exc:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_CANDIDATE_INVALID"
            ) from exc

        with _config6_policy_owner_lock() as state:
            generation, source_state_digest = _config6_policy_snapshot_locked(state)
            try:
                fee_binding = fee_schedule_binding()
                lot_binding = _config6_policy_lot_rule_binding()
                if type(fee_binding) is not dict or type(lot_binding) is not dict:
                    raise TypeError("canonical policy bindings are not dictionaries")
                source_projection = {
                    "schema": "AQN-PAPER-CONFIG6-POLICY-PROJECTION/1",
                    "implementation": "paper-default-policy/8",
                    "policy_source_digest": source_state_digest,
                    "closeout_composition": {
                        "selected_closeout_policy_id": closeout_policy_id,
                        "execution_closeout_policy_id": (
                            PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                        ),
                    },
                    "builder_inputs": {
                        "known_at": known_at,
                        "lower": "0.01",
                        "upper": "100000.00",
                        "max_position_lots": choices["max_position_lots"],
                        "max_cash_fraction": choices["max_cash_fraction"],
                        "minimum_listing_calendar_months": choices[
                            "minimum_listing_calendar_months"
                        ],
                        "simulation_closeout_policy_id": closeout_policy_id,
                        "quantity_contract_id": A_SHARE_QUANTITY_CONTRACT,
                        "max_order_quantity": max_order_quantity,
                        "partial_fill_policy_id": PAPER_PARTIAL_FILL,
                        "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
                        "participation_rate": _CONFIG6_POLICY_PARTICIPATION_RATE,
                        "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
                        "minute_bar_source_provider_contract_ids": None,
                    },
                    "fee_schedule_binding": fee_binding,
                    "lot_rule_binding": lot_binding,
                }
            except Exception as exc:
                raise _config6_policy_error(
                    "PAPER_DEFAULT_POLICY_SOURCE_STATE_UNAVAILABLE"
                ) from exc

            current_generation, current_digest = _config6_policy_snapshot_locked(state)
            if current_generation != generation or current_digest != source_state_digest:
                raise _config6_policy_error("PAPER_DEFAULT_POLICY_GENERATION_STALE")

            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": _CONFIG6_POLICY_OWNER_ID,
                "state": "ADMISSIBLE",
                "prospective_candidate_digest": (
                    verified_candidate.prospective_candidate_digest
                ),
                "owner_generation": generation,
                "revocation_generation": state.revocation_generation,
                "code": None,
                "source_projection": source_projection,
            }
            try:
                return validate_config6_candidate_admission(
                    result,
                    expected_candidate_digest=(
                        verified_candidate.prospective_candidate_digest
                    ),
                    expected_owner=_CONFIG6_POLICY_OWNER_ID,
                )
            except PaperAccountConfigError as exc:
                raise _config6_policy_error(
                    "PAPER_DEFAULT_POLICY_ADMISSION_INVALID"
                ) from exc


    @_policy_contextmanager
    def pin_config6_generation(
        observed: "Config6OwnerGenerationObservation", *,
        own_commit_continuation: object | None = None,
    ):
        """Hold this original policy owner's source/revocation fence."""
        if own_commit_continuation is not None:
            raise _config6_policy_error(
                "PAPER_DEFAULT_POLICY_OWN_COMMIT_CONTINUATION_UNSUPPORTED"
            )
        from aq_next.paper_account_config import (
            PaperAccountConfigError, validate_config6_owner_generation_observation,
        )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner=_CONFIG6_POLICY_OWNER_ID,
            )
        except PaperAccountConfigError as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_OBSERVATION_INVALID") from exc

        thread_id = _policy_get_ident()
        with _config6_policy_owner_lock() as state:
            generation, state_digest = _config6_policy_snapshot_locked(state)
            issued = state.observations.get(id(verified))
            exact_issued = (
                issued is not None and issued[0]() is verified
                and issued[1] == _config6_policy_observation_snapshot(verified)
            )
            exact_current = (
                exact_issued
                and verified.owner_instance_nonce == state.nonce
                and verified.observation_generation == generation
                and verified.source_state_digest == state_digest
                and verified.state == "READY" and not verified.blockers
            )
            if not exact_current:
                raise _config6_policy_error("PAPER_DEFAULT_POLICY_GENERATION_STALE")
            state.pin_depth[thread_id] = state.pin_depth.get(thread_id, 0) + 1
            try:
                yield None
            finally:
                remaining = state.pin_depth.get(thread_id, 0) - 1
                if remaining > 0:
                    state.pin_depth[thread_id] = remaining
                else:
                    state.pin_depth.pop(thread_id, None)


    def _config6_policy_reload_commit() -> None:
        state = _CONFIG6_POLICY_OWNER_STATE
        try:
            with state.lock:
                if state.process_id != _policy_os.getpid() or not state.healthy:
                    raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE")
                if state.reloading:
                    state.nonce = _config6_policy_new_nonce()
                    state.revocation_generation += 1
                    state.observations.clear()
                    state.reloading = False
                state.loaded = True
                state.recovery_required = False
        except LedgerError:
            raise
        except Exception as exc:
            raise _config6_policy_error("PAPER_DEFAULT_POLICY_OWNER_STATE_UNAVAILABLE") from exc




    def instrument_key(value: object) -> str:
        """Return one stable key for config symbols and market-data IDs.

        Account configuration commonly uses ``600000.SH`` while the free
        market-data adapter uses the canonical ``CN.SH.600000`` form.  They
        identify the same A-share and must resolve to the same policy rule -- and
        to the same position when holdings are compared with research candidates.
        """
        if not isinstance(value, str):
            return ""
        value = value.strip().upper()
        if value.startswith(("CN.SH.", "CN.SZ.", "CN.BJ.")):
            code = value.rsplit(".", 1)[-1]
            if len(code) == 6 and code.isdigit():
                return value
        if "." in value:
            code, exchange = value.split(".", 1)
            if len(code) == 6 and code.isdigit() and exchange in {"SH", "SZ", "BJ"}:
                return f"CN.{exchange}.{code}"
        return value


    def _order_remaining_quantity(order: dict) -> int:
        terms = order.get("terms")
        if type(terms) is not dict or type(terms.get("quantity")) is not int:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
        quantity = terms["quantity"]
        progress = order.get("fill_progress")
        if progress is None:
            return quantity
        if type(progress) is not dict:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
        remaining = progress.get("remaining_quantity")
        if type(remaining) is not int or not 0 <= remaining <= quantity:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
        return remaining


    @dataclass(frozen=True)
    class PaperDefaultPolicy:
        policy_id: str
        # Every certified fee-schedule version, both sides.  All of them enter the
        # manifest: binding only the newest version would leave an edit to a
        # historical version invisible to the account's digest, and a trade dated
        # inside that older range is charged from it.
        fee_profiles: tuple[FeeProfile, ...]
        rules: tuple[SimulationRule, ...]
        known_at: str
        max_cash_fraction: str = "0.00"
        # None is elided to preserve the identity of policies created before
        # listing-age months became an account-owned policy term.
        minimum_listing_calendar_months: int | None = None
        max_pairs: int = 100000
        simulation_closeout_policy_id: str | None = None
        quantity_contract_id: str | None = None
        max_order_quantity: int | None = None
        partial_fill_policy_id: str | None = None
        capacity_policy_id: str | None = None
        participation_rate: str | None = None
        fee_policy_id: str | None = None
        minute_bar_source_provider_contract_ids: tuple[str, ...] | None = None
        configured_minute_replay_provider_contract_id: str | None = None
        # None is elided from serialization to preserve every legacy manifest.
        phase_execution_json: str | None = None
        # Separate daily mode; omitted values must not change legacy manifests.
        daily_open_json: str | None = None
        # None is elided so the D032 extension preserves every older manifest.
        daily_held_exit_json: str | None = None
        automatic_add_rules_json: str | None = None

        @property
        def effective_minimum_listing_calendar_months(self) -> int:
            return (
                12 if self.minimum_listing_calendar_months is None
                else self.minimum_listing_calendar_months
            )

        @property
        def selected_closeout_policy_id(self) -> str | None:
            return getattr(self, "_config6_selected_closeout_policy_id", None)

        @property
        def selected_closeout_policy_present(self) -> bool:
            return getattr(self, "_config6_selected_closeout_policy_present", False)

        @property
        def buy_profile(self) -> FeeProfile:
            """The newest version's buy profile, for callers that only need one."""
            return self._profile_for(CN_A_SHARE_PAPER_FEE_SCHEDULE[-1].version, "BUY")

        @property
        def sell_profile(self) -> FeeProfile:
            return self._profile_for(CN_A_SHARE_PAPER_FEE_SCHEDULE[-1].version, "SELL")

        def _profile_for(self, version: str, side: str) -> FeeProfile:
            wanted = f"{SCHEDULE_ID}-{version}-{side.lower()}"
            for profile in self.fee_profiles:
                if profile.profile_ref == wanted:
                    return profile
            raise LedgerError("PAPER_DEFAULT_FEE_VERSION_MISSING")

        def manifest(self):
            if self.automatic_add_rules_json is not None:
                from aq_next.execution.add_rules import validate_add_rules
                base = _copy_selected_closeout_binding(self, replace(self, automatic_add_rules_json=None))
                return {**base.manifest(), "automatic_add_rules": validate_add_rules(json.loads(self.automatic_add_rules_json))}
            if self.daily_held_exit_json is not None:
                from aq_next.execution.daily_held_exit import daily_held_exit_manifest
                return daily_held_exit_manifest(self)
            if self.daily_open_json is not None:
                from aq_next.execution.daily_open_policy import daily_policy_manifest
                return daily_policy_manifest(self)
            values = asdict(self)
            values.pop("automatic_add_rules_json")
            values.pop("daily_open_json")
            values.pop("daily_held_exit_json")
            closeout_policy_id = values.pop("simulation_closeout_policy_id")
            selected_closeout_policy_id = self.selected_closeout_policy_id
            selected_closeout_policy_present = self.selected_closeout_policy_present
            quantity_contract_id = values.pop("quantity_contract_id")
            max_order_quantity = values.pop("max_order_quantity")
            partial_fill_policy_id = values.pop("partial_fill_policy_id")
            capacity_policy_id = values.pop("capacity_policy_id")
            participation_rate = values.pop("participation_rate")
            fee_policy_id = values.pop("fee_policy_id")
            source_provider_contract_ids = values.pop("minute_bar_source_provider_contract_ids")
            configured_replay_provider_contract_id = values.pop(
                "configured_minute_replay_provider_contract_id"
            )
            phase_execution_json = values.pop("phase_execution_json")
            minimum_listing_calendar_months = values.pop(
                "minimum_listing_calendar_months"
            )
            if minimum_listing_calendar_months is not None and (
                isinstance(minimum_listing_calendar_months, bool)
                or type(minimum_listing_calendar_months) is not int
                or not _MIN_LISTING_CALENDAR_MONTHS[0]
                    <= minimum_listing_calendar_months
                    <= _MIN_LISTING_CALENDAR_MONTHS[1]
            ):
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
            is_partial = partial_fill_policy_id is not None
            has_partial_fields = any(value is not None for value in (
                partial_fill_policy_id, capacity_policy_id, participation_rate, fee_policy_id,
                source_provider_contract_ids, configured_replay_provider_contract_id,
            ))
            if has_partial_fields and (
                quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
                or closeout_policy_id != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                or partial_fill_policy_id != PAPER_PARTIAL_FILL
                or capacity_policy_id != PAPER_MINUTE_PARTICIPATION
                or fee_policy_id != ORDER_CUMULATIVE_GROSS_FEE_DELTA
                or type(participation_rate) is not str
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            if selected_closeout_policy_present and (
                not is_partial
                or selected_closeout_policy_id not in {
                    None, PAPER_SIMULATED_COMMIT_DEADLINE,
                }
                or closeout_policy_id != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            if not selected_closeout_policy_present and selected_closeout_policy_id is not None:
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            if is_partial:
                try:
                    participation = Decimal(participation_rate)
                except ArithmeticError as exc:
                    raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID") from exc
                participation_tuple = participation.as_tuple()
                if (
                    not participation.is_finite()
                    or not Decimal("0") < participation <= Decimal("1")
                    or participation_rate != participation_rate.strip()
                    or "e" in participation_rate.lower()
                    or format(participation, "f") != participation_rate
                    or len(participation_tuple.digits) > _COMPUTATION.max_decimal_digits
                    or max(0, -participation_tuple.exponent) > _COMPUTATION.max_decimal_digits
                ):
                    raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            if source_provider_contract_ids is not None and (
                type(source_provider_contract_ids) is not tuple
                or not source_provider_contract_ids
                or any(
                    type(value) is not str or not value or value != value.strip()
                    for value in source_provider_contract_ids
                )
                or len(source_provider_contract_ids) != len(set(source_provider_contract_ids))
                or not is_partial
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            if configured_replay_provider_contract_id is not None and (
                configured_replay_provider_contract_id
                    != CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
                or not is_partial
                or source_provider_contract_ids is not None
                or phase_execution_json is not None
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
            manifest = {
                "implementation": (
                    "paper-default-policy/9" if configured_replay_provider_contract_id is not None
                    else "paper-default-policy/8" if phase_execution_json is not None
                    else "paper-default-policy/7" if source_provider_contract_ids is not None
                    else "paper-default-policy/6" if is_partial
                    else "paper-default-policy/5" if quantity_contract_id is not None
                    else "paper-default-policy/4" if closeout_policy_id == PAPER_SIMULATED_COMMIT_DEADLINE
                    else "paper-default-policy/3" if closeout_policy_id == LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE
                    else "paper-default-policy/2"
                ),
                "origin": "PAPER_DEFAULT",
                "execution_timing": {
                    "policy_id": INTRADAY_MARKET_EVENT_TIMING,
                    "timezone": "Asia/Shanghai",
                    "sessions": [
                        {"start": "09:30:00", "end": "11:30:00"},
                        {"start": "13:00:00", "end": "15:00:00"},
                    ],
                },
                "event_allocation": {"policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION},
                # The rates themselves are already inside fee_profiles below; this
                # block adds the provenance (which source, published when, and
                # whether the value is a statutory rate or an assumption) so the
                # account records what it relied on, not just the numbers.
                "fee_schedule": fee_schedule_binding(),
                **values,
            }
            if minimum_listing_calendar_months is not None:
                manifest["listing_age_policy"] = {
                    "schema_id": _LISTING_AGE_POLICY_SCHEMA_ID,
                    "basis": "CALENDAR_MONTHS",
                    "minimum_months": minimum_listing_calendar_months,
                    "leap_day_rule": "CLAMP_TO_LAST_DAY_OF_MONTH",
                }
            if quantity_contract_id is not None:
                manifest["quantity_contract"] = {
                    "contract_id": quantity_contract_id,
                    "rule_version": EXCHANGE_RULE_VERSION,
                    "max_order_quantity": max_order_quantity,
                }
            if closeout_policy_id is not None:
                manifest["simulation_closeout"] = {
                    "policy_id": closeout_policy_id,
                    "execution_mode": "PAPER_SIMULATION",
                    "reference_interval_seconds": PAPER_SIMULATION_REFERENCE_SECONDS,
                    "timestamp_alignment": "MINUTE",
                    "settle_after_seconds": PAPER_SIMULATION_SETTLE_SECONDS,
                }
                if closeout_policy_id == PAPER_SIMULATED_COMMIT_DEADLINE:
                    manifest["simulation_closeout"]["capacity_policy_id"] = (
                        PAPER_SIMULATED_BAR_VOLUME_BUDGET
                    )
                elif closeout_policy_id == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE:
                    manifest["simulation_closeout"]["capacity_policy_id"] = (
                        PAPER_MINUTE_PARTICIPATION
                    )
            if selected_closeout_policy_present:
                manifest["selected_closeout_policy_id"] = selected_closeout_policy_id
            if is_partial:
                manifest["partial_fill"] = {
                    "policy_id": partial_fill_policy_id,
                    "capacity_policy_id": capacity_policy_id,
                    "participation_rate": participation_rate,
                    "fee_policy_id": fee_policy_id,
                }
            if source_provider_contract_ids is not None:
                manifest["minute_bar_source"] = {
                    "contract_id": PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
                    "provider_contract_ids": list(source_provider_contract_ids),
                    "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
                    "volume_unit": "SHARE",
                    "price_basis": "RAW",
                    "timestamp_basis": "END",
                    "interval_seconds": 60,
                    "rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
                }
            if configured_replay_provider_contract_id is not None:
                manifest["configured_minute_replay"] = {
                    "provider_contract_id": configured_replay_provider_contract_id,
                }
            if phase_execution_json is not None:
                if source_provider_contract_ids is None or not is_partial:
                    raise LedgerError("PAPER_PHASE_POLICY_BINDING_INVALID")
                try:
                    phase_execution = json.loads(phase_execution_json)
                    source_manifest = dict(manifest)
                    source_manifest.pop("listing_age_policy", None)
                    source_manifest["implementation"] = "paper-default-policy/7"
                    source = minute_bar_source_capability(source_manifest)
                    from aq_next.data.paper_phase_evidence import validate_phase_manifest_block

                    block = validate_phase_manifest_block(
                        phase_execution,
                        expected_minute_source_ids=tuple(source["provider_contract_ids"]),
                        expected_minute_participation_rate=participation_rate,
                    )
                    if block.canonical_json != phase_execution_json:
                        raise ValueError("phase block is not canonical")
                except Exception as exc:
                    raise LedgerError("PAPER_PHASE_POLICY_BINDING_INVALID") from exc
                manifest["implementation"] = "paper-default-policy/8"
                manifest["phase_execution"] = json.loads(phase_execution_json)
            return manifest

        def _require_paper_default(self, account) -> None:
            if account.get("origin") != "PAPER_DEFAULT":
                raise LedgerError("PAPER_DEFAULT_POLICY_SCOPE")

        def resources(self, terms: OrderTerms, account) -> Resources:
            if self.daily_held_exit_json is not None:
                from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
                enforce_daily_held_exit_request(
                    self, instrument_id=terms.instrument_id, side=terms.side,
                    calendar_id=terms.calendar_id,
                )
            self._require_paper_default(account)
            self._require_fill_policy(terms)
            if self.partial_fill_policy_id is not None and terms.side == "SELL":
                _, profile, context = self._inputs(terms, account, partial_sell=True)
                try:
                    bound = bound_partial_sell_fee_shortfall(
                        profile, context, maximum_quantity=terms.quantity,
                        sell_price_lower=format(money(terms.limit_price), "f"),
                        sell_price_upper=format(money(self._rule(terms).upper), "f"),
                        parameter_values={}, policy=_COMPUTATION,
                    )
                except Exception as exc:
                    raise LedgerError("PAPER_DEFAULT_PARTIAL_SELL_RESERVE_UNPROVEN") from exc
                if terms.quantity > int(context.sellable_shares):
                    raise LedgerError("INSUFFICIENT_SELLABLE")
                provenance = (
                    f"{bound.proof_policy_id}:{bound.profile_ref}:{bound.profile_digest}:"
                    f"q={bound.maximum_quantity}:"
                    f"price={format(bound.sell_price_lower, 'f')}..{format(bound.sell_price_upper, 'f')}"
                )
                return Resources(bound.cash_required, terms.quantity, provenance)
            request, profile, context = self._inputs(terms, account)
            try:
                candidate = compute_resource_bound(request, profile, context)
                checked = recompute_verified_resources(request, profile, context, candidate)
            except Exception as exc:
                raise LedgerError("PAPER_DEFAULT_RESOURCE_BOUND_FAILED") from exc
            if terms.side == "BUY" and checked.cash_required > money(account["initial_cash"]) * Decimal(self.max_cash_fraction):
                raise LedgerError("ORDER_CASH_RISK_LIMIT")
            return Resources(checked.cash_required, checked.shares_required, "PAPER_DEFAULT_FINITE_DOMAIN")

        def _require_fill_policy(self, terms: OrderTerms) -> None:
            if self.partial_fill_policy_id is None:
                if terms.fill_policy_id is not None:
                    raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
                return
            from aq_next.persistence.ledger import PAPER_DAILY_OPEN_PARTIAL_FILL
            expected = PAPER_DAILY_OPEN_PARTIAL_FILL if self.daily_open_json is not None else PAPER_PARTIAL_FILL
            if (
                self.partial_fill_policy_id != expected
                or terms.fill_policy_id != self.partial_fill_policy_id
            ):
                raise LedgerError("PARTIAL_FILL_POLICY_BINDING_MISMATCH")

        def _account_instrument_identity(self, value: object):
            if self.partial_fill_policy_id is not None:
                return canonical_instrument_identity(value)
            return self._instrument_key(value)

        def validate_phase_price(self, terms: OrderTerms, evidence) -> None:
            """Validate deterministic A-share price bounds for a `/9` event.

            This deliberately omits the `/8` minute-bar evidence validator.  The
            Ledger separately binds the source capability, phase manifest,
            physical identity, and capacity before calling this price-only rule.
            """
            self._require_fill_policy(terms)
            if (
                type(evidence) is not dict
                or evidence.get("kind") != "PHASE_EVENT"
                or evidence.get("origin") != _PAPER_ORIGIN
                or evidence.get("execution_mode") != "PAPER_SIMULATION"
                or evidence.get("definition") != "PAPER_SIMULATED_PHASE_EVENT"
                or canonical_instrument_identity(evidence.get("instrument_id"))
                    != canonical_instrument_identity(terms.instrument_id)
                or evidence.get("target_date") != terms.target_date
                or evidence.get("policy_id") != self.policy_id
                or evidence.get("price_basis") != "RAW"
            ):
                raise LedgerError("PAPER_DEFAULT_PHASE_EVENT_INVALID")
            try:
                price = money(evidence["price"])
                available_at = instant(evidence["available_at"])
                occurred_at = instant(evidence["occurred_at"])
                rule = self._rule(terms)
                if (
                    available_at.isoformat() != evidence["available_at"]
                    or occurred_at > available_at
                    or not money(rule.lower) <= price <= money(rule.upper)
                ):
                    raise ValueError("phase price or availability is invalid")
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
                raise LedgerError("PAPER_DEFAULT_PHASE_EVENT_INVALID") from None

        def validate_event(self, terms: OrderTerms, evidence) -> None:
            if self.daily_held_exit_json is not None:
                from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
                enforce_daily_held_exit_request(
                    self, instrument_id=terms.instrument_id, side=terms.side,
                    calendar_id=terms.calendar_id,
                )
            self._require_fill_policy(terms)
            if self.daily_open_json is not None:
                from aq_next.execution.daily_open_policy import validate_daily_event
                validate_daily_event(self, terms, evidence)
                return
            if self.minute_bar_source_provider_contract_ids is not None:
                kind = evidence.get("kind") if type(evidence) is dict else None
                if kind == "EVENT":
                    if (
                        evidence.get("source_evidence_contract_id")
                            != PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID
                        or evidence.get("source_provider_contract_id")
                            not in self.minute_bar_source_provider_contract_ids
                        or evidence.get("phase_contract_id")
                            != PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID
                        or evidence.get("source_rule_version")
                            != PAPER_CONTINUOUS_BAR_RULE_VERSION
                    ):
                        raise LedgerError("MINUTE_BAR_SOURCE_EVIDENCE_INVALID")
                elif kind not in {"MISSING", "CONFLICT"}:
                    raise LedgerError("MINUTE_BAR_SOURCE_EVIDENCE_INVALID")
            evidence_instrument = evidence.get("instrument_id")
            configured_replay_contract_id = (
                self.configured_minute_replay_provider_contract_id
            )
            configured_synthetic_replay_event = (
                configured_replay_contract_id
                    == CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
                and evidence.get("origin") == "SYNTHETIC"
                and evidence.get("kind") == "EVENT"
                and evidence.get("source_provider") == _CONFIGURED_MINUTE_REPLAY_PROVIDER_ID
                and evidence.get("source_provider_contract_id") == configured_replay_contract_id
                and evidence.get("source_evidence_contract_id")
                    == PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID
                and evidence.get("replay_evidence_class")
                    == "USER_CONFIGURED_LOCAL_MINUTE_REPLAY"
                and evidence.get("rights_status") == "UNKNOWN"
                and evidence.get("publisher_available_at_status") == "UNKNOWN"
                and evidence.get("queue_fill_evidence") is False
                and evidence.get("executable_capacity_evidence") is False
                and evidence.get("paper_data_eligible") is False
            )
            if self.partial_fill_policy_id is not None:
                identity_matches = (
                    canonical_instrument_identity(evidence_instrument)
                    == canonical_instrument_identity(terms.instrument_id)
                )
            else:
                identity_matches = evidence_instrument == terms.instrument_id
            if (
                (evidence.get("origin") != _PAPER_ORIGIN
                 and not configured_synthetic_replay_event)
                or not identity_matches
                or evidence.get("target_date") != terms.target_date
                or evidence.get("price_basis") != "RAW"
                or evidence.get("policy_id") != self.policy_id
            ):
                raise LedgerError("EVENT_BINDING_INVALID")
            if evidence.get("kind") != "EVENT":
                if evidence.get("kind") != "NO_EVENT":
                    raise LedgerError("PAPER_DEFAULT_EVENT_NOT_PROVEN")
                try:
                    instant(evidence["available_at"])
                    instant(evidence["coverage_start"])
                    instant(evidence["coverage_end"])
                except (KeyError, TypeError, ValueError, LedgerError):
                    raise LedgerError("PAPER_DEFAULT_EVENT_INVALID") from None
                if (
                    evidence.get("timing_policy_id") != INTRADAY_MARKET_EVENT_TIMING
                    or not isinstance(evidence.get("execution_policy_digest"), str)
                ):
                    raise LedgerError("PAPER_DEFAULT_EVENT_INVALID")
                return

            rule = self._rule(terms)
            try:
                price = money(evidence["price"])
                if not money(rule.lower) <= price <= money(rule.upper):
                    raise LedgerError("PRICE_OUTSIDE_BOUND_RULE_DOMAIN")
                instant(evidence["available_at"])
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PAPER_DEFAULT_EVENT_INVALID") from None

            common_valid = (
                evidence.get("fee_resolution") == "DETERMINED"
                and isinstance(evidence.get("occurred_at"), str)
                and isinstance(evidence.get("event_reference"), str)
                and bool(evidence["event_reference"].strip())
                and evidence.get("timing_policy_id") == INTRADAY_MARKET_EVENT_TIMING
                and isinstance(evidence.get("execution_policy_digest"), str)
            )
            if evidence.get("execution_mode") == "PAPER_SIMULATION":
                # A free minute quote is not an exchange trade or an executable
                # order-book capacity claim.  The distinct evidence vocabulary is
                # intentionally required for the product's simulated fill path.
                is_partial = self.partial_fill_policy_id is not None
                simulation_valid = (
                    evidence.get("definition") == "PAPER_SIMULATED_INTRADAY_QUOTE"
                    and evidence.get("liquidity_basis") == "PAPER_SIMULATED_QUOTE"
                    and type(evidence.get("simulation_quantity")) is int
                    and (
                        evidence["simulation_quantity"] >= 0
                        if is_partial else evidence["simulation_quantity"] >= terms.quantity
                    )
                    and isinstance(evidence.get("source_provider"), str)
                    and bool(evidence["source_provider"].strip())
                    and isinstance(evidence.get("source_quote_hash"), str)
                    and len(evidence["source_quote_hash"]) == 64
                    and isinstance(evidence.get("source_quote_time"), str)
                )
                try:
                    if simulation_valid:
                        instant(evidence["source_quote_time"])
                except (TypeError, ValueError, LedgerError):
                    simulation_valid = False
                if not common_valid or not simulation_valid:
                    raise LedgerError("PAPER_DEFAULT_SIMULATION_EVIDENCE_REQUIRED")
                if is_partial:
                    self._validate_partial_bar(evidence)
                    return
                if self.simulation_closeout_policy_id == PAPER_SIMULATED_COMMIT_DEADLINE and (
                    type(evidence.get("source_volume")) is not int
                    or evidence["source_volume"] < 0
                    or evidence["simulation_quantity"] != evidence["source_volume"]
                    or evidence.get("simulation_capacity_policy_id")
                    != PAPER_SIMULATED_BAR_VOLUME_BUDGET
                ):
                    raise LedgerError("PAPER_DEFAULT_SIMULATION_CAPACITY_EVIDENCE_REQUIRED")
                if self.simulation_closeout_policy_id is not None and (
                    self.simulation_closeout_policy_id not in {
                        LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
                        PAPER_SIMULATED_COMMIT_DEADLINE,
                        PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
                    }
                    or evidence.get("simulation_closeout_policy_id")
                    != self.simulation_closeout_policy_id
                    or evidence.get("reference_interval_seconds")
                    != PAPER_SIMULATION_REFERENCE_SECONDS
                    or evidence.get("timestamp_alignment") != "MINUTE"
                ):
                    raise LedgerError("PAPER_DEFAULT_SIMULATION_CLOSEOUT_EVIDENCE_REQUIRED")
                return

            if (
                not common_valid
                or evidence.get("definition") != "QUALIFIED_INTRADAY_EXECUTABLE_EVENT"
                or evidence.get("liquidity_basis") not in {"TRADE", "ORDER_BOOK"}
                or type(evidence.get("executable_quantity")) is not int
                or evidence["executable_quantity"] < terms.quantity
            ):
                raise LedgerError("PAPER_DEFAULT_LIQUIDITY_EVIDENCE_REQUIRED")

        def _validate_partial_bar(self, evidence) -> None:
            if self.daily_open_json is not None:
                from aq_next.execution.daily_open_policy import validate_daily_bar
                validate_daily_bar(self, evidence)
                return
            if (
                self.simulation_closeout_policy_id != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                or self.capacity_policy_id != PAPER_MINUTE_PARTICIPATION
                or evidence.get("simulation_closeout_policy_id")
                != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                or evidence.get("reference_interval_seconds") != PAPER_SIMULATION_REFERENCE_SECONDS
                or evidence.get("timestamp_alignment") != "MINUTE"
                or evidence.get("simulation_capacity_policy_id") != PAPER_MINUTE_PARTICIPATION
                or evidence.get("source_volume_unit") != "SHARE"
                or evidence.get("participation_rate") != self.participation_rate
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_EVIDENCE_REQUIRED")
            volume = evidence.get("source_volume")
            if (
                type(volume) is not int or volume < 0
                or volume >= 10 ** _COMPUTATION.max_decimal_digits
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_EVIDENCE_REQUIRED")
            try:
                rate = Decimal(self.participation_rate)
                rate_tuple = rate.as_tuple()
                if (
                    not rate.is_finite() or rate <= 0 or rate > 1
                    or len(rate_tuple.digits) > _COMPUTATION.max_decimal_digits
                    or max(0, -rate_tuple.exponent) > _COMPUTATION.max_decimal_digits
                ):
                    raise ValueError("invalid participation rate")
                numerator = int("".join(str(digit) for digit in rate_tuple.digits) or "0")
                if rate_tuple.sign:
                    numerator = -numerator
                exponent = rate_tuple.exponent
                if exponent >= 0:
                    numerator *= 10 ** exponent
                    denominator = 1
                else:
                    denominator = 10 ** (-exponent)
                capacity = volume * numerator // denominator
                start = instant(evidence["bar_start"])
                end = instant(evidence["bar_end"])
                occurred = instant(evidence["occurred_at"])
                quote_time = instant(evidence["source_quote_time"])
                available = instant(evidence["available_at"])
            except (ArithmeticError, KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_EVIDENCE_REQUIRED") from None
            if (
                evidence.get("bar_timestamp_basis") != "END"
                or end - start != timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
                or start.second != 0 or start.microsecond != 0
                or end.second != 0 or end.microsecond != 0
                or occurred != end or quote_time != end or available < end
                or evidence.get("simulation_quantity") != capacity
            ):
                raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_EVIDENCE_REQUIRED")

        def fee(self, terms: OrderTerms, price, evidence) -> str:
            return format(self.fee_breakdown(terms, price, evidence)[0], "f")

        def fee_breakdown(self, terms: OrderTerms, price, evidence) -> tuple[Decimal, tuple[tuple[str, str], ...]]:
            """The total *and* the named components behind it.

            A single TOTAL is a display convenience, not the fee semantics: an
            operator has to be able to see that the 5.00 minimum floored the
            commission alone and did not absorb the transfer fee or the stamp duty,
            and which version of which rule produced each number.  Returning both
            lets the ledger record the breakdown beside the total instead of
            replacing one opaque number with another.
            """
            self.validate_event(terms, evidence)
            # Resolved outside the try: a trade date with no certified fee version
            # is a different fault from arithmetic that failed, and the caller
            # needs to tell them apart.
            profile = self._profile(terms)
            subject = Subject(terms.instrument_id, _PAPER_MARKET, _PAPER_SECURITY_CLASS, "CNY", terms.target_date)
            context = FeeContext(
                "paper-post-context@1", "paper-account", "paper-proposal", "paper-subject@1",
                subject, terms.side, str(terms.quantity), "CNY", "post", "post",
                evidence["available_at"], _PAPER_INVESTOR_CLASS, "0.00", str(terms.quantity),
            )
            try:
                result = calculate_fee(
                    profile, context, quantity=str(terms.quantity), price=format(price, "f"),
                    parameter_values={}, policy=_COMPUTATION,
                    gross_rounding=Rounding("0.01", "EXACT"),
                )
            except Exception as exc:
                raise LedgerError("PAPER_DEFAULT_FEE_CALCULATION_FAILED") from exc
            return result.total, tuple(
                (line_id, format(amount, "f")) for line_id, amount in result.line_amounts
            )

        def fee_breakdown_for_gross(
            self,
            terms: OrderTerms,
            cumulative_gross: Decimal,
            cumulative_quantity: int,
            evidence: dict,
        ) -> tuple[Decimal, tuple[tuple[str, str], ...]]:
            """Return original FeeProfile charges for exact cumulative partial gross."""
            self._require_fill_policy(terms)
            if (
                self.partial_fill_policy_id is None
                or not isinstance(cumulative_gross, Decimal)
                or not cumulative_gross.is_finite()
                or type(cumulative_quantity) is not int
                or not 0 <= cumulative_quantity <= terms.quantity
            ):
                raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_INPUT_INVALID")
            self.validate_event(terms, evidence)
            return self._fee_breakdown_for_gross_core(
                terms, cumulative_gross, cumulative_quantity, evidence,
            )

        def fee_breakdown_for_phase_gross(
            self,
            terms: OrderTerms,
            cumulative_gross: Decimal,
            cumulative_quantity: int,
            evidence: dict,
        ) -> tuple[Decimal, tuple[tuple[str, str], ...]]:
            """Calculate the existing cumulative FeeProfile total for a phase fill.

            A `/9` phase event has its own typed Ledger validation and must not be
            sent through the `/8` minute-event validator.  This helper contributes
            arithmetic only; it does not qualify or authorize phase evidence.
            """
            self._require_fill_policy(terms)
            if (
                self.partial_fill_policy_id is None
                or not isinstance(cumulative_gross, Decimal)
                or not cumulative_gross.is_finite()
                or type(cumulative_quantity) is not int
                or not 0 <= cumulative_quantity <= terms.quantity
                or type(evidence) is not dict
            ):
                raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_INPUT_INVALID")
            try:
                available_at = instant(evidence["available_at"])
                if evidence["available_at"] != available_at.isoformat():
                    raise ValueError("noncanonical availability timestamp")
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_INPUT_INVALID") from None
            return self._fee_breakdown_for_gross_core(
                terms, cumulative_gross, cumulative_quantity, evidence,
            )

        def _fee_breakdown_for_gross_core(
            self,
            terms: OrderTerms,
            cumulative_gross: Decimal,
            cumulative_quantity: int,
            evidence: dict,
        ) -> tuple[Decimal, tuple[tuple[str, str], ...]]:
            try:
                gross = money(cumulative_gross)
                if cumulative_quantity == 0:
                    if gross != 0:
                        raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_INPUT_INVALID")
                else:
                    rule = self._rule(terms)
                    limit = money(terms.limit_price)
                    if terms.side == "BUY":
                        lower, upper = money(rule.lower), min(money(rule.upper), limit)
                    else:
                        lower, upper = max(money(rule.lower), limit), money(rule.upper)
                    with localcontext() as arithmetic:
                        arithmetic.prec = 50
                        minimum_gross = Decimal(cumulative_quantity) * lower
                        maximum_gross = Decimal(cumulative_quantity) * upper
                    if not minimum_gross <= gross <= maximum_gross:
                        raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_INPUT_INVALID")
                profile = self._profile(terms)
                subject = Subject(
                    terms.instrument_id, _PAPER_MARKET, _PAPER_SECURITY_CLASS,
                    "CNY", terms.target_date,
                )
                context = FeeContext(
                    "paper-partial-context@1", "paper-account", "paper-order",
                    "paper-subject@1", subject, terms.side,
                    str(cumulative_quantity), "CNY", "partial", "partial",
                    evidence["available_at"], _PAPER_INVESTOR_CLASS, "0.00",
                    str(cumulative_quantity),
                )
                result = calculate_fee_for_gross(
                    profile, context, quantity=str(cumulative_quantity),
                    gross=format(gross, "f"), parameter_values={}, policy=_COMPUTATION,
                )
            except LedgerError:
                raise
            except Exception as exc:
                raise LedgerError("PAPER_DEFAULT_CUMULATIVE_FEE_CALCULATION_FAILED") from exc
            return result.total, tuple(
                (line_id, format(amount, "f")) for line_id, amount in result.line_amounts
            )

        def _profile(self, terms: OrderTerms) -> FeeProfile:
            """The version in force on the *trade* date, not on today's date.

            Selecting by side alone silently repriced history: a sell dated inside
            2022-04-29..2023-08-27 was charged the post-2023 stamp duty.  A date
            outside every certified version fails closed instead of borrowing the
            newest rates.
            """
            try:
                version = select_fee_schedule_version(terms.target_date)
            except FeeScheduleNotCertified as exc:
                raise LedgerError("PAPER_DEFAULT_FEE_VERSION_NOT_CERTIFIED") from exc
            return self._profile_for(version.version, terms.side)

        @staticmethod
        def _instrument_key(value: object) -> str:
            return instrument_key(value)

        def rule_for_instrument(self, instrument_id: object) -> SimulationRule:
            key = self._instrument_key(instrument_id)
            matches = [rule for rule in self.rules if self._instrument_key(rule.instrument_id) == key]
            if len(matches) != 1:
                raise LedgerError("INSTRUMENT_NOT_SUPPORTED")
            return matches[0]

        def _rule(self, terms: OrderTerms) -> SimulationRule:
            return self.rule_for_instrument(terms.instrument_id)

        def exchange_quantity_rule_for(self, instrument_id: str, target_date: str):
            """Return the dated exchange rule after checking this policy's risk cap.

            ``SimulationRule.buy_step`` is still part of the persisted policy
            schema.  Under the opt-in quantity contract it carries the exchange
            increment, while ``max_quantity`` carries this policy's independent
            per-order risk cap, clipped to the exchange's absolute maximum.
            """
            if self.quantity_contract_id is None:
                return None
            if (self.quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
                    or type(self.max_order_quantity) is not int
                    or not 1 <= self.max_order_quantity <= 1_000_000):
                raise LedgerError("PAPER_DEFAULT_QUANTITY_RULE_INVALID")
            certified = quantity_rule_for(instrument_id, target_date)
            rule = self.rule_for_instrument(instrument_id)
            expected_cap = min(self.max_order_quantity, certified.maximum)
            if rule.buy_step != certified.buy_step or rule.max_quantity != expected_cap:
                raise LedgerError("PAPER_DEFAULT_QUANTITY_RULE_INVALID")
            return certified

        def validate_quantity(
            self, *, instrument_id: str, side: str, quantity: int,
            target_date: str,
        ):
            """Validate a quantity against v5 exchange bounds and this risk cap.

            Older policies deliberately keep their original quantity contract.
            The Coordinator adds the board-specific sell-lot and tail check before
            it can accept a v5 SELL.  This method checks the dated minimum for BUYs
            and the absolute/risk maxima for both sides.
            """
            if self.daily_held_exit_json is not None:
                from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
                enforce_daily_held_exit_request(
                    self, instrument_id=instrument_id, side=side,
                )
            certified = self.exchange_quantity_rule_for(instrument_id, target_date)
            if certified is None:
                return None
            if side not in {"BUY", "SELL"} or type(quantity) is not int or quantity <= 0:
                raise LedgerError("INVALID_ORDER")
            if quantity > certified.maximum:
                raise LedgerError("EXCHANGE_QUANTITY_LIMIT_INVALID")
            rule = self.rule_for_instrument(instrument_id)
            if quantity > rule.max_quantity:
                raise LedgerError("QUANTITY_LIMIT_INVALID")
            if side == "BUY":
                if quantity < certified.buy_minimum:
                    raise LedgerError("QUANTITY_BELOW_EXCHANGE_MINIMUM")
                if quantity % certified.buy_step:
                    raise LedgerError("QUANTITY_STEP_INVALID")
            return certified

        def _inputs(self, terms: OrderTerms, account, *, partial_sell: bool = False):
            self._require_fill_policy(terms)
            self._require_paper_default(account)
            rule, profile = self._rule(terms), self._profile(terms)
            minimum = rule.buy_step
            if self.quantity_contract_id is not None:
                exchange_rule = self.validate_quantity(
                    instrument_id=terms.instrument_id, side=terms.side,
                    quantity=terms.quantity, target_date=terms.target_date,
                )
                minimum = exchange_rule.buy_minimum
            at = account.get("_read_at")
            if not isinstance(at, str):
                raise LedgerError("PAPER_DEFAULT_CLOCK_BINDING_REQUIRED")
            if instant(self.known_at) > instant(at):
                raise LedgerError("POLICY_NOT_YET_KNOWN")
            fraction = Decimal(self.max_cash_fraction)
            if not fraction.is_finite() or not 0 < fraction <= 1:
                raise LedgerError("INVALID_RISK_FRACTION")
            wanted_instrument = self._account_instrument_identity(terms.instrument_id)
            holdings = sum(
                lot["quantity"] for lot in account["lots"]
                if self._account_instrument_identity(lot["instrument_id"]) == wanted_instrument
            )
            pending_buys = sum(
                _order_remaining_quantity(order) for order in account["orders"].values()
                if order["state"] in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}
                and order["terms"]["side"] == "BUY"
                and self._account_instrument_identity(order["terms"]["instrument_id"]) == wanted_instrument
            )
            if terms.side == "BUY" and holdings + pending_buys + terms.quantity > rule.max_position:
                raise LedgerError("POSITION_RISK_LIMIT")
            sellable = sum(
                lot["quantity"] for lot in account["lots"]
                if self._account_instrument_identity(lot["instrument_id"]) == wanted_instrument
                and lot["sellable_date"] <= terms.target_date
            )
            subject = Subject(terms.instrument_id, _PAPER_MARKET, _PAPER_SECURITY_CLASS, "CNY", terms.target_date)
            context = FeeContext(
                "paper-context@1", account["account_id"], "proposal", "paper-subject@1", subject,
                terms.side, str(terms.quantity), "CNY", str(account["version"]), str(account["version"]),
                at, _PAPER_INVESTOR_CLASS, account["cash"], str(sellable),
            )
            if partial_sell:
                if self.partial_fill_policy_id is None or terms.side != "SELL":
                    raise LedgerError("PAPER_DEFAULT_PARTIAL_FILL_POLICY_INVALID")
                return None, profile, context
            # Only the *worst* attainable price is evaluated: for a BUY that is the
            # highest payable price (the limit), for a SELL the lowest receivable
            # price (also the limit).  Spanning the whole rule range instead made the
            # grid enormous -- a sell at 9.95 spanned [9.95, 100000.00], about ten
            # million points against a max_pairs ceiling of 100000, so every
            # realistic sell failed with COMPUTATION_LIMIT and the account could
            # never be closed; a buy above roughly 1000.99 failed the same way.
            #
            # Evaluating one price is only sound because it covers a wider domain,
            # so that domain is *declared* here rather than left as a comment.  The
            # ledger's own acceptance rule (``price <= limit`` for a BUY, ``>=`` for
            # a SELL, inside the rule band) is what ``covered_lower``/``covered_upper``
            # state, and ``core.covering`` re-derives the monotonicity that makes the
            # endpoint the worst price from the fee profile itself.  If that cannot be
            # established -- a capped or negative rate, or rounding that could outrun
            # the gross -- the bound fails closed with BOUND_COVERAGE_UNPROVEN instead
            # of quietly reserving too little.
            worst = format(money(terms.limit_price), "f")
            lower = upper = worst
            if terms.side == "BUY":
                coverage = MonotoneCoverageClaim(
                    covered_lower=format(money(rule.lower), "f"),
                    covered_upper=worst,
                    direction="NON_DECREASING",
                )
            else:
                coverage = MonotoneCoverageClaim(
                    covered_lower=worst,
                    covered_upper=format(money(rule.upper), "f"),
                    direction="NON_INCREASING",
                )
                if self.quantity_contract_id is not None:
                    # A STAR odd-lot tail may be only one share.  At that size the
                    # fee schedule's cent-rounding headroom can exceed one cent's
                    # gross movement, so monotonicity is not a sufficient proof.
                    # In that case enumerate the complete attainable SELL range;
                    # the existing computation-pair bound still refuses ranges
                    # too wide to establish exactly.
                    try:
                        check_coverage(
                            claim=coverage, profile=profile, side=terms.side,
                            quantity=terms.quantity, evaluated=(money(worst),),
                        )
                    except CoverageUnproven:
                        upper = format(money(rule.upper), "f")
                        coverage = None
            step = rule.buy_step if terms.side == "BUY" else 1
            request = BoundRequest(
                "paper-request@1", "proposal", account["account_id"], str(account["version"]),
                str(account["version"]), "paper-subject@1", subject, terms.side, str(terms.quantity),
                terms.limit_price, at, GridPriceDomain(lower, upper, "0.01", "0"),
                ("paper-rule@1",), profile.profile_ref, "paper-context@1",
                RuleProjection("paper-subject@1", terms.side,
                               str(minimum if terms.side == "BUY" else 1), str(rule.max_quantity), str(step),
                               rule.lower, rule.upper), PriceModelProjection((_PAPER_MARKET,)),
                CalendarProjection(terms.target_date), Rounding("0.01", "EXACT"),
                Rounding("0.01", "CEILING"), (), _COMPUTATION, (("paper-rule@1", self.known_at),),
                coverage=coverage,
            )
            return request, profile, context


    def _fee_profiles(known_at: str) -> tuple[FeeProfile, ...]:
        """Every certified schedule version, both sides, for one policy identity.

        The policy carries the whole schedule rather than one pair of profiles: a
        trade is charged from the version in force on its own trade date, and
        binding only the newest version would leave an edit to a historical one
        invisible to the account's digest.
        """
        return tuple(
            build_fee_profile(side, version, known_at)
            for version in CN_A_SHARE_PAPER_FEE_SCHEDULE
            for side in ("BUY", "SELL")
        )


    def paper_default_policy_from_config(
        *,
        policy_id: str,
        known_at: str,
        instruments: tuple[str, ...],
        lower: str = "0.01",
        upper: str = "100000.00",
        max_position_lots: int = 1,
        max_cash_fraction: str = "0.20",
        simulation_closeout_policy_id: str | None = None,
        quantity_contract_id: str | None = None,
        max_order_quantity: int | None = None,
        partial_fill_policy_id: str | None = None,
        capacity_policy_id: str | None = None,
        participation_rate: str | None = None,
        fee_policy_id: str | None = None,
        minute_bar_source_provider_contract_ids: tuple[str, ...] | None = None,
        configured_minute_replay_provider_contract_id: str | None = None,
        minimum_listing_calendar_months: int | None = None,
    ) -> PaperDefaultPolicy:
        """Build a fail-closed policy bound to configured instrument identifiers.

        ``max_position_lots`` and ``max_cash_fraction`` are the account's risk
        envelope, and both used to be pinned to the tightest possible value: one
        board lot per instrument and 20% of initial cash per order.  That made
        accumulation, scaling in and any position-sizing study impossible -- a
        single lot of a low-priced name used well under 1% of the account, while a
        single lot of a high-priced one exceeded it entirely.  They are now
        operator choices, but every one of them is validated here and the defaults
        keep the previous conservative behaviour, so an omitted value changes
        nothing.

        Without the opt-in quantity contract, ``buy_step`` stays pinned to the
        board lot.  Under that contract, the exchange increment and minimum are
        persisted separately from the operator's per-order risk cap.
        """
        if type(policy_id) is not str or not policy_id:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if quantity_contract_id is not None and (
            type(quantity_contract_id) is not str
            or quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
        ):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if minimum_listing_calendar_months is not None and (
            isinstance(minimum_listing_calendar_months, bool)
            or type(minimum_listing_calendar_months) is not int
            or not _MIN_LISTING_CALENDAR_MONTHS[0]
                <= minimum_listing_calendar_months
                <= _MIN_LISTING_CALENDAR_MONTHS[1]
        ):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if quantity_contract_id is None:
            if max_order_quantity is not None:
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        elif type(max_order_quantity) is not int or not 1 <= max_order_quantity <= 1_000_000:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if simulation_closeout_policy_id not in {
            None,
            LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
            PAPER_SIMULATED_COMMIT_DEADLINE,
            PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        }:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        partial_values = (
            partial_fill_policy_id, capacity_policy_id, participation_rate, fee_policy_id,
        )
        partial_enabled = any(value is not None for value in partial_values)
        execution_closeout_policy_id = simulation_closeout_policy_id
        selected_closeout_policy_id = None
        selected_closeout_policy_present = False
        source_enabled = minute_bar_source_provider_contract_ids is not None
        if source_enabled and (
            type(minute_bar_source_provider_contract_ids) is not tuple
            or not minute_bar_source_provider_contract_ids
            or any(
                type(value) is not str or not value or value != value.strip()
                for value in minute_bar_source_provider_contract_ids
            )
            or len(minute_bar_source_provider_contract_ids)
                != len(set(minute_bar_source_provider_contract_ids))
        ):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if source_enabled and not partial_enabled:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if configured_minute_replay_provider_contract_id is not None and (
            type(configured_minute_replay_provider_contract_id) is not str
            or configured_minute_replay_provider_contract_id
                != CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
            or not partial_enabled
            or source_enabled
        ):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if partial_enabled:
            if (
                quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
                or partial_fill_policy_id != PAPER_PARTIAL_FILL
                or capacity_policy_id != PAPER_MINUTE_PARTICIPATION
                or fee_policy_id != ORDER_CUMULATIVE_GROSS_FEE_DELTA
                or type(participation_rate) is not str
            ):
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
            if simulation_closeout_policy_id == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE:
                execution_closeout_policy_id = PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            elif simulation_closeout_policy_id in {
                None, PAPER_SIMULATED_COMMIT_DEADLINE,
            }:
                # CONFIG/6 carries the user's optional closeout choice in this
                # existing argument. Keep it distinct from the mandatory partial
                # commit deadline in the resulting policy manifest.
                selected_closeout_policy_id = simulation_closeout_policy_id
                selected_closeout_policy_present = True
                execution_closeout_policy_id = PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            else:
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
            try:
                rate = Decimal(participation_rate)
            except ArithmeticError as exc:
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID") from exc
            rate_tuple = rate.as_tuple()
            if (
                not rate.is_finite() or not Decimal("0") < rate <= Decimal("1")
                or not participation_rate or participation_rate != participation_rate.strip()
                or "e" in participation_rate.lower()
                or format(rate, "f") != participation_rate
                or len(rate_tuple.digits) > _COMPUTATION.max_decimal_digits
                or max(0, -rate_tuple.exponent) > _COMPUTATION.max_decimal_digits
            ):
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        elif simulation_closeout_policy_id == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if type(known_at) is not str or not known_at or "T" not in known_at:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if not instruments or any(type(item) is not str or not item for item in instruments):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        if partial_enabled:
            canonical_ids = tuple(canonical_instrument_identity(item) for item in instruments)
            if len(canonical_ids) != len(set(canonical_ids)):
                raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        try:
            money(lower)
            money(upper)
        except Exception as exc:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID") from exc
        if money(lower) <= 0 or money(lower) > money(upper):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        # A bool is an int in Python; refuse it explicitly so ``True`` cannot be
        # accepted as "1 lot" by accident.
        if (
            isinstance(max_position_lots, bool)
            or type(max_position_lots) is not int
            or not 1 <= max_position_lots <= 1_000_000
        ):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        try:
            fraction = Decimal(max_cash_fraction)
        except Exception as exc:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID") from exc
        # Fail closed on a non-finite or out-of-range fraction: NaN compares false
        # against everything, so it must be rejected rather than slipping past a
        # range check.
        if not fraction.is_finite() or not Decimal("0") < fraction <= Decimal("1"):
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        # ``max_position`` is expressed in shares, so the lot count has to be
        # multiplied by this instrument's own board lot -- the STAR market's 200
        # is not the main board's 100.  Legacy policy versions keep ``max_quantity``
        # at one lot; the opt-in contract may supply an independent per-order cap.
        rules = []
        for instrument in instruments:
            size = board_lot_for(instrument).min_quantity
            step, cap = size, size
            if quantity_contract_id is not None:
                certified = quantity_rule_for(instrument, instant(known_at).date().isoformat())
                step, cap = certified.buy_step, min(max_order_quantity, certified.maximum)
                if cap < certified.buy_minimum:
                    raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
            rules.append(
                SimulationRule(
                    instrument_id=instrument,
                    lower=lower,
                    upper=upper,
                    buy_step=step,
                    max_quantity=cap,
                    max_position=size * max_position_lots,
                )
            )
        policy = PaperDefaultPolicy(
            policy_id=policy_id,
            fee_profiles=_fee_profiles(known_at),
            rules=tuple(rules),
            known_at=known_at,
            max_cash_fraction=max_cash_fraction,
            minimum_listing_calendar_months=minimum_listing_calendar_months,
            simulation_closeout_policy_id=execution_closeout_policy_id,
            quantity_contract_id=quantity_contract_id,
            max_order_quantity=max_order_quantity,
            partial_fill_policy_id=partial_fill_policy_id,
            capacity_policy_id=capacity_policy_id,
            participation_rate=participation_rate,
            fee_policy_id=fee_policy_id,
            minute_bar_source_provider_contract_ids=minute_bar_source_provider_contract_ids,
            configured_minute_replay_provider_contract_id=(
                configured_minute_replay_provider_contract_id
            ),
        )
        if selected_closeout_policy_present:
            object.__setattr__(
                policy, "_config6_selected_closeout_policy_id",
                selected_closeout_policy_id,
            )
            object.__setattr__(policy, "_config6_selected_closeout_policy_present", True)
        return policy


    def paper_default_daily_policy_from_config(**config) -> PaperDefaultPolicy:
        """Build the distinct daily mode; this does not issue source rights."""
        from aq_next.execution.daily_open_policy import daily_policy_from_config
        return daily_policy_from_config(**config)


    def paper_default_policy_from_registered_sources(**config) -> PaperDefaultPolicy:
        """Issue a new /7 policy from the current exact-type source registry.

        Persisted policies use ``paper_default_policy_from_manifest`` instead;
        static restoration must never be rewritten by the current registry.
        """
        if "minute_bar_source_provider_contract_ids" in config:
            raise LedgerError("PAPER_DEFAULT_POLICY_INVALID")
        try:
            from aq_next.data.paper_market_data import (
                registered_minute_bar_source_provider_contract_ids,
            )
            provider_contract_ids = registered_minute_bar_source_provider_contract_ids()
        except Exception as exc:
            raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY") from exc
        if not provider_contract_ids:
            raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY")
        return paper_default_policy_from_config(
            **config,
            minute_bar_source_provider_contract_ids=provider_contract_ids,
        )


    def _copy_selected_closeout_binding(
        source: PaperDefaultPolicy, target: PaperDefaultPolicy,
    ) -> PaperDefaultPolicy:
        if source.selected_closeout_policy_present:
            object.__setattr__(
                target, "_config6_selected_closeout_policy_id",
                source.selected_closeout_policy_id,
            )
            object.__setattr__(target, "_config6_selected_closeout_policy_present", True)
        return target


    def paper_default_policy_with_phase_execution(policy: PaperDefaultPolicy, block) -> PaperDefaultPolicy:
        """Wrap an exact /7 policy in a canonical, still-unqualified /8 phase block."""
        from aq_next.data.paper_phase_evidence import CanonicalPhaseManifestBlock, validate_phase_manifest_block

        if type(policy) is not PaperDefaultPolicy or type(block) is not CanonicalPhaseManifestBlock:
            raise LedgerError("PAPER_PHASE_POLICY_BINDING_INVALID")
        if policy.minute_bar_source_provider_contract_ids is None or policy.participation_rate is None:
            raise LedgerError("PAPER_PHASE_POLICY_BINDING_INVALID")
        try:
            parsed = validate_phase_manifest_block(
                block.as_dict(),
                expected_minute_source_ids=policy.minute_bar_source_provider_contract_ids,
                expected_minute_participation_rate=policy.participation_rate,
            )
            if parsed.canonical_json != block.canonical_json or parsed.manifest_digest != block.manifest_digest:
                raise ValueError("phase manifest differs")
        except Exception as exc:
            raise LedgerError("PAPER_PHASE_POLICY_BINDING_INVALID") from exc
        return _copy_selected_closeout_binding(
            policy, replace(policy, phase_execution_json=block.canonical_json),
        )


    def paper_default_policy_from_manifest(manifest: object) -> PaperDefaultPolicy:
        """Rebuild and strictly compare one persisted PAPER_DEFAULT manifest.

        Execution bindings are restored without a live writer registry, so their
        persisted manifest must be checked against this versioned deterministic
        schema rather than accepted as a digest-only caller claim.
        """
        base_fields = {
            "implementation", "origin", "execution_timing", "event_allocation",
            "fee_schedule", "policy_id", "fee_profiles", "rules", "known_at",
            "max_cash_fraction", "max_pairs",
        }
        if type(manifest) is not dict:
            raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID")
        if "automatic_add_rules" in manifest:
            from aq_next.execution.add_rules import validate_add_rules
            rows = validate_add_rules(manifest["automatic_add_rules"])
            base = paper_default_policy_from_manifest({k: v for k, v in manifest.items() if k != "automatic_add_rules"})
            return _copy_selected_closeout_binding(base, replace(
                base, automatic_add_rules_json=json.dumps(rows, sort_keys=True, separators=(",", ":")),
            ))
        implementation = manifest.get("implementation")
        if implementation == "paper-default-policy/11":
            from aq_next.execution.daily_held_exit import daily_held_exit_from_manifest
            return daily_held_exit_from_manifest(manifest)
        if implementation == "paper-default-policy/10":
            from aq_next.execution.daily_open_policy import daily_policy_from_manifest
            return daily_policy_from_manifest(manifest)
        if type(implementation) is not str or implementation not in {
            "paper-default-policy/2", "paper-default-policy/3", "paper-default-policy/4",
            "paper-default-policy/5", "paper-default-policy/6", "paper-default-policy/7",
            "paper-default-policy/8", "paper-default-policy/9",
        }:
            raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID")
        expected_fields = set(base_fields)
        if implementation in {"paper-default-policy/3", "paper-default-policy/4"}:
            expected_fields.add("simulation_closeout")
        if implementation == "paper-default-policy/5":
            expected_fields.add("quantity_contract")
            if "simulation_closeout" in manifest:
                expected_fields.add("simulation_closeout")
        if implementation == "paper-default-policy/6":
            expected_fields.update({"quantity_contract", "simulation_closeout", "partial_fill"})
        if implementation == "paper-default-policy/7":
            expected_fields.update({
                "quantity_contract", "simulation_closeout", "partial_fill", "minute_bar_source",
            })
        if implementation == "paper-default-policy/8":
            expected_fields.update({
                "quantity_contract", "simulation_closeout", "partial_fill", "minute_bar_source",
                "phase_execution",
            })
        if implementation == "paper-default-policy/9":
            expected_fields.update({
                "quantity_contract", "simulation_closeout", "partial_fill",
                "configured_minute_replay",
            })
        has_listing_age_policy = "listing_age_policy" in manifest
        if has_listing_age_policy:
            expected_fields.add("listing_age_policy")
        has_selected_closeout = "selected_closeout_policy_id" in manifest
        if has_selected_closeout:
            if implementation not in {
                "paper-default-policy/6", "paper-default-policy/7",
                "paper-default-policy/8", "paper-default-policy/9",
            }:
                raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID")
            expected_fields.add("selected_closeout_policy_id")
        if set(manifest) != expected_fields:
            raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID")
        try:
            policy_id = manifest["policy_id"]
            known_at = manifest["known_at"]
            lower = None
            upper = None
            max_position_lots = None
            rules_manifest = manifest["rules"]
            if (type(policy_id) is not str or not policy_id or type(known_at) is not str
                    or type(rules_manifest) is not list or not rules_manifest
                    or len(rules_manifest) > 10_000):
                raise ValueError("invalid identity or rules")
            instant(known_at)
            instruments = []
            quantity_contract_id = None
            max_order_quantity = None
            if implementation in {"paper-default-policy/5", "paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8", "paper-default-policy/9"}:
                quantity = manifest["quantity_contract"]
                if (type(quantity) is not dict or set(quantity) != {
                        "contract_id", "rule_version", "max_order_quantity"}
                        or quantity["contract_id"] != A_SHARE_QUANTITY_CONTRACT
                        or quantity["rule_version"] != EXCHANGE_RULE_VERSION
                        or type(quantity["max_order_quantity"]) is not int
                        or not 1 <= quantity["max_order_quantity"] <= 1_000_000):
                    raise ValueError("invalid quantity contract")
                quantity_contract_id = quantity["contract_id"]
                max_order_quantity = quantity["max_order_quantity"]
            for rule in rules_manifest:
                if (type(rule) is not dict or set(rule) != {
                        "instrument_id", "lower", "upper", "buy_step", "max_quantity",
                        "max_position",
                }):
                    raise ValueError("invalid rule fields")
                if (type(rule["instrument_id"]) is not str
                        or type(rule["lower"]) is not str or type(rule["upper"]) is not str
                        or type(rule["buy_step"]) is not int
                        or type(rule["max_quantity"]) is not int
                        or type(rule["max_position"]) is not int):
                    raise ValueError("invalid rule types")
                lot = board_lot_for(rule["instrument_id"]).min_quantity
                expected_step, expected_cap = lot, lot
                if quantity_contract_id is not None:
                    certified = quantity_rule_for(rule["instrument_id"], instant(known_at).date().isoformat())
                    expected_step = certified.buy_step
                    expected_cap = min(max_order_quantity, certified.maximum)
                if (rule["buy_step"] != expected_step or rule["max_quantity"] != expected_cap
                        or rule["max_position"] < lot or rule["max_position"] % lot):
                    raise ValueError("unsupported rule bounds")
                lots = rule["max_position"] // lot
                if max_position_lots is None:
                    max_position_lots = lots
                    lower, upper = rule["lower"], rule["upper"]
                elif lots != max_position_lots or rule["lower"] != lower or rule["upper"] != upper:
                    raise ValueError("inconsistent rule configuration")
                instruments.append(rule["instrument_id"])

            max_cash_fraction = manifest["max_cash_fraction"]
            if type(max_cash_fraction) is not str:
                raise ValueError("invalid risk fraction")
            minimum_listing_calendar_months = None
            if has_listing_age_policy:
                listing_age_policy = manifest["listing_age_policy"]
                if (
                    type(listing_age_policy) is not dict
                    or set(listing_age_policy) != {
                        "schema_id", "basis", "minimum_months", "leap_day_rule",
                    }
                    or listing_age_policy.get("schema_id")
                        != _LISTING_AGE_POLICY_SCHEMA_ID
                    or listing_age_policy.get("basis") != "CALENDAR_MONTHS"
                    or listing_age_policy.get("leap_day_rule")
                        != "CLAMP_TO_LAST_DAY_OF_MONTH"
                    or isinstance(listing_age_policy.get("minimum_months"), bool)
                    or type(listing_age_policy.get("minimum_months")) is not int
                    or not _MIN_LISTING_CALENDAR_MONTHS[0]
                        <= listing_age_policy["minimum_months"]
                        <= _MIN_LISTING_CALENDAR_MONTHS[1]
                ):
                    raise ValueError("invalid listing age policy")
                minimum_listing_calendar_months = listing_age_policy["minimum_months"]
            closeout_id = None
            if implementation in {"paper-default-policy/3", "paper-default-policy/4", "paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8", "paper-default-policy/9"} or (
                implementation == "paper-default-policy/5" and "simulation_closeout" in manifest
            ):
                closeout = manifest["simulation_closeout"]
                if type(closeout) is not dict:
                    raise ValueError("invalid closeout schema")
                closeout_id = closeout.get("policy_id")
                if closeout_id == LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE:
                    expected_closeout_fields = {
                        "policy_id", "execution_mode", "reference_interval_seconds",
                        "timestamp_alignment", "settle_after_seconds",
                    }
                elif closeout_id == PAPER_SIMULATED_COMMIT_DEADLINE:
                    expected_closeout_fields = {
                        "policy_id", "execution_mode", "reference_interval_seconds",
                        "timestamp_alignment", "settle_after_seconds", "capacity_policy_id",
                    }
                elif closeout_id == PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE:
                    expected_closeout_fields = {
                        "policy_id", "execution_mode", "reference_interval_seconds",
                        "timestamp_alignment", "settle_after_seconds", "capacity_policy_id",
                    }
                else:
                    raise ValueError("unsupported closeout policy")
                if set(closeout) != expected_closeout_fields:
                    raise ValueError("invalid closeout schema")
                if (
                    implementation == "paper-default-policy/3"
                    and closeout_id != LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE
                ) or (
                    implementation == "paper-default-policy/4"
                    and closeout_id != PAPER_SIMULATED_COMMIT_DEADLINE
                ) or (
                    implementation in {"paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8", "paper-default-policy/9"}
                    and closeout_id != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                ):
                    raise ValueError("closeout version mismatch")

            selected_closeout_policy_id = None
            if has_selected_closeout:
                selected_closeout_policy_id = manifest["selected_closeout_policy_id"]
                if (
                    selected_closeout_policy_id is not None
                    and (
                        type(selected_closeout_policy_id) is not str
                        or selected_closeout_policy_id
                            != PAPER_SIMULATED_COMMIT_DEADLINE
                    )
                    or closeout_id != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
                ):
                    raise ValueError("invalid selected closeout composition")

            partial_fields = {
                "partial_fill_policy_id": None,
                "capacity_policy_id": None,
                "participation_rate": None,
                "fee_policy_id": None,
            }
            if implementation in {"paper-default-policy/6", "paper-default-policy/7", "paper-default-policy/8", "paper-default-policy/9"}:
                partial = partial_fill_capability(manifest)
                if partial is None:
                    raise ValueError("missing partial-fill capability")
                partial_fields = {
                    "partial_fill_policy_id": partial["policy_id"],
                    "capacity_policy_id": partial["capacity_policy_id"],
                    "participation_rate": partial["participation_rate"],
                    "fee_policy_id": partial["fee_policy_id"],
                }

            source_fields = {}
            if implementation in {"paper-default-policy/7", "paper-default-policy/8"}:
                source = (
                    minute_bar_source_capability(manifest)
                    if implementation == "paper-default-policy/7"
                    else phase_continuous_source_capability(manifest)
                )
                if source is None:
                    raise ValueError("missing minute-bar source capability")
                source_fields["minute_bar_source_provider_contract_ids"] = tuple(
                    source["provider_contract_ids"]
                )

            configured_replay_fields = {}
            if implementation == "paper-default-policy/9":
                configured_replay = manifest["configured_minute_replay"]
                if (
                    type(configured_replay) is not dict
                    or set(configured_replay) != {"provider_contract_id"}
                    or configured_replay.get("provider_contract_id")
                        != CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
                ):
                    raise ValueError("invalid configured minute replay binding")
                configured_replay_fields[
                    "configured_minute_replay_provider_contract_id"
                ] = configured_replay["provider_contract_id"]

            rebuilt = paper_default_policy_from_config(
                policy_id=policy_id,
                known_at=known_at,
                instruments=tuple(instruments),
                lower=lower,
                upper=upper,
                max_position_lots=max_position_lots,
                max_cash_fraction=max_cash_fraction,
                minimum_listing_calendar_months=minimum_listing_calendar_months,
                simulation_closeout_policy_id=(
                    selected_closeout_policy_id
                    if has_selected_closeout else closeout_id
                ),
                quantity_contract_id=quantity_contract_id,
                max_order_quantity=max_order_quantity,
                **partial_fields,
                **source_fields,
                **configured_replay_fields,
            )
            if implementation == "paper-default-policy/8":
                from aq_next.data.paper_phase_evidence import validate_phase_manifest_block

                source = phase_continuous_source_capability(manifest)
                if source is None:
                    raise ValueError("missing phase block")
                block = validate_phase_manifest_block(
                    manifest["phase_execution"],
                    expected_minute_source_ids=tuple(source["provider_contract_ids"]),
                    expected_minute_participation_rate=rebuilt.participation_rate,
                )
                rebuilt = _copy_selected_closeout_binding(
                    rebuilt, replace(rebuilt, phase_execution_json=block.canonical_json),
                )
            expected = json.dumps(
                rebuilt.manifest(), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
            supplied = json.dumps(
                manifest, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
            if supplied != expected:
                raise ValueError("manifest differs from reconstructed contract")
            return rebuilt
        except (AttributeError, ArithmeticError, TypeError, ValueError, UnicodeError, RecursionError) as exc:
            raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID") from exc


    __all__ = [
        "PaperDefaultPolicy", "paper_default_policy_from_config",
        "paper_default_policy_from_manifest", "paper_default_policy_from_registered_sources",
        "paper_default_policy_with_phase_execution",
        "paper_default_daily_policy_from_config",
        "observe_config6_generation", "pin_config6_generation",
    ]

    # Publish owner readiness only after all module definitions complete.
    _config6_policy_reload_commit()
except BaseException:
    _config6_policy_reload_abort(_CONFIG6_POLICY_OWNER_STATE)
    raise
