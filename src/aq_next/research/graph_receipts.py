"""Replay the SDK's complete graph HTTP reply through the existing usage store.

LangGraph owns node checkpoints. This adapter owns no graph state or financial
authority; an uncertain request is never dispatched again.
"""
from __future__ import annotations

import hashlib
import json
from threading import Lock, local

from langchain_core.callbacks import BaseCallbackHandler

from aq_next.providers.budgeted import BudgetedProviderError, ReservationStatus


class GraphReceiptError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class GraphCallReceipts(BaseCallbackHandler):
    raise_error = True
    SCHEMA = 'AQ_GRAPH_HTTP_RECEIPT/1'

    def __init__(self, *, store, grant_id, run_id, worst_case_cost,
                 output_token_limit, enforce_budget, error_code):
        self.store, self.grant_id, self.run_id = store, grant_id, run_id
        self.cost, self.capacity = worst_case_cost, output_token_limit
        self.enforce_budget, self.error_code = enforce_budget, error_code
        self.pending = local()
        self._count_lock = Lock()
        self.network_calls = 0
        self.replayed_calls = 0

    def _store(self, action, *args, **kwargs):
        try:
            return action(self.grant_id, *args, **kwargs)
        except BudgetedProviderError as error:
            raise GraphReceiptError('GRAPH_MODEL_BUDGET_' + error.code) from error

    def prepare(self, request):
        if getattr(self.pending, 'value', None) is not None:
            raise GraphReceiptError('GRAPH_MULTIPLE_REQUESTS_NOT_ALLOWED')
        if self._store(self.store.has_recorded_request_prefix, self.run_id + ':http:', successful=False):
            # Vendor structured-output fallback changes the HTTP body. A new
            # hash must not bypass an uncertain or refused prior call.
            raise GraphReceiptError('GRAPH_MODEL_REQUEST_ALREADY_RECORDED')
        # Headers include credentials and must never become the request identity
        # or durable reply. The endpoint/config is separately bound by the run.
        identity = json.dumps([request.method, str(request.url),
            hashlib.sha256(request.content).hexdigest()], separators=(',', ':'))
        payload_hash = hashlib.sha256(identity.encode()).hexdigest()
        request_id = self.run_id + ':http:' + payload_hash
        receipt = self._store(self.store.reserve, request_id, payload_hash, self.cost, self.capacity,
            enforce_budget=self.enforce_budget,
            output_token_capacity=self.capacity if not self.enforce_budget else None)
        if receipt.status is ReservationStatus.SUCCEEDED:
            try:
                saved = json.loads(receipt.output)
                if (set(saved) != {'schema', 'status', 'body', 'content_type', 'reported_output_tokens'}
                    or saved['schema'] != self.SCHEMA or type(saved['status']) is not int
                    or not 200 <= saved['status'] < 300 or not isinstance(saved['body'], str)
                    or not saved['body'] or len(saved['body'].encode('utf-8')) > 2_000_000
                    or not isinstance(saved['content_type'], str)
                    or len(saved['content_type']) > 128
                    or '\r' in saved['content_type'] or '\n' in saved['content_type']
                    or (saved['reported_output_tokens'] is not None and
                        (type(saved['reported_output_tokens']) is not int or
                         saved['reported_output_tokens'] != receipt.output_tokens))):
                    raise ValueError('shape')
            except (ValueError, TypeError, UnicodeError) as error:
                raise GraphReceiptError('GRAPH_HTTP_RECEIPT_INVALID') from error
            with self._count_lock:
                self.replayed_calls += 1
            return saved
        if not receipt.newly_created:
            raise GraphReceiptError('GRAPH_MODEL_REQUEST_ALREADY_RECORDED')
        dispatched = self._store(self.store.mark_dispatched, request_id)
        if dispatched.status is not ReservationStatus.DISPATCHED:
            raise GraphReceiptError('GRAPH_MODEL_DISPATCH_NOT_AUTHORIZED')
        self.pending.value = {'request_id': request_id, 'reply': None}
        with self._count_lock:
            self.network_calls += 1
        return None

    def received(self, *, status, raw, headers):
        pending = getattr(self.pending, 'value', None)
        if pending is None:
            raise GraphReceiptError('GRAPH_HTTP_RECEIPT_NOT_DISPATCHED')
        content_type = next((str(v) for k, v in headers.items() if k.lower() == 'content-type'), '')
        if len(content_type) > 128 or '\r' in content_type or '\n' in content_type:
            raise GraphReceiptError('GRAPH_HTTP_REPLY_INVALID')
        pending['reply'] = {'schema': self.SCHEMA, 'status': status,
            'body': raw.decode('utf-8'), 'content_type': content_type,
            'reported_output_tokens': None}

    @staticmethod
    def _tokens(response):
        usage = getattr(response, 'llm_output', None) or {}
        raw = usage.get('token_usage', usage) if isinstance(usage, dict) else {}
        if isinstance(raw, dict):
            for key in ('completion_tokens', 'output_tokens'):
                if type(raw.get(key)) is int and raw[key] >= 0:
                    return raw[key]
        for group in getattr(response, 'generations', ()):
            for generation in group:
                usage = getattr(getattr(generation, 'message', None), 'usage_metadata', None) or {}
                if isinstance(usage, dict) and type(usage.get('output_tokens')) is int and usage['output_tokens'] >= 0:
                    return usage['output_tokens']
        return None

    def on_llm_end(self, response, **_kwargs):
        pending = getattr(self.pending, 'value', None)
        if pending is None:  # Exact HTTP receipt replay has no new dispatch.
            return
        reply = pending['reply']
        if reply is None or not 200 <= reply['status'] < 300:
            raise GraphReceiptError('GRAPH_HTTP_REPLY_INVALID')
        tokens = self._tokens(response)
        reply['reported_output_tokens'] = tokens
        self._store(self.store.finish_success, pending['request_id'],
            json.dumps(reply, ensure_ascii=False, separators=(',', ':')), tokens if tokens is not None else 0)
        self.pending.value = None

    def on_llm_error(self, error, **_kwargs):
        pending = getattr(self.pending, 'value', None)
        if pending is None:
            return
        code = self.error_code(error)
        known = code in {'GRAPH_INPUT_BYTES_LIMIT', 'GRAPH_MODEL_REDIRECT_NOT_ALLOWED', 'REMOTE_RATE_LIMITED'}
        self._store(self.store.finish_failure, pending['request_id'],
            code or 'GRAPH_LLM_ERROR', indeterminate=not known)
        self.pending.value = None
