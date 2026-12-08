"""Bounded, profile-bound JSON record adapter for CUSTOM_REST sources."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlencode, urlparse
from urllib.request import Request
from zoneinfo import ZoneInfo

from aq_next.data.source_settings import DataSourceSettings, _is_loopback_host, _validate_config
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.budgeted import _default_opener


_ACTIONS = {"custom_http_status": "status", "custom_http_save": "save", "custom_http_read": "read"}
_CONFIG_FIELDS = {
    "base_url", "path", "method", "auth_mode", "auth_header", "timeout_seconds",
    "records_path", "field_mapping", "timestamp_unit", "timezone", "price_unit",
    "volume_unit", "max_response_bytes", "max_records",
}
_CANONICAL_FIELDS = ("symbol", "timestamp", "open", "high", "low", "close", "volume")
_SENSITIVE_KEY = re.compile(
    r"(?:auth|token|password|secret|credential|cookie|signature|session|api[_-]?key|(?:^|[_-])key(?:$|[_-]))",
    re.I,
)
_NUMBER_TEXT = re.compile(r"-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z")
_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
_MAX_RESPONSE_DEPTH = 32
_MAX_RESPONSE_NODES = 100_000
_RESPONSE_SECRET_KEYS = frozenset({
    "auth", "authentication", "authorization", "proxyauthorization",
    "token", "accesstoken", "refreshtoken", "idtoken", "authtoken", "bearertoken",
    "password", "passwd", "pwd", "secret", "clientsecret", "credential", "credentials",
    "cookie", "setcookie", "session", "sessionid", "sessiontoken", "signature", "sig",
    "key", "apikey", "accesskey", "secretkey", "privatekey",
})
_RESPONSE_AUTH_VALUE = re.compile(
    r"\b(?:bearer|basic)\s+[A-Za-z0-9+/._~=-]+"
    r"|\b(?:authorization|proxy-authorization)\s*[:=]\s*\S+"
    r"|(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"|\b(?:sk-[A-Za-z0-9_-]{16,}|sk_(?:live|test)_[A-Za-z0-9]{8,}"
    r"|gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{16,}|AKIA[0-9A-Z]{16})\b",
    re.I,
)
_RESPONSE_URL = re.compile(
    r"(?:[A-Za-z][A-Za-z0-9+.-]*://|(?:https?|file|ftp|data):|www\.)[^\s<>\"']+", re.I,
)


class CustomHttpError(ValueError):
    """Stable sanitized error exposed by the Workbench route."""

    def __init__(self, code: str, *, http_status: int | None = None):
        super().__init__(code)
        self.code = code
        self.http_status = http_status


class CustomHttpDataService:
    def __init__(self, root, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise CustomHttpError("CUSTOM_HTTP_PROFILE_LEASE_REQUIRED")
        requested_root = Path(root).expanduser().absolute()
        try:
            profile_lease.assert_owner()
        except ProfileLeaseError:
            raise CustomHttpError("CUSTOM_HTTP_PROFILE_LEASE_INVALID") from None
        if requested_root.resolve() != profile_lease.profile_root.resolve():
            raise CustomHttpError("CUSTOM_HTTP_PROFILE_LEASE_MISMATCH")
        self.root = requested_root
        self.profile_lease = profile_lease
        try:
            self.settings = DataSourceSettings(self.root, profile_lease=profile_lease)
        except ProfileLeaseError:
            raise CustomHttpError("CUSTOM_HTTP_PROFILE_LEASE_INVALID") from None
        except (OSError, ValueError):
            raise CustomHttpError("CUSTOM_HTTP_STORE_UNAVAILABLE") from None
        from aq_next.data.custom_http_replay import CustomHttpReplayPreviewStore

        self._replay_previews = CustomHttpReplayPreviewStore(
            self.root, profile_lease,
        )

    def execute(self, action, payload):
        if action not in {"status", "save", "read"}:
            raise CustomHttpError("CUSTOM_HTTP_ACTION_INVALID")
        if type(payload) is not dict:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        if action == "status":
            if payload:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
            return self._status()
        if action == "save":
            return self._save(payload)
        return self._read(payload)

    def import_replay(self, payload, import_store):
        from aq_next.data.custom_http_replay import CustomHttpReplayError

        try:
            return self._replay_previews.import_preview(payload, import_store)
        except CustomHttpReplayError as exc:
            raise CustomHttpError(exc.code, http_status=exc.http_status) from None

    def _binding(self):
        try:
            return self.settings.custom_http_binding()
        except Exception as exc:
            code = getattr(exc, "code", None) or str(exc)
            code = self._settings_error_code(code)
            raise CustomHttpError(code) from None

    @staticmethod
    def _settings_error_code(code):
        if isinstance(code, str) and code.startswith("CUSTOM_HTTP_"):
            return code
        if code == "DATA_SOURCE_HTTPS_REQUIRED":
            return "CUSTOM_HTTP_URL_SCHEME_INVALID"
        if code == "DATA_SOURCE_URL_INVALID":
            return "CUSTOM_HTTP_URL_INVALID"
        if code == "DATA_SOURCE_HEADER_INVALID":
            return "CUSTOM_HTTP_AUTH_HEADER_INVALID"
        if code == "DATA_SOURCE_CREDENTIAL_INVALID":
            return "CUSTOM_HTTP_CREDENTIAL_INVALID"
        if code == "DATA_SOURCE_STORAGE_INVALID":
            return "CUSTOM_HTTP_STORE_INVALID"
        if isinstance(code, str) and code.startswith("PROFILE_"):
            return "CUSTOM_HTTP_PROFILE_LEASE_INVALID"
        if isinstance(code, str) and code.startswith("DATA_SOURCE_"):
            return "CUSTOM_HTTP_CONFIGURATION_INVALID"
        return "CUSTOM_HTTP_STORE_UNAVAILABLE"

    @staticmethod
    def _public_configuration(config):
        names = (
            "base_url", "path", "method", "auth_mode", "auth_header", "timeout",
            "records_path", "field_mapping", "timestamp_unit", "timezone", "price_unit",
            "volume_unit", "max_response_bytes", "max_records",
        )
        result = {name: config.get(name) for name in names}
        result["timeout_seconds"] = result.pop("timeout")
        result["field_mapping"] = dict(result["field_mapping"] or {})
        return result

    def _status(self):
        binding = self._binding()
        config = self._public_configuration(binding["config"]) if binding["configured"] else None
        credentials = binding["credentials"]
        mode = binding["config"].get("auth_mode", "none")
        credential_field = {"api_key_header": "api_key", "bearer": "token"}.get(mode)
        return {
            "state": "CONFIGURED" if binding["configured"] else "NOT_CONFIGURED",
            "configuration": config,
            "credentials_configured": bool(credential_field and credentials.get(credential_field)),
            "paper_data_eligible": False,
            "execution_authority": False,
        }

    def _save(self, payload):
        if set(payload) - {"command_key", "configuration", "credentials", "clear_credentials"}:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        command_key = payload.get("command_key")
        if not isinstance(command_key, str) or not command_key.strip() or len(command_key) > 256:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        configuration = payload.get("configuration")
        if type(configuration) is not dict or set(configuration) != _CONFIG_FIELDS:
            raise CustomHttpError("CUSTOM_HTTP_CONFIGURATION_INVALID")
        credentials = payload.get("credentials", {})
        clear_credentials = payload.get("clear_credentials", False)
        if type(credentials) is not dict or type(clear_credentials) is not bool:
            raise CustomHttpError("CUSTOM_HTTP_CREDENTIAL_INVALID")
        if clear_credentials and any(type(value) is str and value for value in credentials.values()):
            raise CustomHttpError("CUSTOM_HTTP_CREDENTIAL_INVALID")
        mode = configuration.get("auth_mode")
        credential_keys = {"none": set(), "api_key_header": {"api_key"}, "bearer": {"token"}}
        if mode not in credential_keys or set(credentials) - credential_keys[mode]:
            raise CustomHttpError("CUSTOM_HTTP_CREDENTIAL_INVALID")
        if any(type(value) is not str or len(value) > 4096 or "\r" in value or "\n" in value for value in credentials.values()):
            raise CustomHttpError("CUSTOM_HTTP_CREDENTIAL_INVALID")
        stored = {
            **configuration,
            "provider_id": "CUSTOM_REST",
            "command_key": command_key.strip(),
            "connection_mode": "http",
            "timeout": configuration.get("timeout_seconds"),
            "auth_env": "",
            "credentials": credentials,
            "clear_credentials": clear_credentials,
        }
        stored.pop("timeout_seconds", None)
        try:
            self.settings.save(stored)
        except ValueError as exc:
            code = self._settings_error_code(getattr(exc, "code", None) or str(exc))
            raise CustomHttpError(code) from None
        except OSError:
            raise CustomHttpError("CUSTOM_HTTP_STORE_UNAVAILABLE") from None
        return self._status()

    def _read(self, payload):
        if set(payload) - {"request"} or type(payload.get("request")) is not dict:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        binding = self._binding()
        if not binding["configured"]:
            raise CustomHttpError("CUSTOM_HTTP_NOT_CONFIGURED")
        config = binding["config"]
        credentials = binding["credentials"]
        try:
            _validate_config(config, config)
        except ValueError as exc:
            raise CustomHttpError(getattr(exc, "code", None) or str(exc)) from None
        auth_mode = config["auth_mode"]
        credential_field = {"api_key_header": "api_key", "bearer": "token"}.get(auth_mode)
        credential = credentials.get(credential_field) if credential_field else None
        if credential_field and not credential:
            raise CustomHttpError("CUSTOM_HTTP_CREDENTIAL_REQUIRED")
        request_data = payload["request"]
        method = config["method"]
        if method == "GET":
            if set(request_data) - {"symbol", "params"}:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
            params = request_data.get("params", {})
            if type(params) is not dict or len(params) > 64:
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            query = self._query(params)
            if "symbol" in request_data:
                symbol = request_data["symbol"]
                if not isinstance(symbol, str) or not symbol or len(symbol) > 128:
                    raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
                if "symbol" in params:
                    raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
                query["symbol"] = symbol
            encoded_query = urlencode(query)
            if len(encoded_query) > 8192:
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            body = None
        else:
            if set(request_data) != {"body"} or type(request_data["body"]) is not dict:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
            body_object = request_data["body"]
            self._validate_json_request(body_object)
            if len(json.dumps(body_object, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > 65536:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_TOO_LARGE")
            encoded_query = ""
            body = json.dumps(body_object, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        url, origin = self._endpoint(config)
        if credential:
            # A credential may have been embedded in a configured hostname.
            # Reject it before dispatch rather than returning that origin.
            candidate_origin = origin
            try:
                for _ in range(4):
                    if credential.casefold() in candidate_origin.casefold():
                        raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
                    decoded_origin = unquote(candidate_origin, encoding="utf-8", errors="strict")
                    if decoded_origin == candidate_origin:
                        break
                    candidate_origin = decoded_origin
                else:
                    # Do not admit an origin whose further encoding layers
                    # could hide the credential beyond this bounded scan.
                    raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
            except UnicodeError:
                raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA") from None
        if encoded_query:
            url += "?" + encoded_query
        headers = {"Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if auth_mode == "api_key_header":
            headers[config["auth_header"]] = credential
        elif auth_mode == "bearer":
            headers["Authorization"] = "Bearer " + credential
        request = Request(url, data=body, headers=headers, method=method)
        started = monotonic()
        try:
            response, raw = self._request(request, config)
        except CustomHttpError:
            raise
        except TimeoutError:
            raise CustomHttpError("CUSTOM_HTTP_TIMEOUT") from None
        except HTTPError as exc:
            try:
                exc.close()
            except Exception:
                pass
            raise CustomHttpError("CUSTOM_HTTP_HTTP_STATUS", http_status=int(exc.code)) from None
        except (URLError, OSError, ValueError):
            raise CustomHttpError("CUSTOM_HTTP_TRANSPORT_FAILED") from None
        document = self._decode_response(raw, forbidden_values=(credential,) if credential else ())
        rows = self._records_at(document, config["records_path"])
        if type(rows) is not list:
            raise CustomHttpError("CUSTOM_HTTP_RECORDS_ARRAY_REQUIRED")
        if len(rows) > config["max_records"]:
            raise CustomHttpError("CUSTOM_HTTP_RECORD_LIMIT_EXCEEDED")
        records, missing = self._map_rows(rows, config)
        parsed = urlparse(self._endpoint(config)[0])
        url_without_query = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        result = {
            "records": records,
            "source": {
                "origin": origin,
                # A configured path can itself contain a secret. The public
                # response exposes only the origin, never the request path.
                "url_without_secrets": origin,
                "retrieved_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "method": method,
                "http_status": response,
                "response_sha256": hashlib.sha256(raw).hexdigest(),
                "record_count": len(records),
                "elapsed_ms": int((monotonic() - started) * 1000),
                "timestamp_unit": config["timestamp_unit"],
                "timezone": config["timezone"],
                "price_unit": config["price_unit"],
                "volume_unit": config["volume_unit"],
            },
            "missing": missing,
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        try:
            result["replay_save_token"] = self._replay_previews.issue(
                records, {**result["source"], "url_without_secrets": url_without_query},
                config, raw_response=raw,
            )
        except Exception as exc:
            from aq_next.data.custom_http_replay import CustomHttpReplayError

            if isinstance(exc, CustomHttpReplayError):
                raise CustomHttpError(exc.code, http_status=exc.http_status) from None
            raise
        return result

    @staticmethod
    def _decode_response(raw: bytes, *, forbidden_values=()):
        """Admit exact response bytes before projection, preview or archive.

        Reject the whole response rather than removing secret-bearing fields.
        The cold reader reuses this parser without access to credentials;
        active credential echo checks occur only at the original read boundary.
        """
        if (type(raw) is not bytes or not raw or len(raw) > _MAX_RESPONSE_BYTES
                or type(forbidden_values) not in {tuple, list}
                or any(type(value) is not str or not value for value in forbidden_values)):
            raise CustomHttpError("CUSTOM_HTTP_RESPONSE_JSON_INVALID")

        def unique_pairs(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate JSON key")
                result[key] = value
            return result

        def sensitive_text(value):
            # JSON parsing resolves escaped authentication values first. Also
            # inspect bounded URL decoding, so a URL-encoded echo cannot be
            # archived merely because its literal bytes differ from the key.
            for _ in range(4):
                value.encode("utf-8", errors="strict")
                if any(secret in value for secret in forbidden_values) or _RESPONSE_AUTH_VALUE.search(value):
                    return True
                # Even a plain URL path can embed source-specific credentials.
                # Reject URL-bearing responses whole, with no redacted archive.
                if _RESPONSE_URL.search(value) or value.startswith("/"):
                    return True
                decoded = unquote(value, encoding="utf-8", errors="strict")
                if decoded == value:
                    return False
                value = decoded
            # More encoding layers remain potentially ambiguous. No partial
            # decoding is sufficient evidence that a credential is absent.
            return True

        try:
            document = json.loads(
                raw.decode("utf-8", errors="strict"), object_pairs_hook=unique_pairs,
                parse_constant=CustomHttpDataService._reject_json_constant,
            )
            pending = [(document, 0)]
            nodes = 0
            while pending:
                value, depth = pending.pop()
                nodes += 1
                if nodes > _MAX_RESPONSE_NODES or depth > _MAX_RESPONSE_DEPTH:
                    raise ValueError("response structure exceeds its bound")
                if type(value) is dict:
                    for key, child in value.items():
                        normalized_key = re.sub(r"[^a-z0-9]", "", key.casefold())
                        if (normalized_key in _RESPONSE_SECRET_KEYS
                                or normalized_key.endswith(("token", "password", "secret", "credential",
                                                            "credentials", "authorization", "cookie",
                                                            "signature", "apikey", "accesskey", "privatekey"))
                                or sensitive_text(key)):
                            raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
                        pending.append((child, depth + 1))
                elif type(value) is list:
                    pending.extend((child, depth + 1) for child in value)
                elif type(value) is str:
                    if sensitive_text(value):
                        raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
                elif type(value) is float:
                    if not math.isfinite(value):
                        raise ValueError("non-finite JSON number")
                    if any(secret in str(value) for secret in forbidden_values):
                        raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
                elif type(value) is int:
                    if any(secret in str(value) for secret in forbidden_values):
                        raise CustomHttpError("CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA")
            return document
        except CustomHttpError:
            raise
        except (UnicodeError, ValueError, TypeError, RecursionError, OverflowError):
            raise CustomHttpError("CUSTOM_HTTP_RESPONSE_JSON_INVALID") from None

    @staticmethod
    def _query(params):
        result = {}
        for key, value in params.items():
            if (not isinstance(key, str) or not key or len(key) > 128
                    or _SENSITIVE_KEY.search(key) or key.lower() == "symbol"):
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            if type(value) not in {str, int, float, bool}:
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            if type(value) is float and not math.isfinite(value):
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            text = str(value).lower() if type(value) is bool else str(value)
            if len(text) > 2048:
                raise CustomHttpError("CUSTOM_HTTP_PARAMS_INVALID")
            result[key] = text
        return result

    @classmethod
    def _validate_json_request(cls, value, depth=0):
        if depth > 8:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        if type(value) is dict:
            if len(value) > 64:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
            for key, child in value.items():
                if not isinstance(key, str) or len(key) > 128 or _SENSITIVE_KEY.search(key):
                    raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
                cls._validate_json_request(child, depth + 1)
        elif type(value) is list:
            if len(value) > 256:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
            for child in value:
                cls._validate_json_request(child, depth + 1)
        elif type(value) in {str, int, bool, type(None)}:
            if type(value) is str and len(value) > 4096:
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        elif type(value) is float:
            if not math.isfinite(value):
                raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")
        else:
            raise CustomHttpError("CUSTOM_HTTP_REQUEST_INVALID")

    @staticmethod
    def _endpoint(config):
        try:
            _validate_config(config, config)
        except ValueError as exc:
            raise CustomHttpError("CUSTOM_HTTP_CONFIGURATION_INVALID") from None
        parsed = urlparse(config["base_url"])
        if parsed.scheme == "http" and not _is_loopback_host(parsed.hostname):
            raise CustomHttpError("CUSTOM_HTTP_LOOPBACK_HTTP_ONLY")
        base = config["base_url"].rstrip("/")
        path = config["path"]
        url = base + path
        final = urlparse(url)
        if final.scheme not in {"https", "http"} or final.netloc != parsed.netloc or final.query or final.fragment:
            raise CustomHttpError("CUSTOM_HTTP_URL_INVALID")
        if parsed.scheme == "http" and not _is_loopback_host(final.hostname):
            raise CustomHttpError("CUSTOM_HTTP_LOOPBACK_HTTP_ONLY")
        origin = f"{parsed.scheme}://{parsed.netloc}"
        return url, origin

    @staticmethod
    def _request(request, config):
        max_bytes = config["max_response_bytes"]
        deadline = monotonic() + float(config["timeout"])
        try:
            response = _default_opener(request, timeout=float(config["timeout"]))
        except HTTPError:
            raise
        except TimeoutError:
            raise
        except URLError:
            raise
        with response:
            content_length = response.headers.get("Content-Length")
            if content_length is not None:
                try:
                    if int(content_length) > max_bytes:
                        raise CustomHttpError("CUSTOM_HTTP_RESPONSE_TOO_LARGE")
                except ValueError as exc:
                    if isinstance(exc, CustomHttpError):
                        raise
            blocks = []
            total = 0
            while True:
                if monotonic() >= deadline:
                    raise CustomHttpError("CUSTOM_HTTP_TIMEOUT")
                block = response.read1(min(65536, max_bytes + 1 - total))
                if not block:
                    break
                blocks.append(block)
                total += len(block)
                if total > max_bytes:
                    raise CustomHttpError("CUSTOM_HTTP_RESPONSE_TOO_LARGE")
            inner = getattr(response, "_response", None)
            status = getattr(response, "status", getattr(inner, "status", 200))
            return int(status), b"".join(blocks)

    @staticmethod
    def _reject_json_constant(_value):
        raise ValueError("non-finite JSON number")

    @staticmethod
    def _records_at(document, path):
        value = document
        for part in path.split("."):
            if type(value) is dict and part in value:
                value = value[part]
            elif type(value) is list and part.isdecimal() and int(part) < len(value):
                value = value[int(part)]
            else:
                return None
        return value

    @classmethod
    def _map_rows(cls, rows, config):
        mapping = config["field_mapping"]
        expected = list(_CANONICAL_FIELDS) + [field for field in mapping if field.startswith("research_")]
        unmapped = [field for field in _CANONICAL_FIELDS if field not in mapping]
        missing = ([{"record_index": None, "fields": unmapped, "reason": "NOT_MAPPED"}] if unmapped else [])
        records = []
        for index, row in enumerate(rows):
            if type(row) is not dict:
                raise CustomHttpError("CUSTOM_HTTP_RECORD_INVALID")
            record = {}
            absent = []
            for target in expected:
                source_path = mapping.get(target)
                value = cls._records_at(row, source_path) if source_path else None
                if value is None or type(value) in {dict, list}:
                    absent.append(target)
                    continue
                if target == "symbol":
                    if type(value) not in {str, int} or not str(value) or len(str(value)) > 128:
                        absent.append(target)
                        continue
                    value = str(value)
                elif target == "timestamp":
                    try:
                        value = cls._timestamp(value, config["timestamp_unit"], config["timezone"])
                    except (TypeError, ValueError, OverflowError, OSError):
                        absent.append(target)
                        continue
                elif target in {"open", "high", "low", "close", "volume"}:
                    if type(value) in {int, float}:
                        try:
                            valid_number = math.isfinite(float(value))
                        except (OverflowError, ValueError):
                            valid_number = False
                    elif type(value) is str and len(value) <= 128 and _NUMBER_TEXT.fullmatch(value):
                        try:
                            valid_number = math.isfinite(float(value))
                        except (OverflowError, ValueError):
                            valid_number = False
                    else:
                        valid_number = False
                    if not valid_number:
                        absent.append(target)
                        continue
                elif type(value) is float and not math.isfinite(value):
                    absent.append(target)
                    continue
                record[target] = value
            record["missing_fields"] = absent
            records.append(record)
            if absent:
                missing.append({"record_index": index, "fields": absent})
        return records, missing

    @staticmethod
    def _timestamp(value, unit, timezone_name):
        if unit == "ISO8601":
            if not isinstance(value, str) or not value or len(value) > 128:
                raise ValueError("timestamp invalid")
            normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=ZoneInfo(timezone_name))
            parsed = parsed.astimezone(timezone.utc)
        else:
            if type(value) not in {int, float} or not math.isfinite(float(value)):
                raise ValueError("timestamp invalid")
            seconds = float(value) / (1000 if unit == "EPOCH_MILLISECONDS" else 1)
            parsed = datetime.fromtimestamp(seconds, timezone.utc)
        # Preserve sub-second source time. The original minute loader must
        # still be able to reject bars that are not aligned to a whole minute.
        return parsed.isoformat().replace("+00:00", "Z")


__all__ = ["CustomHttpDataService", "CustomHttpError"]
