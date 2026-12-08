"""Refresh the bundled capability catalog from a models.dev source tarball."""

import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tomllib
from urllib.parse import urlsplit


# Native SDK providers omit their default endpoint in provider.toml.
SDK_ENDPOINTS = {
    "openai": "https://api.openai.com/v1", "anthropic": "https://api.anthropic.com/v1",
    "google": "https://generativelanguage.googleapis.com/v1beta", "xai": "https://api.x.ai/v1",
    "mistral": "https://api.mistral.ai/v1", "groq": "https://api.groq.com/openai/v1",
    "perplexity": "https://api.perplexity.ai", "togetherai": "https://api.together.xyz/v1",
}
SERVICES = set(SDK_ENDPOINTS) | set("""
alibaba alibaba-cn deepseek xiaomi xiaomi-token-plan-cn xiaomi-token-plan-ams xiaomi-token-plan-sgp
moonshotai moonshotai-cn zhipuai zai minimax minimax-cn volcengine tencent-tokenhub stepfun stepfun-ai
siliconflow siliconflow-cn nvidia openrouter fireworks-ai baichuan baidu mistral
doubao kimi-code-plan-cn kimi-code-plan-global qiniu-ai modelscope ollama-cloud
""".split())
PROTOCOLS = {
    "chat-completions": "openai-chat-completions", "responses": "openai-responses",
    "messages": "anthropic-messages", "generate-content": "google-gemini-generate-content",
}
DEPTH = {"none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"}


def project(archive):
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(archive.read_bytes()))) as tar:
        members = {item.name.partition("/")[2]: item for item in tar if item.isfile()}

        def read_toml(name):
            return tomllib.loads(tar.extractfile(members[name]).read().decode()) if name in members else {}

        services = {}
        for name in sorted(members):
            parts = name.split("/")
            if len(parts) < 4 or parts[0] != "providers" or parts[1] not in SERVICES or parts[2] != "models" or not name.endswith(".toml"):
                continue
            service = parts[1]
            model_id = "/".join(parts[3:])[:-5]
            model = read_toml(name)
            base = read_toml(f"models/{model.get('base_model')}.toml")
            provider = read_toml(f"providers/{service}/provider.toml")
            for api, spec in model.get("api", {}).items():
                if api not in PROTOCOLS:
                    continue
                endpoint = urlsplit(spec.get("base_url") or provider.get("api") or SDK_ENDPOINTS.get(service, ""))
                if endpoint.scheme != "https" or not endpoint.hostname:
                    continue
                key = (endpoint.netloc + endpoint.path).rstrip("/")
                limits = {**base.get("limit", {}), **model.get("limit", {}), **spec.get("limit", {})}
                entry = {"window": limits["context"]} if limits.get("context", 0) > 0 else {}
                reason = {}
                for layer in (base, model, spec):
                    fact = layer.get("capabilities", {}).get("reasoning")
                    if isinstance(fact, dict):
                        reason.update(fact)
                if reason.get("supported") is False:
                    entry["efforts"] = []
                elif isinstance(reason.get("effort"), list):
                    entry["efforts"] = [level for level in reason["effort"] if level in DEPTH]
                elif reason.get("toggle") or "budget" in reason:
                    entry.update(efforts=[], control="budget" if "budget" in reason else "switch")
                if entry:
                    services.setdefault(key, {}).setdefault(PROTOCOLS[api], {})[model_id] = entry
        license_text = tar.extractfile(members["LICENSE"]).read().decode()
    with archive.open("rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
    return {"source": "https://github.com/anomalyco/models.dev", "archive_sha256": checksum,
            "license": license_text, "services": services}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    target = Path(__file__).resolve().parents[1] / "src/aq_next/static/assets/model-capabilities.json"
    catalog = project(args.archive)
    target.write_text(json.dumps(catalog, ensure_ascii=False, sort_keys=True, separators=(",", ":")), encoding="utf-8")
