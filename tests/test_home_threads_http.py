from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
from types import SimpleNamespace

from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.workbench import Workbench

from test_home_conversation_flow import _HttpFlow
from test_paper_bootstrap import _bootstrap


def test_bootstrap_http_threads_route_owned_team_and_personal_turns(tmp_path, monkeypatch):
    """One cold isolated HTTP flow; no network other than this loopback fixture."""
    team_prompts, personal_prompts = [], []

    def team_complete(_command, messages):
        team_prompts.append(messages[-1]["content"])
        return SimpleNamespace(content="Team fixture answer", model="team-model", provider_id="fixture-team")

    team = SimpleNamespace(complete=team_complete, provider_id="fixture-team",
                           endpoint_identity="loopback-fixture-team", protocol="openai-chat-completions")
    monkeypatch.setattr(Workbench, "_strategy_model_capability", lambda *_a, **_k: (team, True, "team-model", None))

    class LocalModel(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            personal_prompts.append(body["messages"])
            result = json.dumps({
                "model": body["model"], "choices": [{"message": {"content": "Personal fixture answer"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 4, "total_tokens": 9},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(result)))
            self.end_headers()
            self.wfile.write(result)

    with ThreadingHTTPServer(("127.0.0.1", 0), LocalModel) as server, ExitStack() as cleanup:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        cleanup.callback(server.shutdown)
        bootstrap, lease = _bootstrap(tmp_path / "thread-http-profile")
        cleanup.callback(lease.close)
        cleanup.callback(bootstrap.close)
        http = _HttpFlow(bootstrap, bootstrap=True)
        cleanup.callback(http.close)

        def post(action, payload):
            status, body = http.post(action, payload)
            assert status == 200, (action, status, body)
            return body

        post("initialize_account", {"command_key": "thread-owner", "initial_cash": "100000.00"})
        a = post("home_thread_create", {"title": "First", "instrument_id": "002023.SZ"})["thread"]["thread_id"]
        b = post("home_thread_create", {"title": "Second", "instrument_id": "601899.SH"})["thread"]["thread_id"]
        other = StrategyWorkspaceStore(bootstrap.profile_dir, profile_lease=lease).create_home_thread(
            account_id="fixture-not-current-account", title="Foreign",
        )["thread_id"]
        assert {row["thread_id"] for row in post("home_thread_list", {})["items"]} == {a, b}
        for path, request in (
            ("home_thread_open", {"thread_id": other}),
            ("home_thread_create", {"account_id": "fixture-not-current-account"}),
            ("home_chat", {"thread_id": other, "command_key": "foreign-thread", "message": "No dispatch"}),
        ):
            assert http.post(path, request)[0] != 200
        assert team_prompts == []

        x = {"thread_id": a, "command_key": "team-a", "message": "first-topic",
             "context_mode": "account", "history_limit": 8}
        assert post("home_chat", x)["reply"] == "Team fixture answer"
        assert "002023.SZ" in team_prompts[-1] and "601899.SH" not in team_prompts[-1]
        assert post("home_chat", {**x, "thread_id": b, "command_key": "team-b", "message": "different-topic"})["reply"]
        assert "first-topic" not in team_prompts[-1]
        assert "601899.SH" in team_prompts[-1] and "002023.SZ" not in team_prompts[-1]
        assert post("home_chat", {**x, "command_key": "team-a-follow", "message": "follow-up"})["reply"]
        assert "first-topic" in team_prompts[-1] and "different-topic" not in team_prompts[-1]
        read = {"thread_id": a, "command_key": x["command_key"], "message": x["message"]}
        assert post("home_chat_result_read", read)["response"]["reply"] == "Team fixture answer"
        assert post("home_chat_result_read", {**read, "thread_id": b}) == {"status": "PENDING"}

        post("save_model_settings", {"command_key": "thread-local-model", "config": {
            "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL",
            "protocol": "openai-chat-completions", "base_url": f"http://127.0.0.1:{server.server_port}/v1",
            "quick_model": "personal-fixture", "deep_model": "alternate-fixture", "enabled": True,
        }})
        p = {"thread_id": a, "command_key": "personal-first", "message": "personal-safe-question",
             "model": "personal-fixture", "reasoning_effort": None, "context_scope": "recent-personal"}
        assert post("home_personal_chat", p)["reply"] == "Personal fixture answer"
        assert personal_prompts[-1] == [{"role": "user", "content": p["message"]}]
        assert post("home_personal_chat", p)["cached"] is True
        assert len(personal_prompts) == 1
        assert post("home_personal_chat", {
            **p, "command_key": "personal-follow", "message": "follow the previous question",
        })["thread_id"] == a
        assert [row["role"] for row in personal_prompts[-1]] == ["user", "assistant", "user"]
        assert "personal-safe-question" in str(personal_prompts[-1]) and "first-topic" not in str(personal_prompts[-1])
        assert post("home_personal_chat", {
            **p, "command_key": "personal-new-model", "model": "alternate-fixture",
        })["reply"]
        assert personal_prompts[-1] == [{"role": "user", "content": p["message"]}]
        assert post("home_personal_chat", {
            **p, "command_key": "thread-parser", "message": "买入100股",
        })["paper_action"]["blockers"] == ["ORDER_INSTRUMENT_ID_REQUIRED"]
        assert len(personal_prompts) == 3
        saved = post("home_chat_result_read", {"thread_id": a, "command_key": p["command_key"], "message": p["message"]})
        assert saved["response"]["reply"] == "Personal fixture answer"
        rows = post("home_thread_open", {"thread_id": a})["items"]
        assert {row["session_id"] for row in rows} == {a}
        assert any(row["content"] == "买入100股" for row in rows)
        assert all(row["content"] != "different-topic" for row in rows)
        assert bootstrap.paper_application is None
