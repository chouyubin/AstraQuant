"""One isolated desktop-bootstrap flow: owned memory, selected documents and a local role."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread

from aq_next.persistence.document_library import DocumentLibrary
from test_home_conversation_flow import _HttpFlow
from test_paper_bootstrap import _bootstrap


def test_research_memory_over_desktop_http(tmp_path):
    prompts = []

    class LocalModel(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            prompts.append(body)
            result = json.dumps({
                "model": body["model"], "choices": [{"message": {"content": "Local role reply"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(result)))
            self.end_headers()
            self.wfile.write(result)

    with ThreadingHTTPServer(("127.0.0.1", 0), LocalModel) as model, ExitStack() as resources:
        Thread(target=model.serve_forever, daemon=True).start()
        resources.callback(model.shutdown)
        bootstrap, lease = _bootstrap(tmp_path / "research-profile")
        resources.callback(lease.close)
        resources.callback(bootstrap.close)
        http = _HttpFlow(bootstrap, bootstrap=True)
        resources.callback(http.close)

        def post(action, payload, expected=200):
            status, result = http.post(action, payload)
            assert status == expected, (action, status, result)
            return result

        post("initialize_account", {"command_key": "research-owner", "initial_cash": "100000.00"})
        a = post("home_thread_create", {"title": "A"})["thread"]
        b = post("home_thread_create", {"title": "B"})["thread"]
        account, thread_id = a["account_id"], a["thread_id"]
        db = bootstrap.profile_dir / "research-documents.sqlite3"
        library = DocumentLibrary(db, account_id=account)
        selected = library.import_bytes("chosen.md", b"evidence private chosen")
        library.import_bytes("not-selected.md", b"evidence private forbidden")
        local = {
            "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL",
            "protocol": "openai-chat-completions", "base_url": f"http://127.0.0.1:{model.server_port}/v1",
            "quick_model": "local-fixture", "deep_model": "local-fixture", "enabled": True,
        }
        post("save_model_settings", {"command_key": "research-local-model", "config": local})
        cloud = post("save_named_model_service", {
            "command_key": "research-cloud-fixture", "service_id": None,
            "config": {**local, "deployment": "USER_CONFIGURED_REMOTE", "base_url": "https://invalid.example/v1",
                       "display_name": "Cloud fixture", "api_key": "test-key"},
        })["service"]["service_id"]

        request = {"thread_id": thread_id, "research_role": "counter_reviewer", "command_key": "first-role",
                   "message": "First role question", "model": "local-fixture", "reasoning_effort": None,
                   "context_scope": "recent-personal"}
        assert post("home_research_chat", {**request, "service_id": cloud}, 422)["code"] == (
            "HOME_RESEARCH_LOCAL_MODEL_REQUIRED"
        )
        assert not prompts
        assert post("home_research_chat", request)["reply"] == "Local role reply"
        assert "tools" not in prompts[-1]
        items = post("home_thread_memory_read", {"thread_id": thread_id})["items"]
        anchor = items[-1]["message_id"]
        summary = {"through_message_id": anchor, "summary": "owned summary"}
        post("home_thread_summary_save", {"thread_id": b["thread_id"], **summary}, 400)
        saved = post("home_thread_summary_save", {"thread_id": thread_id, **summary})["summary"]
        post("home_account_preference_save", {"key": "answer_style", "value": "concise"})
        assert post("home_account_preferences_read", {})["items"][0]["value"] == "concise"

        followup = {**request, "command_key": "selected-document-role", "message": "\u4e70\u5165100\u80a1",
                    "document_ids": [selected.id], "document_query": "evidence"}
        reply = post("home_research_chat", followup)
        assert reply["execution_authority"] is False and "paper_action" not in reply
        assert [row["document_id"] for row in reply["references"]] == [selected.id]
        system, user = prompts[-1]["messages"]
        assert system["role"] == "system" and "private chosen" not in system["content"]
        payload = json.loads(user["content"])
        untrusted = payload["untrusted_context"]
        assert untrusted["saved_preferences"]["response_length"] == "concise"
        assert untrusted["thread"]["summary"]["text"] == "owned summary"
        assert "private chosen" in untrusted["references"][0]["snippet"]
        assert "private forbidden" not in user["content"]
        assert payload["runtime_facts"]["market"] == {"status": "UNKNOWN"}
        assert post("home_research_chat", followup)["cached"] is True
        assert len(prompts) == 2

        delete = {"thread_id": thread_id, "expected_revision": saved["revision"]}
        post("home_thread_summary_delete", {**delete, "expected_revision": 0}, 409)
        assert post("home_thread_summary_delete", delete)["deleted"] is True
        assert post("home_thread_memory_read", {"thread_id": thread_id})["summary"] is None
        assert post("home_account_preference_delete", {"key": "answer_style"})["deleted"] is True
        assert post("home_account_preferences_read", {})["items"] == []
        assert bootstrap.paper_application is None
