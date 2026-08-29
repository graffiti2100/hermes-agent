from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def _source(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_background_review_has_no_production_trigger_or_delivery_path():
    assert "def _spawn_background_review(" not in _source("run_agent.py")
    assert "_spawn_background_review(" not in _source("agent/turn_finalizer.py")
    assert "_spawn_background_review(" not in _source("agent/codex_runtime.py")
    assert "background_review_callback" not in _source("gateway/run.py")
    assert "background_review_callback" not in _source("tui_gateway/server.py")


def test_feishu_comment_event_has_no_registered_ingress():
    source = _source("plugins/platforms/feishu/adapter.py")
    assert "drive.notice.comment_add_v1" not in source
    assert "_on_drive_comment_event" not in source


def test_legacy_run_mutations_are_permanently_disabled():
    source = _source("gateway/platforms/api_server.py")
    assert 'add_post("/v1/runs", self._handle_disabled_legacy_run_control)' in source
    assert 'add_post("/v1/runs/{run_id}/approval", self._handle_disabled_legacy_run_control)' in source
    assert 'add_post("/v1/runs/{run_id}/stop", self._handle_disabled_legacy_run_control)' in source
    assert 'status=410' in source
