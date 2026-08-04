from pathlib import Path

import pytest

from hermes_constants import get_hermes_home


def test_livetest_factory_accepts_temp_home_and_rejects_production_home(tmp_path):
    from agent.creator_factory import ProductionHomeRejected, create_registered_agent

    temporary_home = tmp_path / "diagnostic"
    temporary_home.mkdir()
    captured = {}

    def factory(**kwargs):
        captured["home"] = get_hermes_home()
        return object()

    agent = create_registered_agent(
        "creator.tool_search_livetest",
        isolated_home=temporary_home,
        agent_factory=factory,
    )
    try:
        assert captured["home"] == temporary_home.resolve()
    finally:
        agent.close()

    with pytest.raises(ProductionHomeRejected):
        create_registered_agent(
            "creator.tool_search_livetest",
            isolated_home=get_hermes_home(),
            agent_factory=factory,
        )


def test_livetest_source_does_not_copy_or_load_production_vault_files():
    source = Path("scripts/tool_search_livetest.py").read_text(encoding="utf-8")
    assert "auth.json" not in source
    assert ' / ".env"' not in source
    assert "load_hermes_dotenv" not in source
