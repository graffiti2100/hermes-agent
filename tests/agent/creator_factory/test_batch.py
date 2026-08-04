from pathlib import Path

import pytest

from hermes_constants import get_hermes_home


def test_batch_factory_isolated_run_and_managed_key_rejection(tmp_path):
    from agent.creator_factory import ManagedIdentityRejected, create_registered_agent

    production = tmp_path / "production"
    production.mkdir()
    captured = {}

    class FakeAgent:
        def effective_home(self):
            return get_hermes_home()

    def factory(**kwargs):
        captured.update(kwargs)
        captured["construction_home"] = get_hermes_home()
        return FakeAgent()

    agent = create_registered_agent("creator.batch", agent_factory=factory)
    try:
        assert agent.effective_home() == agent.isolated_home
        assert captured["construction_home"] == agent.isolated_home
        assert Path(captured["session_db"].db_path).parent == agent.isolated_home
    finally:
        agent.close()

    with pytest.raises(ManagedIdentityRejected):
        create_registered_agent(
            "creator.batch", agent_factory=factory, session_id="managed-thread"
        )
