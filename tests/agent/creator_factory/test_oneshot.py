from pathlib import Path

import pytest


def test_oneshot_factory_uses_isolated_store_and_rejects_shared_store():
    from agent.creator_factory import ManagedIdentityRejected, create_registered_agent

    captured = {}

    def factory(**kwargs):
        captured.update(kwargs)
        return object()

    agent = create_registered_agent("creator.oneshot", agent_factory=factory)
    try:
        assert Path(captured["session_db"].db_path).parent == agent.isolated_home
    finally:
        agent.close()

    with pytest.raises(ManagedIdentityRejected):
        create_registered_agent(
            "creator.oneshot", agent_factory=factory, session_db=object()
        )
