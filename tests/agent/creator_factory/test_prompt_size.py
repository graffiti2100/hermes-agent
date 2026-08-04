from hermes_constants import get_hermes_home


def test_prompt_size_factory_is_read_only_and_uses_no_store():
    from agent.creator_factory import create_registered_agent

    captured = {}

    class FakeAgent:
        def effective_home(self):
            return get_hermes_home()

    def factory(**kwargs):
        captured.update(kwargs)
        return FakeAgent()

    agent = create_registered_agent("creator.prompt_size", agent_factory=factory)
    try:
        assert "session_db" not in captured
        assert agent.effective_home() == agent.isolated_home
    finally:
        agent.close()
