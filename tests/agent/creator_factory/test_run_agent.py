import pytest


def test_run_agent_factory_is_isolated_and_rejects_managed_ids():
    from agent.creator_factory import ManagedIdentityRejected, create_registered_agent

    agent = create_registered_agent("creator.run_agent", agent_factory=lambda **kwargs: object())
    try:
        assert agent.isolated_home.is_absolute()
    finally:
        agent.close()

    with pytest.raises(ManagedIdentityRejected):
        create_registered_agent(
            "creator.run_agent",
            agent_factory=lambda **kwargs: object(),
            gateway_session_key="managed:gateway:key",
        )


def test_run_agent_main_preserves_result_and_closes_registered_agent(monkeypatch, capsys):
    import run_agent

    captured = {}

    class FakeAgent:
        closed = False

        def run_conversation(self, prompt):
            captured["prompt"] = prompt
            return {
                "completed": True,
                "api_calls": 1,
                "messages": [{"role": "assistant", "content": "done"}],
                "final_response": "done",
            }

        def close(self):
            self.closed = True

    fake = FakeAgent()

    def factory(alias, **kwargs):
        captured["alias"] = alias
        captured["agent_factory"] = kwargs.pop("agent_factory")
        captured["kwargs"] = kwargs
        return fake

    monkeypatch.setattr(run_agent, "create_registered_agent", factory)
    run_agent.main(query="hello", model="test/model", api_key="test")

    assert captured["alias"] == "creator.run_agent"
    assert captured["agent_factory"] is run_agent.AIAgent
    assert captured["prompt"] == "hello"
    assert fake.closed is True
    assert "done" in capsys.readouterr().out
