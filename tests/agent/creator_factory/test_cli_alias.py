import pytest


def test_cli_alias_resolves_registered_factory_and_rejects_unknown_alias():
    from agent.creator_factory import UnknownCreatorAlias, create_registered_agent

    marker = object()
    assert (
        create_registered_agent(
            "creator.cli_alias", agent_factory=lambda **kwargs: marker, model="test"
        )
        is marker
    )
    with pytest.raises(UnknownCreatorAlias):
        create_registered_agent("creator.not-reviewed", agent_factory=lambda **kwargs: marker)
