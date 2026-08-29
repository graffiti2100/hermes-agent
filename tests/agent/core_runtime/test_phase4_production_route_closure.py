from scripts.phase4.validate_production_route_closure import validate


def test_every_phase4_production_route_is_closed():
    assert validate() == []
