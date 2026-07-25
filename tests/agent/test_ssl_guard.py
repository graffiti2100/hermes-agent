import logging

import pytest

from agent import ssl_guard
from agent.errors import SSLConfigurationError


class _ContextWithUnsupportedEnumeration:
    def get_ca_certs(self):
        raise NotImplementedError


class _ContextWithNoCertificates:
    def get_ca_certs(self):
        return []


def test_validate_bundle_accepts_backend_that_cannot_enumerate_certificates(
    tmp_path, monkeypatch, caplog
):
    bundle = tmp_path / "ca.pem"
    bundle.write_text("placeholder", encoding="utf-8")
    monkeypatch.setattr(
        ssl_guard.ssl,
        "create_default_context",
        lambda **_kwargs: _ContextWithUnsupportedEnumeration(),
    )

    with caplog.at_level(logging.DEBUG, logger=ssl_guard.__name__):
        ssl_guard._validate_bundle_path("test", str(bundle))

    assert "cannot enumerate certificates" in caplog.text


def test_validate_bundle_still_rejects_definitively_empty_certificate_store(
    tmp_path, monkeypatch
):
    bundle = tmp_path / "ca.pem"
    bundle.write_text("placeholder", encoding="utf-8")
    monkeypatch.setattr(
        ssl_guard.ssl,
        "create_default_context",
        lambda **_kwargs: _ContextWithNoCertificates(),
    )

    with pytest.raises(SSLConfigurationError, match="did not load any certificates"):
        ssl_guard._validate_bundle_path("test", str(bundle))
