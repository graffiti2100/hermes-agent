"""Reviewed construction boundary for isolated and diagnostic agent creators.

The registry is intentionally closed: a caller selects a reviewed semantic alias,
never an arbitrary execution class.  Isolated creators receive a context-local
Hermes home for construction and every proxied method call, plus an explicitly
located SQLite store where their reviewed policy permits persistence.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
import tempfile
from types import MappingProxyType
from typing import Any, Callable, Iterator, Mapping

from hermes_constants import (
    get_hermes_home,
    reset_hermes_home_override,
    set_hermes_home_override,
)


class CreatorFactoryError(RuntimeError):
    """Base class for reviewed creator admission failures."""


class UnknownCreatorAlias(CreatorFactoryError):
    """The caller requested a creator absent from the reviewed registry."""


class ManagedIdentityRejected(CreatorFactoryError):
    """An isolated creator attempted to adopt caller-owned managed identity."""


class ProductionHomeRejected(CreatorFactoryError):
    """An isolated creator was pointed at the active production Hermes home."""


@dataclass(frozen=True, slots=True)
class CreatorDefinition:
    alias: str
    execution_class: str | None
    isolated: bool
    store_policy: str


_DEFINITIONS: Mapping[str, CreatorDefinition] = MappingProxyType(
    {
        definition.alias: definition
        for definition in (
            CreatorDefinition("creator.batch", "standalone_isolated", True, "isolated"),
            CreatorDefinition("creator.cli_alias", None, False, "inherited"),
            CreatorDefinition("creator.oneshot", "standalone_isolated", True, "isolated"),
            CreatorDefinition("creator.prompt_size", "diagnostic", True, "none"),
            CreatorDefinition("creator.run_agent", "standalone_isolated", True, "isolated"),
            CreatorDefinition(
                "creator.tool_search_livetest", "diagnostic", True, "isolated"
            ),
        )
    }
)

_MANAGED_IDENTITY_ARGUMENTS = frozenset(
    {
        "chat_id",
        "gateway_session_key",
        "parent_session_id",
        "session_id",
        "thread_id",
    }
)


@contextmanager
def _home_scope(home: Path) -> Iterator[None]:
    token = set_hermes_home_override(home)
    try:
        yield
    finally:
        reset_hermes_home_override(token)


class RegisteredIsolatedAgent:
    """Transparent agent proxy that reapplies its isolated home per operation."""

    __slots__ = ("_agent", "_closed", "_session_db", "_temporary_home", "isolated_home")

    def __init__(
        self,
        agent: object,
        isolated_home: Path,
        *,
        session_db: object | None,
        temporary_home: tempfile.TemporaryDirectory[str] | None,
    ) -> None:
        object.__setattr__(self, "_agent", agent)
        object.__setattr__(self, "_closed", False)
        object.__setattr__(self, "_session_db", session_db)
        object.__setattr__(self, "_temporary_home", temporary_home)
        object.__setattr__(self, "isolated_home", isolated_home)

    def __getattr__(self, name: str) -> Any:
        value = getattr(object.__getattribute__(self, "_agent"), name)
        if not callable(value):
            return value

        @wraps(value)
        def scoped(*args: object, **kwargs: object) -> Any:
            if object.__getattribute__(self, "_closed"):
                raise CreatorFactoryError("isolated agent is closed")
            with _home_scope(object.__getattribute__(self, "isolated_home")):
                return value(*args, **kwargs)

        return scoped

    def __setattr__(self, name: str, value: object) -> None:
        if name in self.__slots__:
            object.__setattr__(self, name, value)
            return
        setattr(object.__getattribute__(self, "_agent"), name, value)

    def close(self) -> None:
        if object.__getattribute__(self, "_closed"):
            return
        object.__setattr__(self, "_closed", True)
        session_db = object.__getattribute__(self, "_session_db")
        if session_db is not None:
            close = getattr(session_db, "close", None)
            if callable(close):
                close()
        temporary_home = object.__getattribute__(self, "_temporary_home")
        if temporary_home is not None:
            temporary_home.cleanup()

    def __enter__(self) -> RegisteredIsolatedAgent:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


def registered_creator_definitions() -> Mapping[str, CreatorDefinition]:
    """Return the immutable reviewed registry for structural verification."""

    return _DEFINITIONS


def _default_agent_factory(*args: object, **kwargs: object) -> object:
    from run_agent import AIAgent

    return AIAgent(*args, **kwargs)


def _validate_isolated_kwargs(kwargs: Mapping[str, object]) -> None:
    managed = sorted(name for name in _MANAGED_IDENTITY_ARGUMENTS if kwargs.get(name))
    if managed:
        raise ManagedIdentityRejected(
            "isolated creator cannot adopt managed identity arguments: "
            + ", ".join(managed)
        )
    if kwargs.get("session_db") is not None:
        raise ManagedIdentityRejected("isolated creator cannot adopt a shared session_db")


def create_registered_agent(
    alias: str,
    *args: object,
    isolated_home: str | Path | None = None,
    agent_factory: Callable[..., object] | None = None,
    **kwargs: object,
) -> object:
    """Resolve one reviewed creator and construct it under its owned policy."""

    definition = _DEFINITIONS.get(alias)
    if definition is None:
        raise UnknownCreatorAlias(alias)
    factory = agent_factory or _default_agent_factory
    if not definition.isolated:
        if isolated_home is not None:
            raise CreatorFactoryError("non-isolated alias cannot accept isolated_home")
        return factory(*args, **kwargs)

    _validate_isolated_kwargs(kwargs)
    production_home = get_hermes_home().resolve()
    temporary_home: tempfile.TemporaryDirectory[str] | None = None
    if isolated_home is None:
        temporary_home = tempfile.TemporaryDirectory(prefix="hermes-creator-")
        home = Path(temporary_home.name).resolve()
    else:
        home = Path(isolated_home).expanduser().resolve()
        if home == production_home and definition.alias != "creator.prompt_size":
            raise ProductionHomeRejected(str(home))
        home.mkdir(parents=True, exist_ok=True)

    session_db: object | None = None
    constructor_kwargs = dict(kwargs)
    try:
        with _home_scope(home):
            if definition.store_policy == "isolated":
                from hermes_state import SessionDB

                session_db = SessionDB(home / "state.db")
                constructor_kwargs["session_db"] = session_db
            agent = factory(*args, **constructor_kwargs)
    except BaseException:
        if session_db is not None:
            close = getattr(session_db, "close", None)
            if callable(close):
                close()
        if temporary_home is not None:
            temporary_home.cleanup()
        raise
    return RegisteredIsolatedAgent(
        agent,
        home,
        session_db=session_db,
        temporary_home=temporary_home,
    )


__all__ = (
    "CreatorDefinition",
    "CreatorFactoryError",
    "ManagedIdentityRejected",
    "ProductionHomeRejected",
    "RegisteredIsolatedAgent",
    "UnknownCreatorAlias",
    "create_registered_agent",
    "registered_creator_definitions",
)
