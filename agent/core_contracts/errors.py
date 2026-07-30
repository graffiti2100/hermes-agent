"""Errors raised by process-neutral core contracts."""


class ContractError(ValueError):
    """Base error for malformed or inadmissible contract data."""


class UnknownContractValue(ContractError):
    """Raised when a closed contract receives an unknown value."""


class ContractConflict(ContractError):
    """Raised when one logical key is reused with conflicting immutable data."""
