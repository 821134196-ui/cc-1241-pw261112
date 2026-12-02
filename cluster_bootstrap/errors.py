"""Typed errors for the bootstrap / routing domain."""

from __future__ import annotations


class BootstrapError(Exception):
    """Base class for bootstrap-address failures."""


class BootstrapUnauthorized(BootstrapError):
    """The caller's component is not allowed to use a bootstrap address."""


class BootstrapExpired(BootstrapError):
    """A bootstrap lease/round has passed its effective expiry instant."""


class BootstrapUnknown(BootstrapError):
    """An address is not a known bootstrap address."""


class NoOfficialRecord(Exception):
    """The official DNS has no currently visible record for a name.

    The application side treats this as "official routing is not available yet";
    it must never fall back to a bootstrap/temporary address.
    """


class StaleIdentity(Exception):
    """A message claims an incarnation older than the one already observed.

    This is the fencing mechanism that separates an old process generation
    (same stable node id, lower incarnation) from a recovered/new identity.
    """


class EndpointUnreachable(Exception):
    """No live process is bound to the requested endpoint."""


class ProtocolError(Exception):
    """A malformed or unsupported protocol message."""


class StorageNotReady(Exception):
    """The control plane attempted to publish official DNS before its storage
    cluster had formed a quorum."""
