"""Adapter contract.

An adapter is the only SUT-specific code in the probe.  It has to do three things
and nothing else: publish opaque frames, deliver frames received from the system
to the sink, and report counters the system itself exposes so that the probe can
cross-check its own accounting against an independent source.

The probe never reads the SUT's source code, configuration or internal state.
"""

from __future__ import annotations

import abc
from typing import Callable

OnSample = Callable[[bytes, float], None]


class Source(abc.ABC):
    """A publish/subscribe path into the system under test."""

    #: short identifier used in specs and reports
    name: str = "abstract"
    #: third-party packages this adapter needs
    requires: tuple[str, ...] = ()

    def __init__(self, address: str, **options):
        self.address = address
        self.options = options
        self.stream = options.get("stream", "sv.samples")

    @abc.abstractmethod
    def open(self) -> None:
        """Connect, create topics if needed, and start the consumer."""

    @abc.abstractmethod
    def publish(self, batch: list[bytes]) -> None:
        """Hand ``batch`` to the system.  Must not block on the sink."""

    @abc.abstractmethod
    def start_consume(self, on_sample: OnSample) -> None:
        """Deliver every frame the system produces to ``on_sample``.

        ``on_sample(raw, arrival_ts)`` is called from an adapter thread; it may
        block, so adapters must not serialise delivery behind a shared lock that
        the sink also needs.
        """

    @abc.abstractmethod
    def close(self) -> None:
        """Stop consuming and release connections."""

    def flush(self) -> None:
        """Push out anything the path is still holding.  Optional."""

    def stats(self) -> dict:
        """Counters reported by the system, for cross-checking.  Optional."""
        return {}


class AdapterUnavailable(RuntimeError):
    """Raised when an optional client library is missing."""
