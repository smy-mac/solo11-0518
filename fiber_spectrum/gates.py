"""Controllable pause points for exercising prepare/commit interleavings.

Heavy calculations (bidirectional pairing in :mod:`fiber_spectrum.matching`
and the along-route power waterfall in :mod:`fiber_spectrum.lifecycle`) run
in a lock-free preparation phase, before the SQLite write transaction is
taken.  Production code calls :func:`checkpoint` at those points; with no
pause installed the call returns immediately, so normal operation is
unaffected.

Regression tests install a pause to park a worker thread inside the
preparation phase while another connection commits, then release it and
inspect how the authoritative commit-phase re-evaluation resolves the
interleaving.  The pauses are keyed by business identity (round or service)
rather than by thread, so unrelated submissions are never blocked.
"""
import threading


class Pause:
    def __init__(self):
        self.arrived = threading.Event()
        self.release = threading.Event()


_PAUSES = {}
_LOCK = threading.Lock()


def install(kind, key):
    """Arm a pause identified by ``(kind, key)`` and return its handle."""
    pause = Pause()
    with _LOCK:
        _PAUSES[(kind, key)] = pause
    return pause


def checkpoint(kind, key):
    """Block while a pause is armed for ``(kind, key)``; otherwise return."""
    with _LOCK:
        pause = _PAUSES.get((kind, key))
    if pause is None:
        return
    pause.arrived.set()
    try:
        pause.release.wait()
    finally:
        # Never leave a parked worker stuck if the surrounding test unwinds.
        pause.arrived.clear()


def release(kind, key):
    """Release and disarm the pause for ``(kind, key)``."""
    with _LOCK:
        pause = _PAUSES.pop((kind, key), None)
    if pause is not None:
        pause.release.set()


def clear():
    """Release every armed pause (test cleanup)."""
    with _LOCK:
        pauses = list(_PAUSES.values())
        _PAUSES.clear()
    for pause in pauses:
        pause.release.set()
