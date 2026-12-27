"""Stand in for the broker's stage callback in executor subprocesses under test.

An executor under test runs as the real subprocess the broker would start, but with no
broker behind it.  Putting this directory on ``PYTHONPATH`` makes every stage report
succeed and appends it to ``$FAKE_STATE/stages.log``, so the executor behaves as it does
under a broker that accepts its reports.

When ``$FAKE_STATE/stop-signal-off-main-thread`` exists, the ``submitted`` report also hands
the executor's SIGTERM to another thread before it is recorded; see
:func:`_handle_sigterm_off_the_main_thread`.

When ``$FAKE_STATE/stop-signal-in-finalizer`` exists, the ``submitted`` report holds SIGTERM
pending until the next ``subprocess.Popen.__del__`` finalizer runs and delivers it there; see
:func:`_deliver_sigterm_in_popen_finalizer`.

When ``$FAKE_STATE/repeat-stop-before-ignoring`` exists, the executor's step that ignores stop
signals first receives another SIGTERM; see :func:`_repeat_the_stop_before_it_is_ignored`.
"""

import os
import signal
import subprocess
import threading

import agcoord.overflow_image


def _handle_sigterm_off_the_main_thread():
    """Make a SIGTERM sent to this process leave the main thread's waits uninterrupted.

    Python runs a signal's handler in the main thread at the interpreter's next check for
    signals.  A signal that arrives after that check and before a wait begins therefore
    leaves the wait uninterrupted, with its handler still to run.  That moment cannot be
    hit on purpose, but the same state can: the main thread blocks SIGTERM and a parked
    thread leaves it unblocked, so the kernel runs the signal's C-level handler on the
    parked thread while the main thread's wait goes on.
    """
    parked = threading.Event()

    def park():
        parked.set()
        threading.Event().wait()

    threading.Thread(target=park, name="sigterm-receiver", daemon=True).start()
    parked.wait()
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})


def _deliver_sigterm_in_popen_finalizer():
    """Hold SIGTERM pending until ``subprocess.Popen.__del__`` runs and deliver it there.

    Every ``subprocess.run`` call finalizes its ``Popen`` instance as it returns, and
    CPython discards any exception raised inside ``__del__``.  Unblocking a pending SIGTERM
    inside ``Popen.__del__`` makes that timing window certain on demand.
    """
    original_del = subprocess.Popen.__del__
    delivered = False

    def deliver_then_finalize(self, *args, **kwargs):
        nonlocal delivered
        if not delivered and signal.SIGTERM in signal.sigpending():
            delivered = True
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGTERM})
        return original_del(self, *args, **kwargs)

    subprocess.Popen.__del__ = deliver_then_finalize
    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})


def _accept(stage, say, *, exit_status=None, shape=None):
    state = os.environ["FAKE_STATE"]
    if stage == "submitted":
        if os.path.exists(os.path.join(state, "stop-signal-off-main-thread")):
            _handle_sigterm_off_the_main_thread()
        if os.path.exists(os.path.join(state, "stop-signal-in-finalizer")):
            _deliver_sigterm_in_popen_finalizer()
    with open(os.path.join(state, "stages.log"), "a", encoding="utf-8") as log:
        log.write(stage + "\n")
    if shape is not None:
        with open(os.path.join(state, "stage-shapes.log"), "a", encoding="utf-8") as shapes_log:
            shapes_log.write(f"{stage}:{shape}\n")
    return True


agcoord.overflow_image.report_stage = _accept


def _repeat_the_stop_before_it_is_ignored():
    """Send the executor a second stop signal just before it would ignore stop signals."""
    ignore = agcoord.overflow_image.ignore_stop_signals

    def repeat_then_ignore():
        signal.raise_signal(signal.SIGTERM)
        ignore()

    agcoord.overflow_image.ignore_stop_signals = repeat_then_ignore


if os.path.exists(os.path.join(os.environ.get("FAKE_STATE", ""), "repeat-stop-before-ignoring")):
    _repeat_the_stop_before_it_is_ignored()
