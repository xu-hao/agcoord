"""Stand in for the broker's stage callback in executor subprocesses under test.

An executor under test runs as the real subprocess the broker would start, but with no
broker behind it.  Putting this directory on ``PYTHONPATH`` makes every stage report
succeed and appends it to ``$FAKE_STATE/stages.log``, so the executor behaves as it does
under a broker that accepts its reports.

When ``$FAKE_STATE/stop-signal-off-main-thread`` exists, the ``submitted`` report also hands
the executor's SIGTERM to another thread before it is recorded; see
:func:`_handle_sigterm_off_the_main_thread`.
"""

import os
import signal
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


def _accept(stage, say):
    state = os.environ["FAKE_STATE"]
    if stage == "submitted" and os.path.exists(os.path.join(state, "stop-signal-off-main-thread")):
        _handle_sigterm_off_the_main_thread()
    with open(os.path.join(state, "stages.log"), "a", encoding="utf-8") as log:
        log.write(stage + "\n")
    return True


agcoord.overflow_image.report_stage = _accept
