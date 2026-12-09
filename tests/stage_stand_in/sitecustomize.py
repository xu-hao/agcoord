"""Stand in for the broker's stage callback in executor subprocesses under test.

An executor under test runs as the real subprocess the broker would start, but with no
broker behind it.  Putting this directory on ``PYTHONPATH`` makes every stage report
succeed and appends it to ``$FAKE_STATE/stages.log``, so the executor behaves as it does
under a broker that accepts its reports.
"""

import os

import agcoord.overflow_image


def _accept(stage, say):
    with open(os.path.join(os.environ["FAKE_STATE"], "stages.log"), "a", encoding="utf-8") as log:
        log.write(stage + "\n")
    return True


agcoord.overflow_image.report_stage = _accept
