import queue
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import cli as cli_module
import hermes_cli.callbacks as callbacks


class _ImmediateEmptyQueue:
    def get(self, timeout=None):
        raise queue.Empty


def test_refactored_clarify_callback_timeout_stops_instead_of_deciding():
    cli = SimpleNamespace(
        _clarify_state=None,
        _clarify_freetext=False,
        _clarify_deadline=0,
        _app=SimpleNamespace(invalidate=MagicMock()),
    )

    with patch.dict(cli_module.CLI_CONFIG["clarify"], {"timeout": 0}), \
         patch.object(callbacks.queue, "Queue", return_value=_ImmediateEmptyQueue()), \
         patch.object(callbacks, "cprint") as printed:
        result = callbacks.clarify_callback(cli, "Pick a path?", ["A", "B"])

    assert result == "__HERMES_CLARIFY_TIMEOUT_STOP__"
    summary = "\n".join(str(call.args[0]) for call in printed.call_args_list).lower()
    assert "agent will decide" not in summary
    assert "task will pause" in summary
