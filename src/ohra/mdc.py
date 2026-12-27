"""The mapped diagnostic context (MDC): the values ``Behaviors.with_mdc`` puts on the log records
an actor makes. Pekko uses slf4j's thread-local MDC; asyncio's actors share a thread, so ohra
keeps it in a context variable, and ``MdcFilter`` copies it onto each record.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from contextvars import ContextVar
from types import MappingProxyType
from typing import final, override

NO_MDC: Mapping[str, str] = MappingProxyType({})

# A task copies it from the one that starts it. Tasks that outlive the message they were started
# under (an actor's loop, an association) set it to NO_MDC first.
current_mdc: ContextVar[Mapping[str, str]] = ContextVar("ohra.mdc", default=NO_MDC)


@final
class MdcFilter(logging.Filter):
    """Puts the values of ``Behaviors.with_mdc`` on each record: all of them as the dict
    ``record.mdc``, and each as an attribute of its own, so a format can use ``%(txId)s``. A key
    the record already uses, such as ``name`` or ``message``, is in ``record.mdc`` only.

    Add it to a handler, not to a logger, whose filters do not see its children's records. With a
    ``QueueHandler``, add it to that one: the listener's thread has no MDC. It drops nothing."""

    def __init__(self) -> None:
        super().__init__()

    @override
    def filter(self, record: logging.LogRecord) -> bool:
        if hasattr(record, "mdc"):
            return True  # another handler's filter was first, perhaps in another thread
        mdc = dict(current_mdc.get())
        record.mdc = mdc
        for key, value in mdc.items():
            # Formatter writes message and asctime later: Logger.makeRecord refuses them too
            if key not in ("message", "asctime") and not hasattr(record, key):
                setattr(record, key, value)
        return True
