import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass(order=True, kw_only=True)
class AlertItem:
    priority: int
    title: str = field(compare=False)
    content: str = field(compare=False)
    category: str = field(default="GENERAL", compare=False)
    timestamp: int = field(default_factory=time.monotonic_ns)
    on_sent: Callable[[], Any] | None = field(default=None, compare=False, repr=False)
