from collections import defaultdict
from threading import Lock


class Metrics:
    def __init__(self) -> None:
        self._lock = Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], int] = defaultdict(int)
        self._gauges: dict[str, float] = {}

    def inc(self, name: str, value: int = 1, **labels: str) -> None:
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._counters[key] += value

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = value

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            for (name, labels), val in sorted(self._counters.items()):
                if labels:
                    lbl = ",".join(f'{k}="{v}"' for k, v in labels)
                    lines.append(f"{name}{{{lbl}}} {val}")
                else:
                    lines.append(f"{name} {val}")
            for name, val in sorted(self._gauges.items()):
                lines.append(f"{name} {val}")
        return "\n".join(lines) + ("\n" if lines else "")


metrics = Metrics()
