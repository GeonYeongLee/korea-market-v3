"""Pure Pluggable Registries for Strategies, Brokers, and Feeds."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any, Generic, TypeVar

T = TypeVar("T")


class Registry(Generic[T]):
    """Generic named factory registry with deterministic lookup and test snapshot isolation."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._entries: dict[str, Callable[..., T]] = {}

    def register(
        self, key: str, factory: Callable[..., T] | None = None
    ) -> Callable[..., Any]:
        """Registers `factory` under `key` either directly or as a decorator."""
        norm = str(key).strip()
        if not norm:
            raise ValueError(f"{self.name} registry key must not be empty")

        def _decorator(fn: Callable[..., T]) -> Callable[..., T]:
            if norm in self._entries:
                raise ValueError(f"Duplicate {self.name} registration: {norm!r}")
            self._entries[norm] = fn
            return fn

        if factory is not None:
            return _decorator(factory)
        return _decorator

    def get(self, key: str) -> Callable[..., T]:
        if key not in self._entries:
            raise KeyError(f"Unknown {self.name} key: {key!r}")
        return self._entries[key]

    def create(self, key: str, *args: Any, **kwargs: Any) -> T:
        return self.get(key)(*args, **kwargs)

    def contains(self, key: str) -> bool:
        return key in self._entries

    def keys(self) -> tuple[str, ...]:
        return tuple(sorted(self._entries.keys()))

    def clear(self) -> None:
        self._entries.clear()

    def snapshot(self) -> dict[str, Callable[..., T]]:
        return dict(self._entries)

    def restore(self, snap: dict[str, Callable[..., T]]) -> None:
        self._entries = dict(snap)


StrategyRegistry: Registry[Any] = Registry("strategy")
BrokerRegistry: Registry[Any] = Registry("broker")
FeedRegistry: Registry[Any] = Registry("feed")
