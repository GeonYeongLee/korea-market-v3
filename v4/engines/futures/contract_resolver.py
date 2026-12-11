"""Policy-injected futures contract resolution and rollover pinning."""
from __future__ import annotations

import logging
from datetime import date, datetime

from v4.core.assets import FuturesContractSpec
from v4.core.ports.broker import IBrokerPort
from v4.core.ports.feed import IContractRollableFeed
from v4.core.rules.base import IContractPolicy

logger = logging.getLogger("korea_market.v4.engines.futures.contract_resolver")


class ContractResolver:
    """Resolves leg contracts via broker/policy and pins feed contracts while open."""

    def __init__(
        self,
        spec: FuturesContractSpec,
        broker: IBrokerPort,
        feed: IContractRollableFeed | None = None,
        *,
        policies: dict[str, IContractPolicy] | None = None,
    ) -> None:
        self.spec = spec
        self.broker = broker
        self.feed = feed
        self.policies = policies or {}
        self._pinned: dict[str, str] = {}

    def roots(self) -> tuple[str, ...]:
        roots = [self.spec.primary_root]
        if self.spec.micro_root:
            roots.append(self.spec.micro_root)
        return tuple(roots)

    def resolve_leg(self, root: str, as_of: date | None = None) -> tuple[str, str]:
        if root in self._pinned:
            return root, self._pinned[root]
        policy = self.policies.get(root) or self.policies.get(self.spec.venue)
        if policy is not None:
            when = as_of or date.today()
            return policy.resolve_front_month(root, as_of=when, year_digits=2)
        ref = as_of
        if isinstance(ref, datetime):
            ref = ref.date()
        return self.broker.resolve_contract(root, as_of=ref)

    def resolve_all(self, as_of: date | None = None) -> dict[str, tuple[str, str]]:
        return {root: self.resolve_leg(root, as_of) for root in self.roots()}

    def pin_open_legs(self, leg_contracts: dict[str, str]) -> None:
        for root, month in leg_contracts.items():
            if not month:
                continue
            self._pinned[root] = month
            if self.feed is not None:
                self.feed.pin_contract(root, month)

    def unpin_all(self) -> None:
        for root in list(self._pinned.keys()):
            if self.feed is not None:
                self.feed.unpin_contract(root)
        self._pinned.clear()

    def is_pinned(self, root: str) -> bool:
        return root in self._pinned
