"""Apache Pekko's ClusterShardingHealthCheck (ClusterShardingHealthCheck.scala): a readiness check
that passes once the local shard regions it names have registered with their coordinator. Add it
in code: ``Management(system).health.add_readiness_check("sharding", check)``."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from ...patterns import AskTimeoutError, start_ask
from ...ref import ActorRef
from ..core import Cluster
from .shard import GetShardRegionStatus, ShardRegionStatus

if TYPE_CHECKING:
    from ...system import ActorSystem

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ClusterShardingHealthCheckSettings:
    """Pekko's ``pekko.cluster.sharding.healthcheck``: ``names`` are the entity type names whose
    regions must have registered with the coordinator (none: the check always passes);
    ``timeout`` bounds a region's answer and should be below Management's ``check_timeout``;
    ``disabled_after`` is how long after the member is Up the check is performed at all, after
    which it always passes. Durations are seconds."""

    names: frozenset[str] = frozenset()
    timeout: float = 5.0
    disabled_after: float = 10.0

    def __post_init__(self) -> None:
        if self.timeout <= 0:
            raise ValueError("timeout must be > 0")
        if self.disabled_after <= 0:
            raise ValueError("disabled_after must be > 0")


def _shard_region(system: ActorSystem[Any]) -> Callable[[str], ActorRef[Any]]:
    """Pekko's ``ClusterSharding(system).shardRegion(name)``: the region (or proxy) that ``init``
    started on this node, else ``LookupError``."""

    def lookup(name: str) -> ActorRef[Any]:
        from . import ClusterSharding  # the package imports this module

        region = ClusterSharding(system)._regions.get(name)  # pyright: ignore[reportPrivateUsage]
        if region is None:
            raise LookupError(f"ClusterSharding.init was not called for {name!r} on this node")
        return region

    return lookup


class ClusterShardingHealthCheck:
    """``await check()`` is True once every region in ``settings.names`` has answered that it is
    registered with its coordinator, and from then on; also True with no names, and once
    ``disabled_after`` has passed since the first call made while this member was Up. A region
    that does not answer within ``timeout`` fails the check; a name with no region on this node
    raises ``LookupError``, which Management reports as a failed check."""

    def __init__(
        self,
        system: ActorSystem[Any],
        settings: ClusterShardingHealthCheckSettings = ClusterShardingHealthCheckSettings(),
        shard_region: Callable[[str], ActorRef[Any]] | None = None,
    ) -> None:
        self._system = system
        self._settings = settings
        self._shard_region = shard_region or _shard_region(system)
        # Once the check has passed it always does
        self._registered = False
        self._started_timestamp: float | None = None

    def _is_member_up(self) -> bool:
        status = Cluster(self._system).self_member.status
        return status != "joining" and status != "removed"

    async def __call__(self) -> bool:
        settings = self._settings
        now = self._system.scheduler.current_time
        if not settings.names or self._registered:
            return True
        if (
            self._started_timestamp is not None
            and now > self._started_timestamp + settings.disabled_after
        ):
            return True
        if self._started_timestamp is None and self._is_member_up():
            self._started_timestamp = now
        # a name with no region raises here and fails the check, as Pekko's shardRegion(name)
        regions = [self._shard_region(name) for name in settings.names]
        try:
            responses: list[ShardRegionStatus] = await asyncio.gather(
                *(
                    start_ask(
                        region,
                        GetShardRegionStatus,
                        settings.timeout,
                        scheduler=self._system.scheduler,
                    )
                    for region in regions
                )
            )
        except AskTimeoutError:
            log.debug(
                "Shard regions [%s] did not respond in time. Failing health check.",
                ",".join(settings.names),
            )
            return False
        all_registered = all(r.registered_with_coordinator for r in responses)
        if not all_registered:
            log.info(
                "Not all shard regions have registered with coordinator. Still to register: [%s]",
                ",".join(r.type_name for r in responses if not r.registered_with_coordinator),
            )
        if all_registered:
            self._registered = True
        return all_registered
