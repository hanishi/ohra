"""Apache Pekko's ShardingDocExample on one cluster node, with a todo service hooked up to two
todo lists: each update is saved once, in order, and accepted."""

from typing import Any

from todo_list import (
    DB,
    Accepted,
    Response,
    State,
    TodoServiceCommand,
    UpdateTodo,
    init,
)
from ohra import (
    DONE,
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    Cluster,
    ClusterSettings,
    Done,
    Join,
)
from ohra.testkit import MultiNodeConfig, MultiNodeSpec, TestProbe, multi_node_spec

config = MultiNodeConfig()
config.role("node")
config.common_config(cluster=ClusterSettings())


class InMemoryDB(DB):
    """Pekko's ``DB``, faked: every state saved, per list."""

    def __init__(self) -> None:
        self.saved: dict[str, list[State]] = {}

    async def save(self, id: str, value: State) -> Done:
        self.saved.setdefault(id, []).append(value)
        return DONE

    async def load(self, id: str) -> State:
        states = self.saved.get(id)
        return states[-1] if states else State(())


@multi_node_spec(config)
async def test_every_update_is_saved_once_and_accepted(spec: MultiNodeSpec):
    Cluster(spec.system).manager.tell(Join(Cluster(spec.system).self_address))
    db = InMemoryDB()

    services: TestProbe[ActorRef[TodoServiceCommand]] = spec.create_test_probe()

    @Behaviors.setup
    def guardian(ctx: ActorContext[Any]) -> Behavior[Any]:
        services.ref.tell(init(ctx, db))
        return Behaviors.empty

    spec.spawn(guardian)
    service = await services.receive_message()

    async def update(list_id: str, item: str, completed: bool = False) -> Response:
        reply: TestProbe[Response] = spec.create_test_probe()
        service.tell(UpdateTodo(list_id, item, completed, reply.ref))
        return await reply.receive_message(10.0)

    # Rejected until the service has its first RequestNext
    async def first_update_accepted() -> None:
        assert await update("list-1", "milk") == Accepted()

    await spec.await_assert(first_update_accepted)
    assert await update("list-2", "bread") == Accepted()
    assert await update("list-1", "eggs") == Accepted()
    assert await update("list-1", "milk", completed=True) == Accepted()

    assert db.saved == {
        "list-1": [State(("milk",)), State(("milk", "eggs")), State(("eggs",))],
        "list-2": [State(("bread",))],
    }
