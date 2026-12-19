"""Apache Pekko's ShardingDocExample: todo lists as sharded entities, each saving its whole state
to a database on every change and confirming an update once the save has completed, and a todo
service that sends them the updates through a sharding producer controller."""

from dataclasses import dataclass
from typing import Any, Protocol

from ohra import (
    ActorContext,
    ActorRef,
    Behavior,
    Behaviors,
    Cluster,
    ClusterSharding,
    ConsumerController,
    Done,
    Entity,
    EntityTypeKey,
    Failure,
    ShardingConsumerController,
    ShardingProducerController,
    Success,
    Try,
    remotable,
)

# the consumer


@dataclass(frozen=True)
class State:
    tasks: tuple[str, ...]


class DB(Protocol):
    async def save(self, id: str, value: State) -> Done: ...
    async def load(self, id: str) -> State: ...


@remotable
@dataclass(frozen=True)
class AddTask:
    item: str


@remotable
@dataclass(frozen=True)
class CompleteTask:
    item: str


type TodoCommand = AddTask | CompleteTask


@dataclass(frozen=True)
class InitialState:
    state: State


@dataclass(frozen=True)
class SaveSuccess:
    confirm_to: ActorRef[ConsumerController.Confirmed]


@dataclass(frozen=True)
class DBError:
    cause: Exception


@dataclass(frozen=True)
class CommandDelivery:
    command: TodoCommand
    confirm_to: ActorRef[ConsumerController.Confirmed]


type TodoListMessage = InitialState | SaveSuccess | DBError | CommandDelivery


def todo_list(
    id: str, db: DB, consumer_controller: ActorRef[ConsumerController.Start[TodoCommand]]
) -> Behavior[TodoListMessage]:
    @Behaviors.setup
    def setup(ctx: ActorContext[TodoListMessage]) -> Behavior[TodoListMessage]:
        def adapt_load(result: Try[State]) -> TodoListMessage:
            match result:
                case Success(value):
                    return InitialState(value)
                case Failure(cause):
                    return DBError(cause)

        ctx.pipe_to_self(db.load(id), adapt_load)

        @Behaviors.receive_message
        def start(msg: TodoListMessage) -> Behavior[TodoListMessage]:
            match msg:
                case InitialState(state):

                    def adapt_delivery(
                        delivery: ConsumerController.Delivery[TodoCommand],
                    ) -> TodoListMessage:
                        return CommandDelivery(delivery.message, delivery.confirm_to)

                    delivery_adapter = ctx.message_adapter(adapt_delivery)
                    consumer_controller.tell(ConsumerController.Start(delivery_adapter))
                    return active(ctx, id, db, state)
                case DBError(cause):
                    raise cause
                case _:
                    return Behaviors.unhandled

        return start

    return setup


def active(
    ctx: ActorContext[TodoListMessage], id: str, db: DB, state: State
) -> Behavior[TodoListMessage]:
    @Behaviors.receive_message
    def on_message(msg: TodoListMessage) -> Behavior[TodoListMessage]:
        match msg:
            case CommandDelivery(AddTask(item), confirm_to):
                new_state = State((*state.tasks, item))
                save(ctx, id, db, new_state, confirm_to)
                return active(ctx, id, db, new_state)
            case CommandDelivery(CompleteTask(item), confirm_to):
                new_state = State(tuple(task for task in state.tasks if task != item))
                save(ctx, id, db, new_state, confirm_to)
                return active(ctx, id, db, new_state)
            case SaveSuccess(confirm_to):
                confirm_to.tell(ConsumerController.CONFIRMED)
                return Behaviors.same
            case DBError(cause):
                raise cause
            case _:
                return Behaviors.unhandled

    return on_message


def save(
    ctx: ActorContext[TodoListMessage],
    id: str,
    db: DB,
    new_state: State,
    confirm_to: ActorRef[ConsumerController.Confirmed],
) -> None:
    def adapt(result: Try[Done]) -> TodoListMessage:
        match result:
            case Success():
                return SaveSuccess(confirm_to)
            case Failure(cause):
                return DBError(cause)

    ctx.pipe_to_self(db.save(id, new_state), adapt)


# the producer


@dataclass(frozen=True)
class Accepted:
    pass


@dataclass(frozen=True)
class Rejected:
    pass


@dataclass(frozen=True)
class MaybeAccepted:
    pass


type Response = Accepted | Rejected | MaybeAccepted


@dataclass(frozen=True)
class UpdateTodo:
    list_id: str
    item: str
    completed: bool
    reply_to: ActorRef[Response]


@dataclass(frozen=True)
class WrappedRequestNext:
    request_next: ShardingProducerController.RequestNext[TodoCommand]


@dataclass(frozen=True)
class Confirmed:
    original_reply_to: ActorRef[Response]


@dataclass(frozen=True)
class TimedOut:
    original_reply_to: ActorRef[Response]


type TodoServiceCommand = UpdateTodo | WrappedRequestNext | Confirmed | TimedOut

ASK_TIMEOUT = 5.0


def todo_service(
    producer_controller: ActorRef[ShardingProducerController.Command[TodoCommand]],
) -> Behavior[TodoServiceCommand]:
    @Behaviors.setup
    def setup(ctx: ActorContext[TodoServiceCommand]) -> Behavior[TodoServiceCommand]:
        request_next_adapter = ctx.message_adapter(WrappedRequestNext)
        producer_controller.tell(ShardingProducerController.Start(request_next_adapter))

        @Behaviors.receive_message
        def start(msg: TodoServiceCommand) -> Behavior[TodoServiceCommand]:
            match msg:
                case WrappedRequestNext(next):
                    return service_active(ctx, next)
                case UpdateTodo(reply_to=reply_to):
                    # not hooked up with the sharding producer controller yet
                    reply_to.tell(Rejected())
                    return Behaviors.same
                case _:
                    return Behaviors.unhandled

        return start

    return setup


def service_active(
    ctx: ActorContext[TodoServiceCommand],
    request_next: ShardingProducerController.RequestNext[TodoCommand],
) -> Behavior[TodoServiceCommand]:
    @Behaviors.receive_message
    def on_message(msg: TodoServiceCommand) -> Behavior[TodoServiceCommand]:
        match msg:
            case WrappedRequestNext(next):
                return service_active(ctx, next)
            case UpdateTodo(list_id, item, completed, reply_to):
                if request_next.buffered_for_entities_without_demand.get(list_id, 0) >= 100:
                    reply_to.tell(Rejected())
                else:
                    request_msg: TodoCommand = CompleteTask(item) if completed else AddTask(item)

                    def adapt(result: Try[Done]) -> TodoServiceCommand:
                        match result:
                            case Success():
                                return Confirmed(reply_to)
                            case Failure():
                                return TimedOut(reply_to)

                    ctx.ask(
                        request_next.ask_next_to,
                        lambda ask_reply_to: ShardingProducerController.MessageWithConfirmation(
                            list_id, request_msg, ask_reply_to
                        ),
                        adapt,
                        ASK_TIMEOUT,
                    )
                return Behaviors.same
            case Confirmed(original_reply_to):
                original_reply_to.tell(Accepted())
                return Behaviors.same
            case TimedOut(original_reply_to):
                original_reply_to.tell(MaybeAccepted())
                return Behaviors.same

    return on_message


# initialized with sharding, from the guardian

TYPE_KEY = EntityTypeKey[ConsumerController.SequencedMessage[TodoCommand]]("todo")


def init(ctx: ActorContext[Any], db: DB) -> ActorRef[TodoServiceCommand]:
    system = ctx.system

    region = ClusterSharding(system).init(
        Entity(
            TYPE_KEY,
            lambda entity_context: ShardingConsumerController.apply(
                lambda start: todo_list(entity_context.entity_id, db, start)
            ),
        )
    )

    self_address = Cluster(system).self_member.address
    producer_id = f"todo-producer-{self_address.host}:{self_address.port}"

    producer_controller: ActorRef[ShardingProducerController.Command[TodoCommand]] = ctx.spawn(
        ShardingProducerController.apply(producer_id, region), "producerController"
    )

    return ctx.spawn(todo_service(producer_controller), "producer")
