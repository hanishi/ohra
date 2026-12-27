# Appendix A: Apache Pekko names

| Apache Pekko | ohra |
|---|---|
| `Behaviors.receive / receiveMessage / receiveSignal / setup / same / stopped / unhandled / empty / ignore` | same names, snake_case; handlers may be `async def` |
| `ActorRef[-T]` | `ActorRef[T]`, contravariant, enforced by pyright strict |
| `sealed trait` + case classes | `type Cmd = A \| B` + frozen dataclasses + `match` |
| `ask`, `ctx.ask` | `await ask(ref, make, timeout)`, `ctx.ask(ref, make, adapt, timeout)`, or `@ctx.ask(ref, make, timeout=...)` over `adapt` |
| `askWithStatus`, `ctx.askWithStatus` | `await ask_with_status(ref, make, timeout)`, `ctx.ask_with_status(ref, make, adapt, timeout)` |
| `StatusReply.success / error / Ack / fromTry / fromTryKeepException`, `StatusReply.ErrorMessage`, `isSuccess`, `getValue`, `getError` | `StatusReply.success / error / ACK / from_try / from_try_keep_exception`, `StatusReply.ErrorMessage`, `is_success`, `value`, `exception` |
| `ctx.pipeToSelf(future)(Try => T)` | `ctx.pipe_to_self(awaitable, adapt)` with `Success` / `Failure`, or `@ctx.pipe_to_self(awaitable)` over `adapt` |
| `ctx.messageAdapter` | `ctx.message_adapter` |
| `ActorRef.path.uid` | `ActorRef.uid` (`ref.path` is the plain path string) |
| `spawn`, `spawnAnonymous`, `ctx.stop(child)` | same |
| `watch`, `watchWith`, `Terminated`, `ChildFailed`, `DeathPactException` | same; `DeathPactError` |
| `PreRestart`, `PostStop` | same |
| `SupervisorStrategy.resume / restart / stop / restartWithBackoff`, `withLimit`, `withStashCapacity` | same, snake_case |
| `withResetBackoffAfter` | `Backoff.with_reset_after(seconds)` |
| `Behaviors.intercept(() => interceptor)(behavior)`, `BehaviorInterceptor[Outer, Inner]`, `aroundStart / aroundReceive / aroundSignal / isSame`, `PreStartTarget / ReceiveTarget / SignalTarget`, `BehaviorSignalInterceptor` | `Behaviors.intercept(factory)(behavior)`, `BehaviorInterceptor[O, I]`, `async def around_start / around_receive / around_signal`, `is_same`, the same target names (awaited: `await target(ctx, msg)`, `await target.start(ctx)`), `BehaviorSignalInterceptor[I]`; the `ClassTag` is `intercept_message_class` |
| `Behaviors.monitor[T](ref, behavior)`, `behavior.transformMessages[Outer] { case ... }`, `Behaviors.logMessages(behavior)`, `Behaviors.logMessages(logOptions, behavior)`, `LogOptions().withEnabled / withLevel / withLogger` | `Behaviors.monitor(ref, behavior)`, `Behaviors.transform_messages(behavior, matcher)` with a matcher that returns None for unmatched, `Behaviors.log_messages(behavior)`, `Behaviors.log_messages(behavior, opts)`, `LogOptions().with_enabled / with_level / with_logger` with a `logging` level; the `ClassTag` is `message_class` |
| `Behaviors.withMdc(staticMdc)(behavior)`, `Behaviors.withMdc(mdcForMessage)(behavior)`, `Behaviors.withMdc(staticMdc, mdcForMessage)(behavior)` | `Behaviors.with_mdc(static_mdc)(behavior)`, `Behaviors.with_mdc(mdc_for_message=...)(behavior)`, `Behaviors.with_mdc(static_mdc, mdc_for_message)(behavior)`, with an `MdcFilter` on a logging handler |
| `Behaviors.setup(ctx => ...)` | `@Behaviors.setup` on a `def`, or the call form; the same for `receive`, `receive_message` and `receive_signal` |
| (none) | `ctx.timers`, the same scheduler `with_timers` hands out, so one `setup` needs no timer factory layer |
| `Behaviors.withTimers`, `TimerScheduler.startSingleTimer / startTimerWithFixedDelay / cancel / cancelAll / isTimerActive` | same, snake_case |
| `Behaviors.withStash`, `StashBuffer.stash / unstashAll / unstash / foreach / clear / size / isEmpty / isFull`, `StashOverflowException` | same, snake_case; `StashOverflowError` |
| `MailboxSelector.bounded(capacity)` passed to `spawn` | same, plus `overflow="drop_new" \| "drop_old" \| "fail"` |
| (none) | `await ref.offer(msg)`: `tell` that waits for room on a full bounded mailbox |
| `ClusterSharding.init(Entity(key)(create))` | `ctx.spawn(Sharding.init(Entity(key, create)), name)`; single node |
| `sharding.entityRefFor(key, id)` | `Sharding.entity_ref_for(region_ref, id)` |
| `EntityTypeKey`, `EntityContext`, `EntityRef`, `ShardingEnvelope`, `ClusterSharding.Passivate`, `GetShardRegionState` | same; `Passivate` |
| `DurableStateBehavior(persistenceId, emptyState, commandHandler)` | `@Behaviors.persisted(store)` on a state-to-behavior factory, started with `factory.recover(id, empty)` |
| `Effect.persist(state).thenReply(replyTo)(f)`, `Effect.none` | `factory(state).then_reply(ref, msg)` / `.then_run(callback)`; any plain behavior, including `same`, writes nothing |
| durable state stores (JDBC, R2DBC) | `InMemoryStore`, `SqliteStore(path, codec=...)`, `ohra.ext.postgres.PostgresStore(dsn, table=..., codec=...)` |
| `pekko.remote.artery.canonical.hostname / port` | `ActorSystem(..., address=(host, port))`; paths read `ohra://name@host:port/user/...` |
| `ActorRefResolver.resolveActorRef(path)` | `system.resolve(path)`: a local ref, or a `RemoteRef` for another node |
| `pekko.remote.artery.advanced.handshake-timeout`, `handshake-retry-interval`, `inject-handshake-interval`, `stop-quarantined-after-idle`, `remove-quarantined-association-after`, `shutdown-flush-timeout`, `propagate-harmless-quarantine-events`, `system-message-buffer-size`, `system-message-resend-interval`, `give-up-system-message-after` | `ActorSystem(..., remote=RemoteSettings(handshake_timeout=..., ...))`, in seconds |
| `QuarantinedEvent`, `GracefulShutdownQuarantinedEvent`, `ThisActorSystemQuarantinedEvent` | the same names, on `system.event_stream` |
| `ArteryTransport.quarantine(address, uid, reason, harmless)` | `system.remoting.quarantine(address, uid, reason, harmless=False)` |
| `pekko.remote.use-unsafe-remote-features-outside-cluster` | `RemoteSettings(use_unsafe_remote_features_outside_cluster=True)` |
| `pekko.remote.watch-failure-detector.heartbeat-interval`, `threshold`, `max-sample-size`, `min-std-deviation`, `acceptable-heartbeat-pause`, `unreachable-nodes-reaper-interval`, `expected-response-after` | `RemoteSettings(watch_failure_detector=WatchFailureDetectorSettings(heartbeat_interval=..., ...))`, in seconds |
| `RemoteWatcher`, `WatchRemote`, `UnwatchRemote`, `ArteryHeartbeat`, `ArteryHeartbeatRsp` | the same names in `ohra.remote.remote_watcher`, internal; the actor is `remote_watcher(...)` at `/system/remote-watcher` |
| `AddressTerminatedTopic` | `system.address_terminated_topic`, internal |
| `ClusterRemoteWatcher` | `ClusterRemoteWatcher` in `ohra.cluster.remote_watcher`, internal; the actor is `cluster_remote_watcher(...)` at `/system/remote-watcher` on every cluster node |
| `ClusterEvent.MemberTombstonesChanged` | `MemberTombstonesChanged` in `ohra.cluster.core`, internal |
| `pekko.cluster.quarantine-removed-node-after` | `ClusterSettings.quarantine_removed_node_after`, in seconds |
| serialization bindings and manifests | `@remotable` on a frozen dataclass; self-describing JSON with `$type` and `$ref` |
| `OversizedPayloadException` | `OversizedPayloadError`, a `SerializationError` raised at `tell` for a message over the 16 MiB frame |
| `pekko.cluster.seed-nodes` and the other `pekko.cluster.*` settings | `ActorSystem(..., cluster=ClusterSettings(seed_nodes=(Address(name, host, port), ...), ...))`; the failure detector settings are `ClusterSettings` fields in seconds |
| `pekko.cluster.roles`, `pekko.cluster.role.<name>.min-nr-of-members` | `ClusterSettings(roles=frozenset({...}), min_nr_of_members_of_role={...})` |
| `Cluster(system).selfRoles`, `Member.roles`, `hasRole`, `dataCenter` | `self_roles`, `roles`, `has_role`, `data_center` |
| `Cluster(system).manager ! Join(addr)` / `JoinSeedNodes` / `Leave` / `Down` | `Cluster(system).manager.tell(Join(addr))`, same names |
| `Cluster(system).subscriptions ! Subscribe(ref, classOf[MemberEvent])`, `Unsubscribe`, `GetCurrentState` | `Cluster(system).subscriptions.tell(Subscribe(ref, MemberEvent))`; initial state always arrives as events |
| `Cluster(system).selfMember / state / selfUniqueAddress / isTerminated` | `self_member`, `state`, `self_unique_address`, `is_terminated` |
| `MemberEvent`, `ReachabilityEvent`, `LeaderChanged`, `RoleLeaderChanged`, `SelfUp`, `SelfRemoved`, `CurrentClusterState` | same; `MemberRemoved(member, previous_status)`; `CurrentClusterState.roleLeaderMap / roleLeader / allRoles` are `role_leader_map`, `role_leader`, `all_roles` |
| `MemberStatus.Joining / WeaklyUp / Up / Leaving / Exiting / Down / Removed` | `member.status` is the string `"joining"`, `"weakly_up"`, ... |
| `MemberStatus.PreparingForShutdown / ReadyForShutdown` | `"preparing_for_shutdown"`, `"ready_for_shutdown"` |
| `MemberPreparingForShutdown`, `MemberReadyForShutdown` | same names |
| `Cluster(system).prepareForFullClusterShutdown()` / typed `PrepareForFullClusterShutdown` | `prepare_for_full_cluster_shutdown()` / `manager.tell(PrepareForFullClusterShutdown())` |
| `Receptionist(system).ref ! Register(key, ref)`, `Deregister`, `Find(key, replyTo)` | `Receptionist(system).ref.tell(Register(key, ref))`, same names; `Registered` / `Deregistered` replies when `reply_to` is given |
| `ServiceKey[T]("id")` | `ServiceKey[T]("id")` |
| `ClusterReceptionist`, `LocalReceptionist` | `/system/clusterReceptionist` on a cluster node and `/system/localReceptionist` on any other system; `Receptionist(system).ref` reaches the one that runs |
| `ClusterReceptionistSettings`, `pekko.cluster.typed.receptionist.*` | `ClusterReceptionistSettings(write_consistency, pruning_interval, prune_removed_older_than, distributed_key_count, replicator_settings)`, passed as `ClusterSettings(receptionist=...)` |
| `ClusterEvent.ClusterShuttingDown` | `ClusterShuttingDown`, in `ohra` and `ohra.cluster` |
| `ClusterReceptionist.Entry(ref, systemUid)` | `Entry(ref, system_uid, created_timestamp)` in `ohra.cluster.receptionist.registry` |
| `Receptionist.Subscribe(key, subscriber)` | `ohra.receptionist.Subscribe(key, subscriber)`; the top-level `Subscribe` is the cluster's |
| `Listing.serviceInstances(key)` / `allServiceInstances(key)` / `servicesWereAddedOrRemoved` | `listing.service_instances` / `all_service_instances` / `services_were_added_or_removed`, fields of `Listing[T]` |
| `Topic[T]("name")` (`pekko.actor.typed.pubsub`) | `Topic.apply("name")`, its `T` taken from the annotation: `topic: ActorRef[Topic.Command[T]] = ctx.spawn(Topic.apply("name"), ...)`; `Topic` is in `ohra` and `ohra.pubsub` |
| `Topic.Publish(message)`, `Topic.Subscribe(subscriber)`, `Topic.Unsubscribe(subscriber)`, `Topic.GetTopicStats(replyTo)` | same names, `reply_to` |
| `Topic.TopicStats.localSubscriberCount` / `topicInstanceCount` | `local_subscriber_count` / `topic_instance_count` |
| `Topic.create(messageClass, topicName)` | `Topic.create(message_class, topic_name)`, its `T` taken from the class |
| `pekko.actor.typed.delivery` | `ohra.delivery`; its names are in `ohra` too |
| `ProducerController[A](producerId, durableQueueBehavior, settings)` | `ProducerController.apply(producer_id, durable_queue_behavior=None, settings=None)`, its `A` taken from the annotation; Pekko's `None` queue is `None` |
| `ProducerController.Command[A]`, `ConsumerController.Command[A]`, `DurableProducerQueue.Command[A]` | same names, as type aliases of unions of the same messages as Pekko's |
| `ProducerController.Start(producer)`, `RequestNext(producerId, currentSeqNr, confirmedSeqNr, sendNextTo, askNextTo)`, `MessageWithConfirmation(message, replyTo)`, `RegisterConsumer(consumerController)` | same names, nested in `ProducerController`: `RequestNext(producer_id, current_seq_nr, confirmed_seq_nr, send_next_to, ask_next_to)`, `MessageWithConfirmation(message, reply_to)`, `RegisterConsumer(consumer_controller)` |
| `ProducerController.Settings`, `pekko.reliable-delivery.producer-controller.durable-queue.request-timeout / retry-attempts / resend-first-interval`, `withDurableQueueRequestTimeout / withDurableQueueRetryAttempts / withDurableQueueResendFirstInterval` | `ProducerController.Settings(durable_queue_request_timeout=3.0, durable_queue_retry_attempts=10, durable_queue_resend_first_interval=1.0)`, a frozen dataclass in seconds, passed to `apply`; `dataclasses.replace` for the `with` methods |
| `ConsumerController[A]()`, `ConsumerController[A](serviceKey)`, `ConsumerController[A](settings)`, `ConsumerController[A](serviceKey, settings)` | `ConsumerController.apply(service_key=None, settings=None)`, its `A` taken from the annotation |
| `ConsumerController.Start(deliverTo)`, `Delivery(message, confirmTo, producerId, seqNr)`, `RegisterToProducerController(producerController)`, `DeliverThenStop()`, `SequencedMessage(producerId, seqNr, message, first, ack)(producerController)` | same names, nested in `ConsumerController`: `Start(deliver_to)`, `Delivery(message, confirm_to, producer_id, seq_nr)`, `RegisterToProducerController(producer_controller)`, `DeliverThenStop()`, `SequencedMessage(producer_id, seq_nr, message, first, ack, producer_controller)` |
| `ConsumerController.Confirmed` | `ConsumerController.CONFIRMED`, the value of the class `ConsumerController.Confirmed` |
| `ConsumerController.Settings`, `pekko.reliable-delivery.consumer-controller.flow-control-window / resend-interval-min / resend-interval-max / only-flow-control` | `ConsumerController.Settings(flow_control_window=50, resend_interval_min=2.0, resend_interval_max=30.0, only_flow_control=False)`, a frozen dataclass in seconds, passed to `apply` |
| `DurableProducerQueue.LoadState(replyTo)`, `StoreMessageSent(sent, replyTo)`, `StoreMessageSentAck(storedSeqNr)`, `StoreMessageConfirmed(seqNr, confirmationQualifier, timestampMillis)` | same names, nested in `DurableProducerQueue`: `LoadState(reply_to)`, `StoreMessageSent(sent, reply_to)`, `StoreMessageSentAck(stored_seq_nr)`, `StoreMessageConfirmed(seq_nr, confirmation_qualifier, timestamp_millis)` |
| `DurableProducerQueue.State(currentSeqNr, highestConfirmedSeqNr, confirmedSeqNr, unconfirmed)`, `State.empty`, `addMessageSent`, `confirmed`, `cleanup` | `DurableProducerQueue.State(current_seq_nr, highest_confirmed_seq_nr, confirmed_seq_nr, unconfirmed)`, `State.empty()`, `add_message_sent`, `confirmed`, `cleanup` |
| `DurableProducerQueue.MessageSent(seqNr, message, ack, confirmationQualifier, timestampMillis)`, `withConfirmationQualifier`, `withTimestampMillis`, `NoQualifier` | `DurableProducerQueue.MessageSent(seq_nr, message, ack, confirmation_qualifier, timestamp_millis)`, `with_confirmation_qualifier`, `with_timestamp_millis`, `NO_QUALIFIER` |
| `EventSourcedProducerQueue[A](persistenceId)`, `EventSourcedProducerQueue[A](persistenceId, settings)` (`pekko.persistence.typed.delivery`) | `DurableStateProducerQueue.apply(persistence_id, store, settings=None)` in `ohra.delivery`, on durable state; its `A` taken from the store's type |
| `EventSourcedProducerQueue.Settings`, `pekko.reliable-delivery.producer-controller.event-sourced-durable-queue.restart-max-backoff / cleanup-unused-after`, `withRestartMaxBackoff / withCleanupUnusedAfter` | `DurableStateProducerQueue.Settings(restart_max_backoff=10.0, cleanup_unused_after=3600.0)`, a frozen dataclass in seconds, passed to `apply`; `snapshot-every`, `keep-n-snapshots`, `delete-events`, `journal-plugin-id` and `snapshot-plugin-id` have no counterpart |
| `WorkPullingProducerController[A](producerId, workerServiceKey, durableQueueBehavior)`, `WorkPullingProducerController[A](producerId, workerServiceKey, durableQueueBehavior, settings)` | `WorkPullingProducerController.apply(producer_id, worker_service_key, durable_queue_behavior=None, settings=None)`, its `A` taken from the key or the annotation; Pekko's `None` queue is `None` |
| `WorkPullingProducerController.Command[A]` | same name, a type alias of `Start[A] \| GetWorkerStats` |
| `WorkPullingProducerController.Start(producer)`, `RequestNext(sendNextTo, askNextTo)`, `MessageWithConfirmation(message, replyTo)`, `GetWorkerStats(replyTo)`, `WorkerStats(numberOfWorkers)` | same names, nested in `WorkPullingProducerController`: `RequestNext(send_next_to, ask_next_to)`, `MessageWithConfirmation(message, reply_to)`, its reply `Done`, `GetWorkerStats(reply_to)`, `WorkerStats(number_of_workers)` |
| `WorkPullingProducerController.Settings`, `pekko.reliable-delivery.work-pulling.producer-controller.buffer-size / internal-ask-timeout`, `withBufferSize / withInternalAskTimeout / withProducerControllerSettings` | `WorkPullingProducerController.Settings(buffer_size=1000, internal_ask_timeout=60.0, producer_controller_settings=ProducerController.Settings())`, a frozen dataclass in seconds, passed to `apply`; `dataclasses.replace` for the `with` methods |
| `pekko.cluster.sharding.typed.delivery` | `ohra.cluster.sharding.delivery`; its names are in `ohra.cluster.sharding` and `ohra` too |
| `ShardingProducerController[A](producerId, region, durableQueueBehavior)`, `ShardingProducerController[A](producerId, region, durableQueueBehavior, settings)` | `ShardingProducerController.apply(producer_id, region, durable_queue_behavior=None, settings=None)`, its `A` taken from the annotation; Pekko's `None` queue is `None` |
| `ShardingProducerController.Command[A]` | same name, a type alias of `Start[A]` |
| `ShardingProducerController.Start(producer)`, `RequestNext(sendNextTo, askNextTo, entitiesWithDemand, bufferedForEntitiesWithoutDemand)`, `MessageWithConfirmation(entityId, message, replyTo)` | same names, nested in `ShardingProducerController`: `RequestNext(send_next_to, ask_next_to, entities_with_demand, buffered_for_entities_without_demand)`, a `frozenset` and a `Mapping`, `MessageWithConfirmation(entity_id, message, reply_to)`, its reply `Done` |
| `ShardingProducerController.Settings`, `pekko.reliable-delivery.sharding.producer-controller.buffer-size / internal-ask-timeout / cleanup-unused-after / resend-first-unconfirmed-idle-timeout`, `withBufferSize / withInternalAskTimeout / withCleanupUnusedAfter / withResendFirstUnconfirmedIdleTimeout / withProducerControllerSettings` | `ShardingProducerController.Settings(buffer_size=1000, internal_ask_timeout=60.0, cleanup_unused_after=120.0, resend_first_unconfirmed_idle_timeout=10.0, producer_controller_settings=ProducerController.Settings())`, a frozen dataclass in seconds, passed to `apply`; `dataclasses.replace` for the `with` methods |
| `ShardingConsumerController(consumerBehavior)`, `ShardingConsumerController.withSettings(settings)(consumerBehavior)` | `ShardingConsumerController.apply(consumer_behavior, settings=None)` |
| `ShardingConsumerController.Settings`, `pekko.reliable-delivery.sharding.consumer-controller.buffer-size`, `withBufferSize / withConsumerControllerSettings` | `ShardingConsumerController.Settings(buffer_size=1000, consumer_controller_settings=ConsumerController.Settings())`, a frozen dataclass passed to `apply`; `dataclasses.replace` for the `with` methods |
| `chunk-large-messages`, `ChunkedMessage`, `WorkPullingProducerController.create`, `ShardingProducerController.create`, `ShardingConsumerController.create`, `requestNextClass`, `entityTypeKeyClass`, `getEntitiesWithDemand` and `getBufferedForEntitiesWithoutDemand` (Java API) | not ported |
| `ClusterSingleton(system).init(SingletonActor(behavior, "name"))`, `withStopMessage`, `withSettings` | same, `with_stop_message`, `with_settings`; returns the proxy ref |
| `ClusterSingletonSettings` / `ClusterSingletonManagerSettings` (`removal-margin`, `hand-over-retry-interval`, `min-number-of-hand-over-retries`, `singleton-identification-interval`, `buffer-size`, `role`) | `ClusterSingletonSettings` with the same fields in snake_case, seconds; `withRole`/`withNoRole` are `with_role`/`with_no_role`, and `role` is `str | None` |
| `CoordinatedShutdown(system).addTask(phase, name)(task)` | `CoordinatedShutdown(system).add_task(phase, name, task)`; `add_actor_termination_task`, `run(reason)`, `shutdown_reason`, `timeout(phase)`, `total_timeout` |
| `pekko.coordinated-shutdown.phases.<p>.timeout`, `default-phase-timeout` | `ActorSystem(..., shutdown=CoordinatedShutdownSettings(phase_timeouts={...}, default_phase_timeout=5.0))` |
| `run-by-actor-system-terminate`, `run-by-jvm-shutdown-hook` | `CoordinatedShutdownSettings(run_by_actor_system_terminate=True, run_on_signals=(signal.SIGTERM, ...))` |
| `ActorSystemTerminateReason`, `JvmExitReason`, `ClusterLeavingReason`, `ClusterDowningReason` | the same, as frozen dataclasses; subclass `Reason` for your own |
| `PekkoManagement(system).start()` / `routes` | `await Management(system).start() -> uri`; routes are built in: health checks, `/cluster/*`, `/bootstrap/seed-nodes` |
| `pekko.management.http.hostname / port / bind-hostname / bind-port / base-path` | `ActorSystem(..., management=ManagementSettings(hostname, port, bind_hostname, bind_port, base_path))` |
| `pekko.management.health-checks.{startup,readiness,liveness}-checks` | `Management(system).health.add_{startup,readiness,liveness}_check(name, check)`; `HealthCheckSettings` for the paths, timeout and `ready_states` |
| `ClusterBootstrap(system).start()` and `pekko.management.cluster.bootstrap.*` | started by `Management.start()` when `ManagementSettings.bootstrap` is set; `ClusterBootstrapSettings` fields in snake_case, seconds |
| `pekko.discovery.kubernetes-api.*` | `KubernetesApiServiceDiscovery(KubernetesApiSettings(...))` |
| `ServiceDiscovery.lookup(Lookup(name), timeout)` | `await discovery.lookup(Lookup(name, port_name), resolve_timeout) -> Resolved(service_name, addresses)` |
| `pekko.cluster.downing-provider-class = "...SplitBrainResolverProvider"` | `ClusterSettings(downing=SplitBrainResolverSettings(...))` |
| `split-brain-resolver.active-strategy`, `stable-after`, `down-all-when-unstable` | `SplitBrainResolverSettings(strategy, stable_after, down_all_when_unstable)` |
| `static-quorum.quorum-size`, `keep-oldest.down-if-alone` | `StaticQuorum(quorum_size)`, `KeepOldest(down_if_alone)`; `KeepMajority()`, `DownAll()` |
| `keep-majority.role`, `static-quorum.role`, `keep-oldest.role` | the strategies' `role`: `KeepMajority(role=...)`, `StaticQuorum(n, role=...)`, `KeepOldest(role=...)` |
| `pekko.cluster.down-removal-margin` | `ClusterSettings.down_removal_margin` |
| `ClusterSharding(system).init(Entity(key, create))`, `entityRefFor(key, id)` | same, `entity_ref_for(key, id)`; the region ref is returned, as Pekko Typed |
| `HashCodeMessageExtractor(numberOfShards)` | `ClusterShardingSettings(number_of_shards=...)`; the shard id is `crc32(entity_id) % number_of_shards` |
| `ClusterShardingSettings` tuning parameters (`retry-interval`, `rebalance-interval`, `handoff-timeout`, `shard-start-timeout`, `buffer-size`, `rebalance-absolute-limit`, `rebalance-relative-limit`, `coordinator-singleton`) | `ClusterShardingSettings` fields in snake_case, seconds; `coordinator_singleton_settings` is a `ClusterSingletonSettings` |
| `DDataShardCoordinator` | the coordinator `ClusterSharding(system).init` runs, with its state in an `LWWRegister` on sharding's Replicator |
| `pekko.cluster.sharding.coordinator-state.read-majority-plus`, `write-majority-plus` | `ClusterShardingSettings.coordinator_state_read_majority_plus`, `coordinator_state_write_majority_plus`: an `int` or `"all"` |
| `pekko.cluster.sharding.waiting-for-state-timeout`, `updating-state-timeout` | `ClusterShardingSettings.waiting_for_state_timeout`, `updating_state_timeout`, in seconds |
| `pekko.cluster.sharding.distributed-data` | `ClusterShardingSettings.distributed_data`, a `ReplicatorSettings`; `None` takes the cluster's with `prefer_oldest=True` and `max_delta_elements=5` |
| `pekko.cluster.sharding.distributed-data.majority-min-cap` | `ClusterShardingSettings.majority_min_cap` |
| `ClusterShardingSettings.PassivationStrategySettings`, with `withIdleEntityPassivation`, `withActiveEntityLimit`, `withReplacementPolicy`, `withLeastRecentlyUsedReplacement`, `withMostRecentlyUsedReplacement`, `withLeastFrequentlyUsedReplacement`, `withAdmission` | `PassivationStrategySettings`, with the same builders in snake_case |
| `PassivationStrategySettings.IdleSettings`, `LeastRecentlyUsedSettings` (`withSegmented`, `SegmentedSettings.withLevels / withProportions`), `MostRecentlyUsedSettings`, `LeastFrequentlyUsedSettings` (`withDynamicAging`) | the same nested names on `PassivationStrategySettings`, with snake_case builders |
| `PassivationStrategySettings.AdmissionSettings` (`withFilter`, `withWindow`), `FrequencySketchSettings`, `HillClimbingSettings`, `WindowSettings` (`withInitialProportion`, `withMinimumProportion`, `withMaximumProportion`, `withOptimizer`, `withPolicy`) | the same nested names on `PassivationStrategySettings.AdmissionSettings`, with snake_case builders |
| `ClusterShardingSettings.withPassivationStrategy(settings)`, `withNoPassivationStrategy` | `ClusterShardingSettings.with_passivation_strategy(settings)`, `with_no_passivation_strategy()` |
| `pekko.cluster.sharding.passivation.strategy = default-idle-strategy / default-strategy / none` | `PassivationStrategySettings.default_idle_strategy / default_strategy / disabled` |
| `Shard` (internal), `Shard.EntityState` and its states, `Shard.Entities` | `shard_behavior` in `shard.py` (internal); the states and `Entities` in `entities.py` |
| `util.MessageBufferMap` | `ohra.util.message_buffer.MessageBufferMap` |
| `ShardRegion.HandOffStopper`, `ShardInitialized`, `ShardsUpdated` | internal, in `shard.py`: `hand_off_stopper`, `ShardInitialized`, `ShardsUpdated` |
| `ShardRegion.SetActiveEntityLimit` | `SetActiveEntityLimit` |
| `ClusterShardingHealthCheck`, `ClusterShardingHealthCheckSettings(names, timeout, disableAfter)`, `pekko.cluster.sharding.healthcheck.names / timeout / disabled-after` | `ClusterShardingHealthCheck(system, settings)`, `ClusterShardingHealthCheckSettings(names=frozenset(), timeout=5.0, disabled_after=10.0)`, seconds; added with `Management(system).health.add_readiness_check(name, check)` |
| `ShardRegion.GetShardRegionStatus`, `ShardRegionStatus(typeName, registeredWithCoordinator)` (internal) | internal, in `shard.py`: `GetShardRegionStatus(reply_to)`, `ShardRegionStatus(type_name, registered_with_coordinator)` |
| `ShardRegion.GetShardRegionStats`, `ShardRegionStats` | `GetShardRegionStats(reply_to)`, `ShardRegionStats(stats, failed)` |
| `ShardRegion.GetClusterShardingStats(timeout)`, `ClusterShardingStats`; typed `GetClusterShardingStats(entityTypeKey, timeout, replyTo)` | `GetClusterShardingStats(timeout, reply_to)`, `ClusterShardingStats`; `region.tell(GetClusterShardingStats(timeout, reply_to))` |
| `Shard.GetShardStats`, `ShardStats` | internal, in `shard.py`: `GetShardStats(reply_to)`, `ShardStats(shard_id, entity_count)` |
| `pekko.cluster.sharding.use-lease`, `lease-retry-interval`; `ClusterShardingSettings.withLeaseSettings` | `ClusterShardingSettings.lease_settings`, a `LeaseUsageSettings`; `with_lease_settings(...)` |
| `verbose-debug-logging`, `fail-on-invalid-entity-state-transition`, `entity-restart-backoff`, `shard-failure-backoff` | `ClusterShardingSettings.verbose_debug_logging`, `fail_on_invalid_entity_state_transition`, `entity_restart_backoff`, `shard_failure_backoff` |
| `pekko.cluster.sharding.role`, `ClusterShardingSettings.withRole`, `coordinator-singleton-role-override`; typed `Entity.withRole` | `ClusterShardingSettings.role`, `with_role(...)` (`""` or `None` means none), `coordinator_singleton_override_role`; `Entity.with_role(...)`, which wins over the settings' role |
| `ClusterSharding.startProxy(typeName, role, ...)`, `ShardCoordinator.Internal.RegisterProxy` | `ClusterSharding(system).init(...)` on a member without the role starts the proxy; `ohra.cluster.sharding.coordinator.RegisterProxy` |
| `pekko.cluster.sharding.remember-entities`, `ClusterShardingSettings.withRememberEntities` | `ClusterShardingSettings.remember_entities`, `with_remember_entities(...)` |
| `pekko.cluster.sharding.remember-entities-store = ddata` | `ClusterShardingSettings.remember_entities_store`, which is only `"ddata"` |
| `entity-recovery-strategy`, `entity-recovery-constant-rate-strategy.frequency`, `number-of-entities` | `ClusterShardingSettings.entity_recovery_strategy` (`"all"` or `"constant"`), `entity_recovery_constant_rate_frequency`, `entity_recovery_constant_rate_number_of_entities` |
| `ShardRegion.StartEntity(entityId)`; typed `ClusterSharding.StartEntity(entityId)` | `StartEntity(entity_id)`, sent to the region; `ShardRegion.StartEntityAck` is internal |
| `ShardCoordinator.Internal.StopShards(shards)`, acked with `ShardStopped(shard)` to the sender | `StopShards(shards, reply_to)`, sent to the region, acked with `ShardStopped(shard)` to `reply_to` |
| typed `ShardingMessageExtractor`, `HashCodeMessageExtractor`, `HashCodeNoEnvelopeMessageExtractor`, `ShardingMessageExtractor.noEnvelope(numberOfShards, stopMessage)(extractEntityId)`; `Entity.withMessageExtractor`, `Entity[M, E]` | the same names; `ShardingMessageExtractor.no_envelope(number_of_shards, stop_message, extract_entity_id)`; `Entity.with_message_extractor`, which returns `ExtractedEntity[M, E]` |
| `ShardedDaemonProcess(system).init(name, numberOfInstances, behaviorFactory, settings, stopMessage)` | `ShardedDaemonProcess(system).init(name, number_of_instances, behavior_factory, settings=None, stop_message=None)`; returns `None` |
| `ShardedDaemonProcessSettings` (`keep-alive-interval`, `keep-alive-from-number-of-nodes`, `keep-alive-throttle-interval`, `sharding`), `withKeepAliveInterval`, `withShardingSettings`, `withRole`, `withKeepAliveFromNumberOfNodes`, `withKeepAliveThrottleInterval` | `ShardedDaemonProcessSettings` fields in snake_case, seconds; `with_keep_alive_interval`, `with_sharding_settings`, `with_role`, `with_keep_alive_from_number_of_nodes`, `with_keep_alive_throttle_interval` |
| `ShardedDaemonProcessContext` (`processNumber`, `totalProcesses`, `name`, `revision`) | `ShardedDaemonProcessContext(process_number, total_processes, name, revision)` |
| `ShardedDaemonProcess(system).initWithContext(name, initialNumberOfInstances, behaviorFactory, settings, stopMessage)`, returning `ActorRef[ShardedDaemonProcessCommand]` | `ShardedDaemonProcess(system).init_with_context(name, initial_number_of_instances, behavior_factory, settings=None, stop_message=None)`, returning `ActorRef[ShardedDaemonProcessCommand]` |
| `ShardedDaemonProcessCommand`, `ChangeNumberOfProcesses(newNumberOfProcesses, replyTo)`, `GetNumberOfProcesses(replyTo)` | `ShardedDaemonProcessCommand`, `ChangeNumberOfProcesses(new_number_of_processes, reply_to)`, `GetNumberOfProcesses(reply_to)` |
| `NumberOfProcesses` (`numberOfProcesses`, `started`, `rescaleInProgress`, `revision`) | `NumberOfProcesses(number_of_processes, started, rescale_in_progress, revision)`; `started` is epoch seconds |
| `RememberEntityStarterManager`, `RememberEntityStarter` (internal) | internal, in `remember_entity_starter.py`: `remember_entity_starter_manager`, `remember_entity_starter` |
| `DistributedData(system).replicator`, `selfUniqueAddress`, `isTerminated` | `DistributedData(system).replicator`, `self_unique_address`, `is_terminated`; raises `RuntimeError` on a system without `cluster=` |
| `DistributedData.withReplicatorMessageAdapter[Command, A](factory)` | `DistributedData.with_replicator_message_adapter(factory, unexpected_ask_timeout=20.0)` |
| `ReplicatorMessageAdapter.askUpdate / askGet / askDelete / askReplicaCount / subscribe / unsubscribe` | `ReplicatorMessageAdapter[M, A].ask_update / ask_get / ask_delete / ask_replica_count / subscribe / unsubscribe` |
| `Replicator.Update(key, initial, writeConsistency, replyTo)(modify)`, `Get(key, consistency, replyTo)`, `Delete(key, consistency, replyTo)`, `Subscribe(key, subscriber)`, `Unsubscribe`, `GetReplicaCount(replyTo)`, `FlushChanges` | `Replicator.Update(key, initial, write_consistency, reply_to, modify)`, `Replicator.Get`, `Delete`, `Subscribe`, `Unsubscribe`, `GetReplicaCount(reply_to)`, `FlushChanges()` |
| `GetSuccess`, `NotFound`, `GetFailure`, `GetDataDeleted`, `UpdateSuccess`, `UpdateTimeout`, `UpdateDataDeleted`, `ModifyFailure`, `StoreFailure`, `DeleteSuccess`, `DeleteFailure`, `DataDeleted`, `Changed`, `Deleted`, `Expired`, `ReplicaCount` | the same, nested in `Replicator`; `ModifyFailure(key, error_message, cause)`; `GetSuccess` and `Changed` have `get(key)` |
| `ReadLocal`, `ReadFrom(n, timeout)`, `ReadMajority(timeout, minCap)`, `ReadMajorityPlus(timeout, additional, minCap)`, `ReadAll(timeout)`, and the `Write` levels | `Replicator.ReadLocal()`, `ReadFrom(n, timeout)`, `ReadMajority(timeout, min_cap=0)`, `ReadMajorityPlus(timeout, additional, min_cap=0)`, `ReadAll(timeout)`, and the same for `Write`; frozen dataclasses, timeouts in seconds |
| classic `Replicator.GetKeyIds`, `GetKeyIdsResult(keyIds)` (internal API) | `Replicator.GetKeyIds(reply_to)`, `GetKeyIdsResult(key_ids)`, a `frozenset[str]`; internal, for tests |
| `ReplicatorSettings`, `pekko.cluster.distributed-data.*` | `ClusterSettings(distributed_data=ReplicatorSettings(name, roles, gossip_interval, notify_subscribers_interval, max_delta_elements, delta_crdt_enabled, max_delta_size, log_data_size_exceeding, prefer_oldest, expire_keys_after_inactivity, pruning_interval, max_pruning_dissemination, pruning_marker_time_to_live, durable_keys, durable_pruning_marker_time_to_live, durable_store))`, in seconds; `ReplicatorSettings.name_for(system, prefix)`; `withRole`, `withRoles`, `role` are `with_role`, `with_roles`, `role` |
| `DeltaPropagationSelector` | `DeltaPropagationSelector(gossip_interval_divisor=, all_nodes=, max_delta_size=, create_delta_propagation=)`, its abstract members as keyword parameters |
| `Delta(dataEnvelope, fromSeqNr, toSeqNr)`, `DeltaPropagation(_fromNode, reply, deltas)`, `DeltaNack` | `Delta(envelope, from_seq_nr, to_seq_nr)`, `DeltaPropagation(from_node, reply, deltas, reply_to)`, `DeltaNack()` |
| `NoDeltaPlaceholder` | `NO_DELTA_PLACEHOLDER` |
| `Replicator.Internal.TestFullStateGossip(enabled)` | `Replicator.TestFullStateGossip(enabled)`, internal, for tests |
| `pekko.cluster.distributed-data.delta-crdt.enabled` | `ReplicatorSettings.delta_crdt_enabled` |
| `pekko.cluster.distributed-data.delta-crdt.max-delta-size` | `ReplicatorSettings.max_delta_size` |
| `pekko.cluster.distributed-data.pruning-interval` (`off` to disable) | `ReplicatorSettings.pruning_interval`, in seconds; `0` or less turns pruning off |
| `pekko.cluster.distributed-data.max-pruning-dissemination` | `ReplicatorSettings.max_pruning_dissemination`, in seconds |
| `pekko.cluster.distributed-data.pruning-marker-time-to-live` | `ReplicatorSettings.pruning_marker_time_to_live`, in seconds |
| `DurableStore` (`Store`, `StoreReply`, `LoadAll`, `LoadData`, `LoadAllCompleted`, `LoadFailed`, `Expire`) | `DurableStore.Store`, `StoreReply`, `LoadAll(reply_to)`, `LoadData`, `LoadAllCompleted`, `LoadFailed`, `Expire`; `Command` is the type of what a store receives |
| `DurableDataEnvelope` | `DurableDataEnvelope(data_envelope)`, with `data` |
| `LmdbDurableStore` | `sqlite_durable_store(dir="ddata", write_behind_interval=0.0)` |
| `pekko.cluster.distributed-data.durable.keys` | `ReplicatorSettings.durable_keys`, a `frozenset[str]` |
| `pekko.cluster.distributed-data.durable.pruning-marker-time-to-live` | `ReplicatorSettings.durable_pruning_marker_time_to_live`, in seconds |
| `durable.store-actor-class`, `ReplicatorSettings.withDurableStoreProps` | `ReplicatorSettings.durable_store`, a function that returns the store's behavior |
| `durable.lmdb.dir`, `durable.lmdb.write-behind-interval` | the `dir` and `write_behind_interval` parameters of `sqlite_durable_store`; `0` or less is `off` |
| `Routers.pool(n)(behavior)`, `withRoundRobinRouting / withRandomRouting / withConsistentHashingRouting` | `Routers.pool(n, behavior)`, same methods in snake_case |
| `system.scheduler.scheduleOnce / scheduleWithFixedDelay / scheduleAtFixedRate`, `Cancellable` | `system.scheduler.schedule_once / schedule_with_fixed_delay / schedule_at_fixed_rate`, `Cancellable`; delays in seconds; `ActorSystem(..., scheduler=...)` in place of `pekko.scheduler.implementation` |
| `system.eventStream ! EventStream.Subscribe[E](ref)`, `Unsubscribe(ref)`, `Publish(event)` | `system.event_stream.tell(EventStream.Subscribe(E, ref))`, `EventStream.Unsubscribe(ref)`, `EventStream.Publish(event)`; the class is passed, since Python has no class tag |
| `DeadLetter`, `UnhandledMessage`, `Dropped`, `AllDeadLetters` | same, without `sender`: `DeadLetter(message, recipient)`, `UnhandledMessage(message, recipient)`, `Dropped(message, reason, recipient)` |
| `Source[+Out, +Mat]`, `Flow[-In, +Out, +Mat]`, `Sink[-In, +Mat]`, `RunnableGraph[+Mat]` | `ohra.stream.Source`, `Flow`, `Sink`, `RunnableGraph`, with the same variance |
| `NotUsed`, `Done` | `NotUsed`, `Done`; the values are `NOT_USED`, `DONE` |
| `Keep.left / right / both / none` | same |
| `via / viaMat / to / toMat / run / runWith / mapMaterializedValue` | `via / via_mat / to / to_mat / run(system) / run_with(sink, system) / map_materialized_value` |
| implicit `Materializer`, `SystemMaterializer` | the system passed to `run`; `Materializer(system)` |
| `Flow[Int]` | `Flow.of(int)` |
| `Source.single / apply(iterable) / fromIterator / future / repeat / empty / failed / tick` | `Source.single / from_iterable / from_async_iterable / future / repeat / empty / failed / tick` |
| `Sink.seq / foreach / fold / reduce / head / headOption / last / lastOption / ignore / cancelled` | `Sink.seq / foreach / fold / reduce / head / head_option / last / last_option / ignore / cancelled` |
| `runForeach / runFold / runReduce` | `run_foreach / run_fold / run_reduce`, each taking the system last |
| `map / mapAsync / mapAsyncUnordered / filter / filterNot / collect / mapConcat` | `map / map_async / map_async_unordered / filter / filter_not / collect / map_concat`; `collect` takes a function that returns `None` to skip |
| `take / takeWhile / drop / dropWhile / grouped / groupedWithin / throttle / scan / fold` | `take / take_while / drop / drop_while / grouped / grouped_within / throttle / scan / fold`; `throttle(elements, per, maximum_burst)` |
| `recover / recoverWithRetries / watchTermination` | `recover / recover_with_retries / watch_termination`; `recover` takes a function that returns `None` to rethrow |
| `merge / zip / zipWith / concatLazy` | `merge / zip / zip_with / concat` |
| `KillSwitches.single`, `UniqueKillSwitch.shutdown / abort` | `KillSwitches.single()`, `UniqueKillSwitch.shutdown() / abort(exc)` |
| `Source.queue(bufferSize, overflowStrategy)`, `SourceQueueWithComplete.offer / complete / fail / watchCompletion` | `Source.queue(buffer_size, overflow_strategy)`, `SourceQueue.offer / complete / fail / watch_completion`; `offer` is awaited |
| `QueueOfferResult.Enqueued / Dropped / QueueClosed / Failure(cause)` | the same, as attributes of `QueueOfferResult` |
| `Sink.queue()`, `SinkQueueWithCancel.pull / cancel` | `Sink.queue()`, `SinkQueue.pull / cancel`; `pull` returns `None` at the end, and `SinkQueue` is an async iterator |
| `AbruptStageTerminationException`, `WatchedActorTerminatedException` | `AbruptStageTerminationError`, `WatchedActorTerminatedError` |
| `ActorSource.actorRef[T](completionMatcher, failureMatcher, bufferSize, overflowStrategy)` | `ActorSource.actor_ref(completion_matcher, failure_matcher, buffer_size, overflow_strategy)`: a `Source[T, ActorRef[T]]` |
| `ActorSink.actorRef(ref, onCompleteMessage, onFailureMessage)`, `ActorSink.actorRefWithBackpressure(ref, messageAdapter, onInitMessage, ackMessage, onCompleteMessage, onFailureMessage)` | `ActorSink.actor_ref(ref, on_complete_message, on_failure_message)`, `ActorSink.actor_ref_with_backpressure(ref, message_adapter, on_init_message, ack_message, on_complete_message, on_failure_message)` |
| `ActorFlow.ask(parallelism)(ref)(makeMessage)` with an implicit timeout | `ActorFlow.ask(ref, make_message, timeout, parallelism=2)` |
| `PubSub.source[T](topicActor, bufferSize, overflowStrategy)`, `PubSub.sink[T](topicActor)` | `PubSub.source(topic_actor, buffer_size, overflow_strategy)`: a `Source[T, NotUsed]`; `PubSub.sink(topic_actor)`: a `Sink[T, NotUsed]`; `PubSub` is in `ohra` and `ohra.stream` |
| `OverflowStrategy.dropHead / dropTail / dropBuffer / fail / backpressure`, `BufferOverflowException` | `OverflowStrategy.drop_head / drop_tail / drop_buffer / fail / backpressure`, `BufferOverflowError` |
| `createDeadLetterProbe`, `createUnhandledMessageProbe`, `createDroppedMessageProbe` | `create_dead_letter_probe()`, `create_unhandled_message_probe()`, `create_dropped_message_probe()` |
| `ActorTestKit()`, `spawn`, `stop`, `createTestProbe`, `shutdownTestKit` | `async with ActorTestKit() as testkit:`, `spawn`, `await stop`, `create_test_probe`; the shutdown is the end of the block; from `ohra.testkit` |
| `TestProbe.expectMessage / expectNoMessage / expectMessageType / receiveMessage / receiveMessages / fishForMessage / expectTerminated / awaitAssert / within / remaining / remainingOrDefault / remainingOr / stop` | same, snake_case, every wait awaited; `within` is `async with probe.within(max, min=0)` |
| `FishingOutcomes.complete / continue / continueAndIgnore / fail` | `FishingOutcomes.complete() / continue_() / continue_and_ignore() / fail(message)` |
| `TestKitSettings`, `pekko.actor.testkit.typed.*` | `TestKitSettings(timefactor=..., single_expect_default=..., ...)`, in seconds |
| `ManualTime(system)`, `ManualTime.config`, `timePasses`, `expectNoMessageFor` | `ManualTime(system)`, `ActorTestKit(manual_time=True)` or `@pytest.mark.manual_time`, `await time_passes`, `await expect_no_message_for` |
| `ScalaTestWithActorTestKit` | the pytest plugin `ohra.testkit.pytest_plugin`: the `testkit` and `manual_time` fixtures |
| `object Config extends MultiNodeConfig`, `role`, `commonConfig`, `nodeConfig`, `testTransport(on = true)` | `config = MultiNodeConfig()`, `role(name)` returning a `RoleName`, `common_config(**kwargs)`, `node_config(*roles, **kwargs)` with `ActorSystem` keyword arguments, `test_transport(on=True)`; from `ohra.testkit` |
| `class Spec extends MultiNodeSpec(Config)`, one `SpecMultiJvmNodeN` class per role | one `@multi_node_spec(config)` `async def test_x(spec: MultiNodeSpec)`, run once per role in one process |
| `myself`, `roles`, `system`, `node(role)`, `isNode`, `runOn`, `enterBarrier`, `initialParticipants` | `spec.myself`, `spec.roles`, `spec.system`, `spec.node(role)` (a path string), `spec.is_node(*roles)`, `await spec.run_on(*roles, thunk=f)`, `await spec.enter_barrier(*names, max=None)`, `spec.initial_participants` (always the number of roles) |
| `testConductor.throttle / blackhole / passThrough / disconnect / abort / exit / shutdown / getNodes / removeNode` | `spec.test_conductor.throttle(node, target, direction, rate_mbit) / blackhole / pass_through / disconnect / abort / exit(node, exit_value) / shutdown(node, abort=False) / get_nodes() / remove_node`, each awaited; `get_nodes()` is a tuple in role order |
| `Direction.Send / Receive / Both` | `Direction.SEND / RECEIVE / BOTH`, from `ohra.testkit` or `ohra.remote` |
| `BarrierCoordinator.BarrierTimeout / FailedBarrier / DuplicateNode / WrongBarrier / ClientLost / BarrierEmpty` | same names from `ohra.testkit`, all subclasses of `BarrierError` (Pekko has no common base) |
| `ThrottlerTransportAdapter`, `SetThrottle`, `ThrottleMode`, `TokenBucket`, `Unthrottled`, `Blackhole` | `ohra.remote.throttler`: `Throttler.set_throttle(host, port, direction, mode)` on `Remoting.throttler`, `ThrottleMode`, `TokenBucket`, `Unthrottled`, `Blackhole` |
| `SpawnProtocol()`, `SpawnProtocol.Spawn(behavior, name, props, replyTo)` | `SpawnProtocol.apply()`, `SpawnProtocol.Spawn(behavior, name, reply_to, mailbox=None)` |
| (implicit) | `Replyable[Res]`, the protocol a request satisfies by having a `reply_to: ActorRef[Res]` field |
| `system.ignoreRef` | `system.ignore_ref` |
| (none) | `batching(max_n, max_wait, handle)` |
| (none) | `ohra.ext.shm.SharedArray`, a picklable handle to an array in shared memory |
| `coordination.lease.scaladsl.Lease` (`acquire()`, `acquire(leaseLostCallback)`, `release()`, `checkLease()`) | `Lease`, with one `async acquire(lease_lost_callback=None)`, `async release()` and `check_lease()` |
| `LeaseProvider(system).getLease(leaseName, configPath, ownerName)` | `LeaseProvider(system).get_lease(lease_name, implementation, owner_name)` |
| `lease-class` and a config block | `LeaseProvider(system).register(implementation, factory, timeout_settings=, lease_config=)` |
| `LeaseSettings`, `TimeoutSettings` (`heartbeat-timeout`, `heartbeat-interval`, `lease-operation-timeout`), `TimeoutSettings(config)` | same, snake_case: `heartbeat_timeout`, `heartbeat_interval`, `operation_timeout`; `TimeoutSettings.create(...)` |
| `LeaseUsageSettings` | same |
| `LeaseException`, `LeaseTimeoutException` | `LeaseError`, `LeaseTimeoutError` |
| `TestLease`, `TestLeaseExt`, `TestLeaseActor`, `TestLeaseActorClient`, `TestLeaseActorClientExt` | same, from `ohra.testkit`; `TestLease.config` is `TestLease.register(system)`, `getCurrentCallback()` is `current_callback()` and `TestLeaseActor.props()` is `TestLeaseActor.behavior()` |

---

[← Reliable delivery](15-reliable-delivery.md) · [Contents](README.md) · [Appendix B: Known deviations from Apache Pekko →](appendix-deviations.md)
