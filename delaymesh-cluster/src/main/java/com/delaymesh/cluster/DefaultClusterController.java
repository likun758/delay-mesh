// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.cluster;

import com.delaymesh.cluster.etcd.Condition;
import com.delaymesh.cluster.etcd.EtcdException;
import com.delaymesh.cluster.etcd.EtcdKeys;
import com.delaymesh.cluster.etcd.EtcdMirror;
import com.delaymesh.cluster.etcd.EtcdStore;
import com.delaymesh.cluster.etcd.EtcdUnavailableException;
import com.delaymesh.cluster.etcd.EtcdValues;
import com.delaymesh.cluster.etcd.NodeRecord;
import com.delaymesh.cluster.etcd.TimeWheelRecord;
import com.delaymesh.cluster.etcd.Write;
import com.delaymesh.common.NodeCountMismatchException;
import com.delaymesh.common.NodeEndpoint;
import com.delaymesh.common.NotControllerException;
import com.delaymesh.common.TimeWheelLifecycle;
import com.delaymesh.observability.DelayMeshMetrics;
import com.delaymesh.spi.storage.StoragePlugin;
import com.delaymesh.spi.storage.TimeWheelMeta;
import com.delaymesh.spi.storage.TimeWheelStat;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

/**
 * Takes part in the election, and does the work of the Controller while this node is elected.
 *
 * <p>Everything happens in a single thread. Every step starts with the latest state, which also
 * tells whether this node is still elected. Every write checks the term, so that a former
 * Controller that does not know it yet cannot change anything.
 */
final class DefaultClusterController implements ClusterController {
    private static final Logger LOG = LoggerFactory.getLogger(DefaultClusterController.class);

    private static final Duration CHECK_INTERVAL = Duration.ofSeconds(5);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration SHRINK_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_SHRINK_REQUESTS = 16;
    private static final long NOT_ELECTED = 0;

    private enum Outcome {
        WRITTEN,
        /** Something else has changed. The next state shows it. */
        CONFLICT,
        /** Nothing else should be written now. The change may have been written. */
        FAILED
    }

    private final LocalIdentity identity;
    private final Registration registration;
    private final EtcdMirror mirror;
    private final StateReader reader;
    private final EtcdStore store;
    private final StoragePlugin storage;
    private final int timeWheelsPerNode;
    private final ControllerPlanner planner;
    private final Distribution distribution;
    private final Retirement retirement;
    private final ControllerMemory memory;
    private final DelayMeshMetrics metrics;
    private final TimeWheelGauges gauges;
    private final ScheduledThreadPoolExecutor thread = ClusterThreads.pool("controller", 1);
    private final SerialTask check = new SerialTask(thread, this::check);
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final BlockingQueue<ShrinkRequest> shrinkRequests =
            new ArrayBlockingQueue<>(MAX_SHRINK_REQUESTS);

    /** The creation revision of the key of this Controller. Only written by the task. */
    private volatile long term = NOT_ELECTED;

    // Only used by the task.
    /** Whether this node may have been elected without knowing its term yet. */
    private boolean mayBeElected;

    private TermMetadata metadata = TermMetadata.EMPTY;

    /**
     * Whether the comparison of this term has been completed once, without which nothing is
     * written. A comparison runs in the next check while {@link #comparisonDue} is set, which is
     * only reset by a success or once {@link #comparisonScheduled} tells that a timer will set it
     * again.
     */
    private boolean compared;

    private boolean comparisonDue;
    private boolean comparisonScheduled;

    /** Runs the task at the next time at which something is due, or null. */
    private Future<?> deadline;

    /** The time wheels whose loss has been logged. */
    private Set<String> reportedLosses = Set.of();

    /** The thread of the task, so that closing can interrupt it. */
    private volatile Thread runner;

    DefaultClusterController(
            LocalIdentity identity,
            Registration registration,
            EtcdMirror mirror,
            StateReader reader,
            EtcdStore store,
            StoragePlugin storage,
            int timeWheelsPerNode,
            DelayMeshMetrics metrics,
            Clock clock,
            LongSupplier nanoTime) {
        this.identity = identity;
        this.registration = registration;
        this.mirror = mirror;
        this.reader = reader;
        this.store = store;
        this.storage = storage;
        this.timeWheelsPerNode = timeWheelsPerNode;
        this.planner = new ControllerPlanner(timeWheelsPerNode);
        this.distribution = new Distribution(timeWheelsPerNode, planner);
        this.retirement = new Retirement(storage, clock, nanoTime);
        this.memory = new ControllerMemory(identity, nanoTime);
        this.metrics = metrics;
        this.gauges = new TimeWheelGauges(metrics, reader);
    }

    @Override
    public void start() {
        if (registration.localNode().isEmpty()) {
            throw new IllegalStateException("this node has not been registered yet");
        }
        if (closed.get() || !started.compareAndSet(false, true)) {
            throw new IllegalStateException("the Controller has been started or closed already");
        }
        mirror.addListener((snapshot, changedKeys, connected) -> check.request());
        long interval = CHECK_INTERVAL.toMillis();
        thread.scheduleWithFixedDelay(check::request, interval, interval, TimeUnit.MILLISECONDS);
    }

    @Override
    public boolean active() {
        return term != NOT_ELECTED && !closed.get();
    }

    /** Returns false if it has to be tried again without a change in ETCD. */
    private boolean check() {
        if (closed.get()) {
            return true;
        }
        runner = Thread.currentThread();
        // Before the state: a request must not be judged by a state that is older than itself. A
        // later one is executed by the next check, which it has asked for.
        ShrinkRequest request = shrinkRequests.peek();
        ClusterState state = reader.current();
        // Read after the state: whoever sees that nodes are missing because of an interruption also
        // has to know about the interruption.
        boolean connected = mirror.connected();
        memory.observe(state, connected, mirror.connections());
        updateTerm(state);
        if (term == NOT_ELECTED) {
            rejectShrinkRequests(state);
        }
        if (!connected) {
            // Nothing can be written, and the mirror reports when it is connected again.
            return true;
        }
        if (term == NOT_ELECTED) {
            return campaign(state);
        }
        metadata = metadata.seeing(state);
        memory.completed(state).forEach(this::reportCompleted);
        if (comparisonDue) {
            compare(state);
        }
        reportLosses(state);
        boolean complete = compared && !closed.get() && work(state, request);
        scheduleDeadline(complete);
        return true;
    }

    /**
     * Does what is necessary now, the most important things first. Before the first comparison is
     * complete, nothing may be done: a cluster that cannot be read could be mistaken for a new one.
     *
     * @param request the next one to reduce the number of time wheels, or null
     * @return whether nothing had to be left out because of a failure
     */
    private boolean work(ClusterState state, ShrinkRequest request) {
        saveMissing(state);
        retirement.begin(state, metadata);
        return repair(state)
                && replaceLeaders(state)
                && shrink(state, request)
                && distribute(state)
                && retire(state);
    }

    private void reportCompleted(Switchovers.Completed completed) {
        TimeWheelRecord timeWheel = completed.timeWheel();
        String reason = timeWheel.switchReason().name().toLowerCase(Locale.ROOT);
        completed
                .took()
                .ifPresent(nanos -> metrics.leaderSwitched(reason, Duration.ofNanos(nanos)));
        LOG.info(
                "Time wheel {}: switched from {} to {}, epoch {}, reason: {}, took {}, term {}",
                completed.twId(),
                completed.former() == null ? "an unknown node" : completed.former().nodeId(),
                timeWheel.leader(),
                timeWheel.epoch(),
                reason,
                completed.took().isPresent()
                        ? Duration.ofNanos(completed.took().getAsLong()).toMillis() + " ms"
                        : "an unknown time",
                term);
    }

    /**
     * The regular check alone could be up to 5 seconds late.
     *
     * @param complete whether all time wheels that were due have been examined. Otherwise their
     *     time has passed already, and the next step would follow the failure without a pause
     */
    private void scheduleDeadline(boolean complete) {
        if (deadline != null) {
            deadline.cancel(false);
            deadline = null;
        }
        OptionalLong left =
                Stream.of(
                                memory.untilNextDeadline(),
                                complete
                                        ? retirement.untilNextDeadline(memory.unseen())
                                        : OptionalLong.empty())
                        .flatMapToLong(OptionalLong::stream)
                        .min();
        if (left.isPresent()) {
            deadline = thread.schedule(check::request, left.getAsLong(), TimeUnit.NANOSECONDS);
        }
    }

    /**
     * Finds out whether this node is elected. The key belongs to this process if the process is
     * registered: that of a former one would have disappeared together with its registration.
     */
    private void updateTerm(ClusterState state) {
        Versioned<String> controller = state.controller();
        boolean elected =
                controller != null
                        && controller.value().equals(identity.nodeId())
                        && (controller.createRevision() == term || identity.isRegisteredIn(state));
        long next = elected ? controller.createRevision() : NOT_ELECTED;
        if (next == term) {
            return;
        }
        if (term != NOT_ELECTED) {
            LOG.info("Node {} is no longer the Controller, term {}", identity.nodeId(), term);
            gauges.stop();
        }
        if (elected) {
            LOG.atInfo()
                    .addKeyValue("event", "controller.elected")
                    .log("Node {} is the Controller, term {}", identity.nodeId(), next);
            mayBeElected = false;
            metadata = TermMetadata.EMPTY;
            memory.beginTerm();
            retirement.beginTerm(next);
            compared = false;
            comparisonDue = true;
            reportedLosses = Set.of();
            metrics.controllerElected();
            gauges.start();
        }
        // Last, so that everything else is ready when others see that this node is active.
        term = next;
    }

    /** Tries to be elected. Whether it was successful is known when the mirror shows the key. */
    private boolean campaign(ClusterState state) {
        long leaseId = registration.leaseId();
        if (state.controller() != null || !identity.isRegisteredIn(state) || leaseId == 0) {
            return true;
        }
        long registered = state.nodes().get(identity.nodeId()).createRevision();
        List<Condition> conditions =
                List.of(
                        new Condition.Absent(EtcdKeys.CONTROLLER),
                        new Condition.SameCreation(identity.key(), registered));
        List<Write> writes =
                List.of(
                        new Write.Put(
                                EtcdKeys.CONTROLLER,
                                EtcdValues.ofString(identity.nodeId()),
                                leaseId));
        try {
            mayBeElected |= store.commit(conditions, writes);
            return true;
        } catch (EtcdException e) {
            LOG.debug("The result of the election is not known: {}", e.getMessage());
            mayBeElected = true;
            return false;
        }
    }

    /**
     * Reads the storage, and ETCD directly: the mirror does not tell what cannot be read. Happens
     * once in each term. As long as something cannot be read, it is repeated only for that.
     */
    private void compare(ClusterState state) {
        try {
            ClusterState direct = findUnreadable();
            Set<String> repaired = metadata.repaired(direct, state);
            if (!compared || !repaired.isEmpty()) {
                // Again, because the epoch of a repaired time wheel may be too old.
                Set<String> outdated = metadata.outdated(repaired, state);
                metadata =
                        metadata.comparedWith(
                                metadata.stored().refresh(storage, outdated, closed::get),
                                repaired);
                compared = true;
            }
            if (!metadata.skipped().isEmpty()) {
                scheduleComparison();
            }
            comparisonDue = false;
        } catch (RuntimeException e) {
            if (closed.get()) {
                LOG.debug("The comparison was ended by closing", e);
                return;
            }
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("ETCD cannot be compared with the storage, term {}", term, e);
            scheduleComparison();
            comparisonDue = false;
        }
    }

    /** Reads ETCD, and skips from now on what cannot be read. */
    private ClusterState findUnreadable() {
        ClusterState direct = new ClusterState(store.readAll());
        // Only once, and not each time that it is read again.
        for (String key : metadata.newlyUnreadable(direct)) {
            LOG.error("Term {}: {} in ETCD cannot be read and has to be repaired", term, key);
        }
        metadata = metadata.skippingUnreadable(direct);
        return direct;
    }

    /** The key may have become unreadable, while the mirror still shows an earlier value. */
    private void checkAfterRejection() {
        Set<String> before = metadata.skipped();
        try {
            findUnreadable();
        } catch (EtcdException e) {
            LOG.debug("Term {}: the conflict is not explained yet: {}", term, e.getMessage());
            scheduleComparison();
            return;
        }
        if (!metadata.skipped().equals(before)) {
            scheduleComparison();
            // What was in the same transaction does not have to wait.
            check.request();
        }
    }

    private void scheduleComparison() {
        if (!comparisonScheduled) {
            comparisonScheduled = true;
            thread.schedule(
                    this::requestComparison, CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    private void requestComparison() {
        comparisonScheduled = false;
        comparisonDue = true;
        check.request();
    }

    private void reportLosses(ClusterState state) {
        Set<String> losses = metadata.lost(state);
        losses.stream()
                .filter(twId -> !reportedLosses.contains(twId))
                .forEach(twId ->
                        LOG.error(
                                "Term {}: time wheel {} has disappeared from ETCD. Only the next"
                                        + " Controller restores it",
                                term,
                                twId));
        reportedLosses = losses;
    }

    /**
     * Writes what ETCD lacks compared with the storage.
     *
     * @return whether to go on
     */
    private boolean repair(ClusterState state) {
        Optional<Change> change = MetadataPlanner.repair(state, metadata);
        // The next check continues with what the mirror shows then. Meanwhile, the planner leaves
        // out what still has to be repaired.
        return change.isEmpty() || commit(change.get(), state) != Outcome.FAILED;
    }

    private boolean replaceLeaders(ClusterState state) {
        List<Change> changes =
                new ArrayList<>(planner.plan(state, metadata, memory.progress(state)));
        // The storage has to be asked about those that are being deleted, which may take a while.
        changes.sort(
                Comparator.comparing(change -> !deletedWithNewLeader(change, state).isEmpty()));
        return commitAll(changes, state, change -> {});
    }

    private boolean distribute(ClusterState state) {
        long nanoTime = memory.progress(state).nanoTime();
        return commitAll(
                distribution.plan(state, metadata, memory.pace(state), nanoTime),
                state,
                change -> logEvent("controller.balanced", change, "moves to balance the nodes"));
    }

    /**
     * @param onWritten is told which changes have been written
     * @return whether to go on
     */
    private boolean commitAll(
            List<Change> changes, ClusterState state, Consumer<Change> onWritten) {
        for (Change change : changes) {
            if (closed.get()) {
                return false;
            }
            if (!deletedWithNewLeader(change, state).stream().allMatch(this::isOpen)) {
                continue;
            }
            switch (commit(change, state)) {
                case WRITTEN -> onWritten.accept(change);
                case FAILED -> {
                    return false;
                }
                case CONFLICT -> {
                    // The others do not depend on it.
                }
            }
        }
        return true;
    }

    /** Returns the time wheels that get a new Leader although they are being deleted. */
    private static List<String> deletedWithNewLeader(Change change, ClusterState state) {
        return change.switchovers().keySet().stream()
                .filter(twId ->
                        state.timeWheels().get(twId).value().lifecycle()
                                == TimeWheelLifecycle.DELETING)
                .toList();
    }

    /** Nobody could take over a time wheel that its Leader has closed before it failed. */
    private boolean isOpen(String twId) {
        Retirement.Answer answer = retirement.ask(twId);
        if (answer == Retirement.Answer.CLOSED) {
            metadata = metadata.withStored(metadata.stored().withClosed(twId));
            check.request();
        }
        return answer == Retirement.Answer.OPEN;
    }

    /**
     * Goes on with the time wheels that are retiring or being deleted.
     *
     * @return whether all changes have been written
     */
    private boolean retire(ClusterState state) {
        Optional<Retirement.Finding> next = nextFinding(state);
        while (next.isPresent()) {
            Retirement.Finding finding = next.get();
            metadata = finding.metadata();
            if (finding.change().isEmpty()) {
                // What is known now has to be written, or leads to the next stage.
                check.request();
            } else if (commit(finding.change().get(), state) == Outcome.FAILED) {
                return false;
            }
            next = nextFinding(state);
        }
        return true;
    }

    private Optional<Retirement.Finding> nextFinding(ClusterState state) {
        return closed.get() ? Optional.empty() : retirement.next(state, metadata, memory.unseen());
    }

    /**
     * Reduces the number of time wheels, see {@link com.delaymesh.common.ClusterAdmin#shrink}. Only
     * waits here, and is executed by the task.
     */
    List<String> shrink(int expectedNodeCount)
            throws NotControllerException, NodeCountMismatchException {
        ShrinkRequest request = new ShrinkRequest(expectedNodeCount);
        if (!started.get() || !shrinkRequests.offer(request)) {
            throw new IllegalStateException(
                    "the Controller is not started, or has too many requests");
        }
        // Only now: either this sees that the Controller is closed, or close() sees the request.
        if (closed.get()) {
            failShrinkRequests();
        }
        try {
            check.request();
            return request.await(SHRINK_TIMEOUT);
        } finally {
            shrinkRequests.remove(request);
        }
    }

    /** Nobody executes them any more. */
    private void failShrinkRequests() {
        ShrinkRequest request = shrinkRequests.poll();
        while (request != null) {
            request.fail(new IllegalStateException("the Controller is closed"));
            request = shrinkRequests.poll();
        }
    }

    private void rejectShrinkRequests(ClusterState state) {
        ShrinkRequest request = shrinkRequests.poll();
        while (request != null) {
            Versioned<String> controller = state.controller();
            Versioned<NodeRecord> node =
                    controller == null || controller.value().equals(identity.nodeId())
                            ? null
                            : state.nodes().get(controller.value());
            request.fail(
                    new NotControllerException(
                            node == null
                                    ? null
                                    : new NodeEndpoint(
                                            controller.value(),
                                            node.value().host(),
                                            node.value().grpcPort())));
            request = shrinkRequests.poll();
        }
    }

    /**
     * Executes a request. The others wait until the state shows the result.
     *
     * @param request may be null
     * @return whether to go on
     */
    private boolean shrink(ClusterState state, ShrinkRequest request) {
        if (request == null || !memory.unseen().isEmpty()) {
            return true;
        }
        try {
            Optional<List<String>> retired = shrink(request, state);
            retired.ifPresent(request::complete);
            return true;
        } catch (NodeCountMismatchException e) {
            request.fail(e);
            return true;
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("Term {}: the number of time wheels has not been reduced", term, e);
            request.fail(e);
            return false;
        } finally {
            if (request.isDone()) {
                shrinkRequests.remove(request);
                check.request();
            }
        }
    }

    /** Returns empty if it has to be tried again with the next state. */
    private Optional<List<String>> shrink(ShrinkRequest request, ClusterState state)
            throws NodeCountMismatchException {
        int ready = state.readyNodes().size();
        if (ready != request.expectedNodeCount() || ready != state.nodes().size()) {
            throw new NodeCountMismatchException(ready);
        }
        int count = Shrinking.count(state, metadata, (long) ready * timeWheelsPerNode);
        if (count == 0) {
            return Optional.of(List.of());
        }
        if (metadata.skipsRing()) {
            throw new IllegalStateException("the hash ring cannot be read");
        }
        Map<String, TimeWheelStat> stats = new HashMap<>();
        for (String twId : Shrinking.candidates(state, metadata)) {
            if (closed.get() || request.isDone()) {
                return Optional.empty();
            }
            stats.put(twId, storage.stat(twId));
        }
        List<String> chosen = Shrinking.choose(stats, count);
        return switch (commit(Shrinking.retire(chosen, state, metadata), state)) {
            case WRITTEN -> Optional.of(chosen);
            case CONFLICT -> Optional.empty();
            case FAILED ->
                    throw new IllegalStateException("not known to be written, see the log before");
        };
    }

    /** What is missing in the storage gets no Leader. The others must not have to wait. */
    private void saveMissing(ClusterState state) {
        try {
            saveAll(state);
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("The storage has not saved all time wheels, term {}", term, e);
        }
    }

    private void saveAll(ClusterState state) {
        long number = MetadataPlanner.numberToSave(state, metadata);
        for (TimeWheelMeta timeWheel : MetadataPlanner.unsaved(state, metadata)) {
            if (closed.get()) {
                return;
            }
            storage.saveTimeWheel(timeWheel, number);
            // After ETCD was restored, it may have been closed and deleted before. Without its
            // metadata, the storage does not tell.
            long epoch = storage.currentEpoch(timeWheel.twId());
            metadata = metadata.withStored(metadata.stored().with(timeWheel, number, epoch));
        }
    }

    /** Writes a change that is based on a state. */
    private Outcome commit(Change change, ClusterState state) {
        List<Condition> conditions = new ArrayList<>();
        conditions.add(new Condition.SameCreation(EtcdKeys.CONTROLLER, term));
        conditions.addAll(change.conditions());
        try {
            if (store.commit(conditions, change.writes())) {
                memory.written(change, state);
                change.descriptions().forEach(line -> LOG.info("Term {}: {}", term, line));
                logEvent("controller.assigned", change, "has been assigned to a node");
                return Outcome.WRITTEN;
            }
        } catch (EtcdUnavailableException e) {
            LOG.debug("Term {}: not written: {}", term, e.getMessage());
            return Outcome.FAILED;
        } catch (EtcdException e) {
            memory.possiblyWritten(change, state);
            LOG.debug("Term {}: not known to be written: {}", term, e.getMessage());
            return Outcome.FAILED;
        }
        LOG.info("Term {}: a conflict, or the term is over: {}", term, change.descriptions());
        if (reader.current().term() != term) {
            return Outcome.FAILED;
        }
        checkAfterRejection();
        return Outcome.CONFLICT;
    }

    /** Logs an event for each time wheel that has got a new Leader. */
    private static void logEvent(String event, Change change, String text) {
        change.switchovers()
                .forEach((twId, switchover) ->
                        LOG.atInfo()
                                .addKeyValue("event", event)
                                .addKeyValue("tw_id", twId)
                                .addKeyValue("epoch", switchover.epoch())
                                .log("Time wheel {} {}", twId, text));
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        failShrinkRequests();
        thread.execute(this::resign);
        thread.shutdown();
        try {
            if (!thread.awaitTermination(CLOSE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                LOG.warn("Closing, although the Controller has not ended yet");
                // Only the running task: the next one, which resigns, is still worth trying.
                interruptTask();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        gauges.close();
    }

    private void interruptTask() {
        Thread running = runner;
        if (running != null) {
            running.interrupt();
        }
    }

    private void resign() {
        try {
            long own = term == NOT_ELECTED && mayBeElected ? readTerm() : term;
            if (own == NOT_ELECTED) {
                return;
            }
            boolean resigned =
                    store.commit(
                            List.of(new Condition.SameCreation(EtcdKeys.CONTROLLER, own)),
                            List.of(new Write.Delete(EtcdKeys.CONTROLLER)));
            LOG.info(
                    "Node {} {} the Controller, term {}",
                    identity.nodeId(),
                    resigned ? "has resigned as" : "was no longer",
                    own);
        } catch (RuntimeException e) {
            LOG.atLevel(DependencyFailures.levelOf(e, Level.WARN))
                    .log("The role of the Controller only ends with the lease", e);
        }
    }

    /** Asks ETCD itself, because the mirror may not show the election yet. */
    private long readTerm() {
        ClusterState state = new ClusterState(store.readAll());
        Versioned<String> controller = state.controller();
        return controller != null
                        && controller.value().equals(identity.nodeId())
                        && identity.isRegisteredIn(state)
                ? controller.createRevision()
                : NOT_ELECTED;
    }
}
