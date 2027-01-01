// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.spi.storage;

import com.delaymesh.spi.MessageRef;
import com.delaymesh.spi.PluginContext;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Stores messages durably and changes their state atomically.
 *
 * <p>DelayMesh calls {@link #init} once before all other methods except {@link #type}, and {@link
 * #close} once at the end. All methods in between are called by many threads, and for the same
 * message also by several processes, so implementations must be thread-safe.
 *
 * <p><b>Atomicity.</b> Each method takes effect completely or changes nothing. At any time, at most
 * one caller has claimed a message.
 *
 * <p><b>Epochs.</b> Each time wheel has an epoch that grows whenever its Leader changes. A method
 * with an {@code epoch} parameter checks it before anything else: if it is smaller than the current
 * one, the method throws {@link StaleEpochException} and changes nothing; if it is greater, it
 * becomes the current one first. {@link #complete} has no such check, so that a former Leader can
 * still record the result of a delivery it has started.
 *
 * <p><b>Unknown time wheels.</b> For a time wheel without metadata, reads return nothing, {@link
 * #complete} returns {@code false}, and methods with an {@code epoch} parameter throw a {@link
 * StaleEpochException} whose {@code isClosed()} is true.
 *
 * <p><b>Failures.</b> A precondition that is not met, such as a message that has been cancelled, is
 * a return value and not an exception. All methods between {@code init} and {@code close} throw
 * {@link StorageUnavailableException} if the operation was certainly not executed, and {@link
 * StorageTimeoutException} if that is unknown.
 *
 * <p><b>Time.</b> All times are Unix milliseconds. The current time is only taken from {@link
 * PluginContext#clock()}.
 *
 * <p><b>Retention.</b> The setting {@code status-retention} is a positive number of milliseconds
 * and defaults to 7 days. Data is kept at least until:
 *
 * <ul>
 *   <li>unfinished messages: {@code next_attempt_at} + 7 days;
 *   <li>the state of finished messages, and the content of failed ones: the time they finished +
 *       the retention, and with an idempotency key also 1 hour after the idempotency record
 *       expires;
 *   <li>idempotency records: {@code deliver_at} + the retention.
 * </ul>
 *
 * <p>Expired data is treated as if it did not exist.
 */
public interface StoragePlugin extends AutoCloseable {
    /** The epoch of a time wheel that is closed forever. No other epoch is greater. */
    long CLOSED_EPOCH = (1L << 53) - 1;

    /** Returns the name that selects this plugin in the configuration, such as {@code redis}. */
    String type();

    /**
     * Prepares the plugin.
     *
     * @throws IllegalArgumentException if a setting is missing or invalid
     */
    void init(PluginContext context);

    /**
     * Creates a pending message whose {@code next_attempt_at} is its {@code deliver_at}.
     *
     * <p>A message that already exists is never modified. The result is {@code DUPLICATE} if both
     * have the same idempotency hash, and {@code ID_CONFLICT} if the hashes differ or are missing.
     *
     * @throws IllegalArgumentException if the message does not exist and {@code deliver_at} + 7
     *     days has passed, because it would have expired already
     */
    CreateResult create(CreateCommand command, long epoch);

    /** Returns the state of a message, or empty if it does not exist or has expired. */
    Optional<MessageState> findState(MessageRef ref);

    /**
     * Cancels a pending message. In any other status, the result is {@code STATE_CONFLICT} with the
     * current state.
     */
    CancelResult cancel(MessageRef ref, long epoch);

    /**
     * Registers an idempotency key, unless it already exists. An existing record is not modified.
     *
     * @return the record that is in effect: the new one or the existing one
     */
    IdempotencyRecord reserve(IdempotencyRecord record);

    /** Returns the record of an idempotency key, or empty if it does not exist or has expired. */
    Optional<IdempotencyRecord> findIdempotency(String keyHash);

    /**
     * Replaces the record of an idempotency key if it is equal to {@code expected}. Both records
     * must have the same key.
     *
     * @return whether the record was replaced
     */
    boolean replace(IdempotencyRecord expected, IdempotencyRecord updated);

    /**
     * Claims a pending message for one delivery: it becomes {@code DELIVERING}, {@code attempt}
     * increases by one, and the lease and the epoch are recorded.
     *
     * @param lease its attempt ID must be different for each call
     * @return the message, or empty if it is not pending or does not exist
     */
    Optional<ClaimedMessage> claim(MessageRef ref, DeliveryLease lease, long epoch);

    /**
     * Records the result of a delivery, if the message is still being delivered by the same
     * attempt. This does not check the epoch.
     *
     * <p>Only a retry increases {@code retry_count}. Failures and retries set {@code last_error} to
     * {@code <errorCode>: <errorSummary>}, or to the code alone if there is no summary.
     *
     * @return whether the result was recorded; {@code false} also if the message or the time wheel
     *     does not exist
     */
    boolean complete(DeliveryOutcome outcome);

    /**
     * Returns an interrupted delivery to {@code PENDING}, due immediately. {@code retry_count} does
     * not change.
     *
     * <p>The message must be in delivery by the given attempt. In addition, its lease must have
     * expired, which is the case from {@code lease_until} on, or it must have been claimed in an
     * epoch before {@code epoch}.
     *
     * @return whether the message was recovered
     */
    boolean recover(MessageRef ref, String attemptId, long epoch);

    /**
     * Returns a failed message to {@code PENDING}, due immediately. {@code retry_count} restarts at
     * 0, while {@code attempt} continues. In any other status, the result is {@code STATE_CONFLICT}
     * with the current state.
     */
    RedeliverResult redeliver(MessageRef ref, long epoch);

    /**
     * Sets the epoch of a time wheel, so that writes with an earlier one are rejected. Nothing
     * changes if it is already the current one. {@link #CLOSED_EPOCH} closes the time wheel
     * forever.
     */
    void takeOver(String twId, long epoch);

    /**
     * Returns the current epoch, or 0 if there is none. Do not use it to decide whether to write:
     * it may change at any time.
     */
    long currentEpoch(String twId);

    /**
     * Passes all pending messages whose {@code next_attempt_at} is in the range to the consumer, in
     * the calling thread.
     *
     * <p>The hours are in ascending order, but the messages within an hour are in no particular
     * order. Messages that are added during the scan may be missing. If the scan fails, the
     * consumer may already have received a part of the messages.
     */
    void scanPending(String twId, TimeRange range, Consumer<ScheduleEntry> consumer);

    /**
     * Returns deliveries whose lease has expired at {@code now}, or that were claimed in an epoch
     * before {@code epochBefore}.
     *
     * @param epochBefore 0 to consider the lease only
     * @param limit the maximum number of entries, positive
     */
    List<InflightEntry> findInterrupted(String twId, long now, long epochBefore, int limit);

    /** Returns the current counts of a time wheel. They may be slightly off. */
    TimeWheelStat stat(String twId);

    /**
     * Counts the pending messages again and corrects {@link #stat}, for example after messages have
     * expired. The count is right afterwards even if messages are created or claimed meanwhile.
     *
     * @return the new number of pending messages
     */
    long recount(String twId, long epoch);

    /** Returns all time wheels. Without any, the list is empty and the next number is 1. */
    ClusterMeta loadMeta();

    /**
     * Saves the metadata of a time wheel. Repeating the call has no effect: an existing hash tag is
     * not overwritten, and the next number never becomes smaller.
     */
    void saveTimeWheel(TimeWheelMeta meta, long nextTwId);

    /** Deletes the metadata of a time wheel. Does nothing if there is none. */
    void deleteTimeWheel(String twId);

    /**
     * Returns the queries for administrators, or empty if this plugin does not support them. Called
     * after {@link #init}, and always returns the same object.
     */
    default Optional<MessageQueries> queries() {
        return Optional.empty();
    }

    /** Releases all resources. The plugin is not used afterwards. */
    @Override
    void close();
}
