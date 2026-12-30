// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.opentelemetry.api.trace.Span;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.LoggerFactory;

/**
 * The events that DelayMesh logs in this process until it is closed. If a node is needed, this has
 * to be created after it, because the first node of a process sets up the logging system again.
 */
final class RecordedLogs implements AutoCloseable {
    private final List<Entry> entries = new CopyOnWriteArrayList<>();
    private final Logger logger = (Logger) LoggerFactory.getLogger("com.delaymesh");
    private final AppenderBase<ILoggingEvent> appender =
            new AppenderBase<>() {
                @Override
                protected void append(ILoggingEvent event) {
                    entries.add(Entry.of(event));
                }
            };

    /**
     * @param text the message with its arguments
     * @param traceId the current trace, all zeros if there is none
     */
    record Entry(
            Level level,
            String text,
            Map<String, Object> fields,
            String traceId,
            boolean hasException) {
        static Entry of(ILoggingEvent event) {
            Map<String, Object> fields = new HashMap<>();
            if (event.getKeyValuePairs() != null) {
                event.getKeyValuePairs().forEach(pair -> fields.put(pair.key, pair.value));
            }
            return new Entry(
                    event.getLevel(),
                    event.getFormattedMessage(),
                    fields,
                    Span.current().getSpanContext().getTraceId(),
                    event.getThrowableProxy() != null);
        }

        Object field(String name) {
            return fields.get(name);
        }
    }

    RecordedLogs() {
        appender.start();
        logger.addAppender(appender);
    }

    /** Returns the entries with this event, in their order. */
    List<Entry> of(String event) {
        return entries.stream().filter(entry -> event.equals(entry.field("event"))).toList();
    }

    /** Returns the entries whose text contains this, in their order. */
    List<Entry> containing(String text) {
        return entries.stream().filter(entry -> entry.text().contains(text)).toList();
    }

    @Override
    public void close() {
        logger.detachAppender(appender);
    }
}
