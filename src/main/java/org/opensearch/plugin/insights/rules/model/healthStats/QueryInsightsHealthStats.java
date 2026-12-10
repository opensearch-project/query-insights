/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.rules.model.healthStats;

import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.ENTRY_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.EVICTIONS;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.HIT_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.MISS_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.SIZE_IN_BYTES;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.opensearch.Version;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.xcontent.ToXContentFragment;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.plugin.insights.rules.model.MetricType;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.threadpool.ThreadPoolInfo;

/**
 * QueryInsightsHealthStats holds the stats on one node to indicate the health of the Query Insights plugin.
 */
public class QueryInsightsHealthStats implements ToXContentFragment, Writeable {
    /**
     * Capture stat: the query records offered to the query records queue, which are those admitted and those dropped
     */
    public static final String RECORDS_OFFERED = "records_offered";
    /**
     * Capture stat: the query records that entered the query records queue
     */
    public static final String RECORDS_ADMITTED = "records_admitted";
    /**
     * Capture stat: the query records that were dropped because the query records queue was full
     */
    public static final String RECORDS_DROPPED_QUEUE_FULL = "records_dropped_queue_full";
    private static final List<String> CAPTURE_STATS_KEYS = List.of(RECORDS_OFFERED, RECORDS_ADMITTED, RECORDS_DROPPED_QUEUE_FULL);

    private final ThreadPool.Info threadPoolInfo;
    private final int queryRecordsQueueSize;
    private final Map<MetricType, TopQueriesHealthStats> topQueriesHealthStats;
    private Map<String, Long> fieldTypeCacheStats;
    private final Map<String, Long> captureStats;

    private static final String THREAD_POOL_INFO = "ThreadPoolInfo";
    private static final String QUERY_RECORDS_QUEUE_SIZE = "QueryRecordsQueueSize";
    private static final String TOP_QUERIES_HEALTH_STATS = "TopQueriesHealthStats";
    private static final String FIELD_TYPE_CACHE_STATS = "FieldTypeCacheStats";
    private static final String CAPTURE_STATS = "CaptureStats";

    /**
     * Constructor to read QueryInsightsHealthStats from a StreamInput.
     *
     * @param in the StreamInput to read the QueryInsightsHealthStats from
     * @throws IOException if an I/O error occurs
     */
    public QueryInsightsHealthStats(final StreamInput in) throws IOException {
        this.threadPoolInfo = new ThreadPool.Info(in);
        this.queryRecordsQueueSize = in.readInt();
        this.topQueriesHealthStats = in.readMap(MetricType::readFromStream, TopQueriesHealthStats::new);
        this.captureStats = new HashMap<>();
        if (in.getVersion().onOrAfter(Version.V_2_19_0)) {
            // The capture stats arrive in the map of the field type cache stats, see writeTo
            final Map<String, Long> stats = new HashMap<>(in.readMap(StreamInput::readString, StreamInput::readLong));
            for (String key : CAPTURE_STATS_KEYS) {
                final Long value = stats.remove(key);
                if (value != null) {
                    captureStats.put(key, value);
                }
            }
            this.fieldTypeCacheStats = stats;
        }
    }

    /**
     * Constructor of QueryInsightsHealthStats
     *
     * @param threadPoolInfo the {@link ThreadPoolInfo} of the internal Query Insights threadPool
     * @param queryRecordsQueueSize The generic Query Record Queue size
     * @param topQueriesHealthStats Top Queries health stats
     * @param fieldTypeCacheStats Field type cache stats
     * @param captureStats Counts of the query records offered to, admitted to and dropped from the Query Record Queue
     */
    public QueryInsightsHealthStats(
        final ThreadPool.Info threadPoolInfo,
        final int queryRecordsQueueSize,
        final Map<MetricType, TopQueriesHealthStats> topQueriesHealthStats,
        final Map<String, Long> fieldTypeCacheStats,
        final Map<String, Long> captureStats
    ) {
        if (threadPoolInfo == null || topQueriesHealthStats == null) {
            throw new IllegalArgumentException("Parameters cannot be null");
        }
        this.threadPoolInfo = threadPoolInfo;
        this.queryRecordsQueueSize = queryRecordsQueueSize;
        this.topQueriesHealthStats = topQueriesHealthStats;
        this.fieldTypeCacheStats = Objects.requireNonNull(fieldTypeCacheStats, "fieldTypeCacheStats cannot be null");
        this.captureStats = Objects.requireNonNull(captureStats, "captureStats cannot be null");
    }

    /**
     * Write QueryInsightsHealthStats object to XContent
     *
     * @param builder XContentBuilder
     * @param params Parameters for build xContent
     * @return XContentBuilder
     * @throws IOException if an I/O error occurs
     */
    @Override
    public XContentBuilder toXContent(final XContentBuilder builder, final Params params) throws IOException {
        // Write thread pool info object
        builder.startObject(THREAD_POOL_INFO);
        threadPoolInfo.toXContent(builder, params);
        builder.endObject();
        // Write query records queue size
        builder.field(QUERY_RECORDS_QUEUE_SIZE, queryRecordsQueueSize);
        // Write Top Queries health stats object
        builder.startObject(TOP_QUERIES_HEALTH_STATS);
        for (Map.Entry<MetricType, TopQueriesHealthStats> entry : topQueriesHealthStats.entrySet()) {
            builder.startObject(entry.getKey().toString());
            entry.getValue().toXContent(builder, params);
            builder.endObject();
        }
        builder.endObject();
        // Write field type cache stats
        builder.startObject(FIELD_TYPE_CACHE_STATS);
        for (String key : List.of(SIZE_IN_BYTES, ENTRY_COUNT, EVICTIONS, HIT_COUNT, MISS_COUNT)) {
            builder.field(key, fieldTypeCacheStats.getOrDefault(key, 0L));
        }
        builder.endObject();
        // Write the capture stats the node sent. A node on a version that doesn't count them sends none, and the
        // section is left out for it: zeros would read as "no records were dropped".
        if (!captureStats.isEmpty()) {
            builder.startObject(CAPTURE_STATS);
            for (String key : CAPTURE_STATS_KEYS) {
                if (captureStats.containsKey(key)) {
                    builder.field(key, captureStats.get(key));
                }
            }
            builder.endObject();
        }
        return builder;
    }

    /**
     * Write QueryInsightsHealthStats Object to output stream
     *
     * @param out streamOutput
     * @throws IOException if an I/O error occurs
     */
    @Override
    public void writeTo(final StreamOutput out) throws IOException {
        threadPoolInfo.writeTo(out);
        out.writeInt(queryRecordsQueueSize);
        out.writeMap(
            topQueriesHealthStats,
            MetricType::writeTo,
            (streamOutput, topQueriesHealthStats) -> topQueriesHealthStats.writeTo(out)
        );
        if (out.getVersion().onOrAfter(Version.V_2_19_0)) {
            // The capture stats are sent in the map of the field type cache stats, so the wire format doesn't change.
            // A node on a version that doesn't know their keys skips them when it shows the cache stats.
            assert Collections.disjoint(fieldTypeCacheStats.keySet(), CAPTURE_STATS_KEYS)
                : "a field type cache stat has the key of a capture stat";
            final Map<String, Long> stats = new HashMap<>(fieldTypeCacheStats);
            stats.putAll(captureStats);
            out.writeMap(stats, StreamOutput::writeString, StreamOutput::writeLong);
        }
    }

    /**
     * Get the thread pool info.
     *
     * @return the thread pool info
     */
    public ThreadPool.Info getThreadPoolInfo() {
        return threadPoolInfo;
    }

    /**
     * Get the query records queue size.
     *
     * @return the query records queue size
     */
    public int getQueryRecordsQueueSize() {
        return queryRecordsQueueSize;
    }

    /**
     * Get the top queries health stats.
     *
     * @return the top queries health stats
     */
    public Map<MetricType, TopQueriesHealthStats> getTopQueriesHealthStats() {
        return topQueriesHealthStats;
    }

    /**
     * Get the field type cache stats.
     *
     * @return the field type cache stats
     */
    public Map<String, Long> getFieldTypeCacheStats() {
        return fieldTypeCacheStats;
    }

    /**
     * Get the capture stats: the counts of query records offered to, admitted to and dropped from the query records
     * queue since the node started. Empty for a node on a version that doesn't count them.
     *
     * @return the capture stats
     */
    public Map<String, Long> getCaptureStats() {
        return captureStats;
    }
}
