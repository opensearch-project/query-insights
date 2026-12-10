/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.settings;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.plugin.insights.core.exporter.RemoteRepositoryExporter;
import org.opensearch.plugin.insights.core.exporter.SinkType;
import org.opensearch.plugin.insights.rules.model.FilterByMode;
import org.opensearch.plugin.insights.rules.model.GroupingType;
import org.opensearch.plugin.insights.rules.model.MetricType;

/**
 * Settings for Query Insights Plugin
 */
public class QueryInsightsSettings {
    /**
     * Executors settings
     */
    public static final String QUERY_INSIGHTS_EXECUTOR = "query_insights_executor";
    /**
     * Max number of thread
     */
    public static final int MAX_THREAD_COUNT = 5;
    /**
     * Max number of requests for the consumer to collect at one time
     */
    public static final int QUERY_RECORD_QUEUE_CAPACITY = 1000;
    /**
     * Time interval for record queue consumer to run
     */
    public static final TimeValue QUERY_RECORD_QUEUE_DRAIN_INTERVAL = new TimeValue(5, TimeUnit.SECONDS);
    /**
     * Time interval for reporting the records that were dropped because the record queue was full
     */
    public static final TimeValue QUERY_RECORD_DROP_REPORT_INTERVAL = new TimeValue(1, TimeUnit.MINUTES);
    /**
     * Default Values and Settings
     */
    public static final TimeValue MAX_WINDOW_SIZE = new TimeValue(1, TimeUnit.DAYS);
    /**
     * Minimal window size
     */
    public static final TimeValue MIN_WINDOW_SIZE = new TimeValue(1, TimeUnit.MINUTES);
    /**
     * Valid window sizes
     */
    public static final Set<TimeValue> VALID_WINDOW_SIZES_IN_MINUTES = new HashSet<>(
        Arrays.asList(
            new TimeValue(1, TimeUnit.MINUTES),
            new TimeValue(5, TimeUnit.MINUTES),
            new TimeValue(10, TimeUnit.MINUTES),
            new TimeValue(30, TimeUnit.MINUTES)
        )
    );

    /** Default N size for top N queries */
    public static final int MAX_N_SIZE = 100;
    /** Default window size in seconds to keep the top N queries with latency data in query insight store */
    public static final TimeValue DEFAULT_WINDOW_SIZE = new TimeValue(5, TimeUnit.MINUTES);
    /** Default top N size to keep the data in query insight store */
    public static final int DEFAULT_TOP_N_SIZE = 10;
    /**
     * Query Insights base uri
     */
    public static final String PLUGINS_BASE_URI = "/_insights";

    public static final GroupingType DEFAULT_GROUPING_TYPE = GroupingType.NONE;
    public static final int DEFAULT_GROUPS_EXCLUDING_TOPN_LIMIT = 100;

    public static final int MAX_GROUPS_EXCLUDING_TOPN_LIMIT = 10000;
    public static final String QUERY_INSIGHTS_HEALTH_STATS_URI = PLUGINS_BASE_URI + "/health_stats";

    /**
     * Settings for Top Queries
     *
     */
    public static final String TOP_QUERIES_BASE_URI = PLUGINS_BASE_URI + "/top_queries";

    /**
     * Settings for Live Queries
     */
    public static final String LIVE_QUERIES_BASE_URI = PLUGINS_BASE_URI + "/live_queries";

    /**
     * Default number of results to return for live queries
     */
    public static final int DEFAULT_LIVE_QUERIES_SIZE = 100;

    /**
     * Default timeout for search requests in query insights operations
     */
    public static final TimeValue DEFAULT_SEARCH_REQUEST_TIMEOUT = new TimeValue(10, TimeUnit.SECONDS);

    /**
     * Default idle timeout for live queries cache (5 minutes)
     */
    public static final TimeValue DEFAULT_LIVE_QUERIES_CACHE_IDLE_TIMEOUT = new TimeValue(5, TimeUnit.MINUTES);

    /**
     * Setting for live queries cache idle timeout.
     * Controls how long the cache remains active after the last API access before auto-deactivating.
     * Set to 0 to disable the cache entirely.
     * Minimum non-zero value is 2 minutes, maximum is 10 minutes.
     */
    public static final Setting<TimeValue> LIVE_QUERIES_CACHE_IDLE_TIMEOUT = Setting.timeSetting(
        "search.insights.live_queries.cache.idle_timeout",
        DEFAULT_LIVE_QUERIES_CACHE_IDLE_TIMEOUT,
        TimeValue.ZERO,
        value -> {
            if (value.millis() != 0 && (value.millis() < TimeUnit.MINUTES.toMillis(2) || value.millis() > TimeUnit.MINUTES.toMillis(10))) {
                throw new IllegalArgumentException("Live queries cache idle timeout must be 0 (disabled) or between 2 and 10 minutes");
            }
        },
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /** Default prefix for top N queries feature */
    public static final String TOP_N_QUERIES_SETTING_PREFIX = "search.insights.top_queries";
    /** Default prefix for top N queries grouping feature */
    public static final String TOP_N_QUERIES_GROUPING_SETTING_PREFIX = "search.insights.top_queries.grouping";
    /** Default prefix for top N queries by latency feature */
    public static final String TOP_N_LATENCY_QUERIES_PREFIX = TOP_N_QUERIES_SETTING_PREFIX + ".latency";
    /** Default prefix for top N queries by cpu feature */
    public static final String TOP_N_CPU_QUERIES_PREFIX = TOP_N_QUERIES_SETTING_PREFIX + ".cpu";
    /** Default prefix for top N queries by memory feature */
    public static final String TOP_N_MEMORY_QUERIES_PREFIX = TOP_N_QUERIES_SETTING_PREFIX + ".memory";

    /**
     * Whether the SQL plugin reports PPL queries to Top N. On by default: a cluster without PPL queries
     * sees no change. The SQL plugin reads it by key, since the plugins share no classes.
     */
    public static final Setting<Boolean> TOP_N_PPL_QUERIES_ENABLED = Setting.boolSetting(
        TOP_N_QUERIES_SETTING_PREFIX + ".ppl.enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Boolean setting for enabling top queries by latency.
     */
    public static final Setting<Boolean> TOP_N_LATENCY_QUERIES_ENABLED = Setting.boolSetting(
        TOP_N_LATENCY_QUERIES_PREFIX + ".enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Int setting to define the top n size for top queries by latency.
     */
    public static final Setting<Integer> TOP_N_LATENCY_QUERIES_SIZE = Setting.intSetting(
        TOP_N_LATENCY_QUERIES_PREFIX + ".top_n_size",
        DEFAULT_TOP_N_SIZE,
        1,
        MAX_N_SIZE,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Time setting to define the window size in seconds for top queries by latency.
     */
    public static final Setting<TimeValue> TOP_N_LATENCY_QUERIES_WINDOW_SIZE = Setting.timeSetting(
        TOP_N_LATENCY_QUERIES_PREFIX + ".window_size",
        DEFAULT_WINDOW_SIZE,
        MIN_WINDOW_SIZE,
        new WindowSizeValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Define the group_by option for Top N queries to group queries.
     */
    public static final Setting<String> TOP_N_QUERIES_GROUP_BY = Setting.simpleString(
        TOP_N_QUERIES_GROUPING_SETTING_PREFIX + ".group_by",
        DEFAULT_GROUPING_TYPE.getValue(),
        new GroupByValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Define the max_groups_excluding_topn option for Top N queries to group queries.
     */
    public static final Setting<Integer> TOP_N_QUERIES_MAX_GROUPS_EXCLUDING_N = Setting.intSetting(
        TOP_N_QUERIES_GROUPING_SETTING_PREFIX + ".max_groups_excluding_topn",
        DEFAULT_GROUPS_EXCLUDING_TOPN_LIMIT,
        0,
        MAX_GROUPS_EXCLUDING_TOPN_LIMIT,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> TOP_N_QUERIES_GROUPING_FIELD_NAME = Setting.boolSetting(
        TOP_N_QUERIES_GROUPING_SETTING_PREFIX + ".attributes.field_name",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    public static final Setting<Boolean> TOP_N_QUERIES_GROUPING_FIELD_TYPE = Setting.boolSetting(
        TOP_N_QUERIES_GROUPING_SETTING_PREFIX + ".attributes.field_type",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Boolean setting for enabling top queries by cpu.
     */
    public static final Setting<Boolean> TOP_N_CPU_QUERIES_ENABLED = Setting.boolSetting(
        TOP_N_CPU_QUERIES_PREFIX + ".enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Int setting to define the top n size for top queries by cpu.
     */
    public static final Setting<Integer> TOP_N_CPU_QUERIES_SIZE = Setting.intSetting(
        TOP_N_CPU_QUERIES_PREFIX + ".top_n_size",
        DEFAULT_TOP_N_SIZE,
        1,
        MAX_N_SIZE,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Time setting to define the window size in seconds for top queries by cpu.
     */
    public static final Setting<TimeValue> TOP_N_CPU_QUERIES_WINDOW_SIZE = Setting.timeSetting(
        TOP_N_CPU_QUERIES_PREFIX + ".window_size",
        DEFAULT_WINDOW_SIZE,
        MIN_WINDOW_SIZE,
        new WindowSizeValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Boolean setting for enabling top queries by memory.
     */
    public static final Setting<Boolean> TOP_N_MEMORY_QUERIES_ENABLED = Setting.boolSetting(
        TOP_N_MEMORY_QUERIES_PREFIX + ".enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Int setting to define the top n size for top queries by memory.
     */
    public static final Setting<Integer> TOP_N_MEMORY_QUERIES_SIZE = Setting.intSetting(
        TOP_N_MEMORY_QUERIES_PREFIX + ".top_n_size",
        DEFAULT_TOP_N_SIZE,
        1,
        MAX_N_SIZE,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Time setting to define the window size in seconds for top queries by memory.
     */
    public static final Setting<TimeValue> TOP_N_MEMORY_QUERIES_WINDOW_SIZE = Setting.timeSetting(
        TOP_N_MEMORY_QUERIES_PREFIX + ".window_size",
        DEFAULT_WINDOW_SIZE,
        MIN_WINDOW_SIZE,
        new WindowSizeValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Config key for exporter type
     */
    public static final String EXPORTER_TYPE = "type";
    /**
     * Settings and defaults for top queries exporters
     */
    private static final String TOP_N_QUERIES_EXPORTER_PREFIX = TOP_N_QUERIES_SETTING_PREFIX + ".exporter";
    /**
     * Index name prefix for top queries indices
     */
    public static final String TOP_QUERIES_INDEX_PREFIX = "top_queries";

    /**
     * Date format pattern for top queries indices
     */
    public static final String INDEX_DATE_FORMAT_PATTERN = "yyyy.MM.dd";

    /**
     * Default index pattern of top n queries
     */
    public static final String DEFAULT_TOP_N_QUERIES_INDEX_PATTERN = "'" + TOP_QUERIES_INDEX_PREFIX + "-'" + INDEX_DATE_FORMAT_PATTERN;
    /**
     * Default exporter type of top queries
     */
    public static final String DEFAULT_TOP_QUERIES_EXPORTER_TYPE = SinkType.LOCAL_INDEX.toString();
    /**
     * Default Top N local indices retention period in days
     */
    public static final int DEFAULT_DELETE_AFTER_VALUE = 7;
    /**
     * Minimum Top N local indices retention period in days
     */
    public static final int MIN_DELETE_AFTER_VALUE = 0;
    /**
     * Maximum Top N local indices retention period in days
     */
    public static final int MAX_DELETE_AFTER_VALUE = 180;

    /**
     * Setting for Top N local indices retention period
     * <p>
     * Note: This setting is only applicable when sink type is "local_index"
     * and it applies to exporters of all metric types
     */
    public static final Setting<Integer> TOP_N_EXPORTER_DELETE_AFTER = Setting.intSetting(
        TOP_N_QUERIES_EXPORTER_PREFIX + ".delete_after_days",
        DEFAULT_DELETE_AFTER_VALUE,
        MIN_DELETE_AFTER_VALUE,
        MAX_DELETE_AFTER_VALUE,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Settings for the top n queries exporter
     */
    public static final Setting<String> TOP_N_EXPORTER_TYPE = Setting.simpleString(
        TOP_N_QUERIES_EXPORTER_PREFIX + ".type",
        DEFAULT_TOP_QUERIES_EXPORTER_TYPE,
        new ExporterTypeValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Remote repository exporter settings
     */
    public static final Setting<String> REMOTE_EXPORTER_REPOSITORY = Setting.simpleString(
        TOP_N_QUERIES_EXPORTER_PREFIX + ".remote.repository",
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<String> REMOTE_EXPORTER_PATH = Setting.simpleString(
        TOP_N_QUERIES_EXPORTER_PREFIX + ".remote.path",
        "query-insights",
        new RemoteExporterPathValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> REMOTE_EXPORTER_ENABLED = Setting.boolSetting(
        TOP_N_QUERIES_EXPORTER_PREFIX + ".remote.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Settings for the list of indices that excluded from top queries.
     */
    public static final Setting<List<String>> TOP_N_QUERIES_EXCLUDED_INDICES = Setting.listSetting(
        TOP_N_QUERIES_SETTING_PREFIX + ".excluded_indices",
        Collections.emptyList(),
        Function.identity(),
        new ExcludedIndicesValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Index pattern glob for matching top query indices
     */
    public static final String TOP_QUERIES_INDEX_PATTERN_GLOB = TOP_QUERIES_INDEX_PREFIX + "-*";

    /**
     * Default maximum source length before truncation (in characters)
     */
    public static final int DEFAULT_MAX_SOURCE_LENGTH = 524288; // 1MB
    /**
     * Maximum allowed source length (in characters)
     */
    public static final int MAX_SOURCE_LENGTH = Integer.MAX_VALUE;

    /**
     * Setting for maximum source length before truncation.
     * The value is measured in characters.
     */
    public static final Setting<Integer> TOP_N_QUERIES_MAX_SOURCE_LENGTH = Setting.intSetting(
        TOP_N_QUERIES_SETTING_PREFIX + ".max_source_length",
        DEFAULT_MAX_SOURCE_LENGTH,
        0, // Empty source
        MAX_SOURCE_LENGTH,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Default filter by mode for top queries RBAC filtering
     */
    public static final String DEFAULT_FILTER_BY_MODE = "none";

    /**
     * Setting for RBAC filter mode on top queries API.
     * Valid values: none, username, backend_roles
     */
    public static final Setting<String> TOP_N_QUERIES_FILTER_BY_MODE = Setting.simpleString(
        TOP_N_QUERIES_SETTING_PREFIX + ".filter_by_mode",
        DEFAULT_FILTER_BY_MODE,
        new FilterByModeValidator(),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Recommendation Engine Settings
     */

    /**
     * Base URI for recommendations
     */
    public static final String RECOMMENDATIONS_BASE_URI = PLUGINS_BASE_URI + "/recommendations";

    /**
     * Setting prefix for recommendations
     */
    public static final String RECOMMENDATIONS_SETTING_PREFIX = "search.insights.recommendations";

    /**
     * Setting to enable/disable the recommendation engine
     */
    public static final Setting<Boolean> RECOMMENDATIONS_ENABLED = Setting.boolSetting(
        RECOMMENDATIONS_SETTING_PREFIX + ".enabled",
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Setting for minimum confidence threshold to show recommendations
     * Recommendations with confidence below this threshold will not be shown
     */
    public static final Setting<Double> RECOMMENDATIONS_MIN_CONFIDENCE = Setting.doubleSetting(
        RECOMMENDATIONS_SETTING_PREFIX + ".min_confidence",
        0.5,
        0.0,
        1.0,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Setting for maximum number of recommendations to return per query
     */
    public static final Setting<Integer> RECOMMENDATIONS_MAX_COUNT = Setting.intSetting(
        RECOMMENDATIONS_SETTING_PREFIX + ".max_count",
        10,
        1,
        100,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Setting to enable/disable specific rules (comma-separated list of rule IDs)
     * Empty list means all rules are enabled
     */
    public static final Setting<List<String>> RECOMMENDATIONS_ENABLED_RULES = Setting.listSetting(
        RECOMMENDATIONS_SETTING_PREFIX + ".enabled_rules",
        Collections.emptyList(),
        Function.identity(),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Get the enabled setting based on type
     * @param type MetricType
     * @return enabled setting
     */
    public static Setting<Boolean> getTopNEnabledSetting(MetricType type) {
        switch (type) {
            case CPU:
                return TOP_N_CPU_QUERIES_ENABLED;
            case MEMORY:
                return TOP_N_MEMORY_QUERIES_ENABLED;
            default:
                return TOP_N_LATENCY_QUERIES_ENABLED;
        }
    }

    /**
     * Get the top n size setting based on type
     * @param type MetricType
     * @return top n size setting
     */
    public static Setting<Integer> getTopNSizeSetting(MetricType type) {
        switch (type) {
            case CPU:
                return TOP_N_CPU_QUERIES_SIZE;
            case MEMORY:
                return TOP_N_MEMORY_QUERIES_SIZE;
            default:
                return TOP_N_LATENCY_QUERIES_SIZE;
        }
    }

    /**
     * Get the window size setting based on type
     * @param type MetricType
     * @return top n queries window size setting
     */
    public static Setting<TimeValue> getTopNWindowSizeSetting(MetricType type) {
        switch (type) {
            case CPU:
                return TOP_N_CPU_QUERIES_WINDOW_SIZE;
            case MEMORY:
                return TOP_N_MEMORY_QUERIES_WINDOW_SIZE;
            default:
                return TOP_N_LATENCY_QUERIES_WINDOW_SIZE;
        }
    }

    /**
     * Default constructor
     */
    public QueryInsightsSettings() {}

    /**
     * Validates the Query Insights window_size value.
     * Ensures the value is a valid window size (a recognized minute value or a multiple of 1 hour).
     */
    static final class WindowSizeValidator implements Setting.Validator<TimeValue> {
        @Override
        public void validate(TimeValue windowSize) {
            if (windowSize.compareTo(MAX_WINDOW_SIZE) > 0) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "Window size setting should be between [%s, %s], was (%s)",
                        MIN_WINDOW_SIZE,
                        MAX_WINDOW_SIZE,
                        windowSize
                    )
                );
            }
            if (!(VALID_WINDOW_SIZES_IN_MINUTES.contains(windowSize) || windowSize.getMinutes() % 60 == 0)) {
                throw new IllegalArgumentException(
                    String.format(
                        Locale.ROOT,
                        "Window size should be a multiple of 1 hour, or one of %s, was (%s)",
                        VALID_WINDOW_SIZES_IN_MINUTES,
                        windowSize
                    )
                );
            }
        }
    }

    /**
     * Validates the Query Insights group_by value.
     */
    static final class GroupByValidator implements Setting.Validator<String> {
        @Override
        public void validate(String value) {
            GroupingType.getGroupingTypeFromSettingAndValidate(value);
        }
    }

    /**
     * Validates the Query Insights excluded_indices values.
     */
    public static final class ExcludedIndicesValidator implements Setting.Validator<List<String>> {
        @Override
        public void validate(List<String> excludedIndices) {
            for (String index : excludedIndices) {
                if (index == null) {
                    throw new IllegalArgumentException("Excluded index name cannot be null.");
                }
                if (index.isBlank()) {
                    throw new IllegalArgumentException("Excluded index name cannot be blank.");
                }
                if (index.chars().anyMatch(Character::isUpperCase)) {
                    throw new IllegalArgumentException("Index name must be lowercase.");
                }
            }
        }
    }

    /**
     * Validates the Query Insights exporter type value.
     */
    static final class ExporterTypeValidator implements Setting.Validator<String> {
        @Override
        public void validate(String value) {
            // An empty or blank value must be rejected here: the update consumer and node startup both call
            // SinkType.parse, which throws on it while cluster state is being applied.
            if (value == null) {
                return;
            }
            try {
                SinkType.parse(value);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                    String.format(Locale.ROOT, "Invalid exporter type [%s], type should be one of %s", value, SinkType.allSinkTypes())
                );
            }
        }
    }

    /**
     * Validates the Query Insights remote exporter base path.
     * <p>
     * This runs at settings-validation time so an invalid path is rejected with a 400 on the
     * update request, instead of throwing while cluster state is being applied.
     */
    static final class RemoteExporterPathValidator implements Setting.Validator<String> {
        @Override
        public void validate(String value) {
            RemoteRepositoryExporter.validateBasePath(value);
        }
    }

    /**
     * Validates the Query Insights filter_by_mode value.
     */
    static final class FilterByModeValidator implements Setting.Validator<String> {
        @Override
        public void validate(String value) {
            FilterByMode.fromString(value);
        }
    }
}
