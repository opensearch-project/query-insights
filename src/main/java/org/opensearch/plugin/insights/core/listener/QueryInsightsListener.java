/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.core.listener;

import static org.opensearch.plugin.insights.rules.model.SearchQueryRecord.DEFAULT_TOP_N_QUERY_MAP;
import static org.opensearch.plugin.insights.settings.QueryCategorizationSettings.SEARCH_QUERY_METRICS_ENABLED_SETTING;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_EXCLUDED_INDICES;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_GROUPING_FIELD_NAME;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_GROUPING_FIELD_TYPE;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_GROUP_BY;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_MAX_GROUPS_EXCLUDING_N;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_MAX_SOURCE_LENGTH;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.getTopNEnabledSetting;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.getTopNSizeSetting;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.getTopNWindowSizeSetting;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.SearchPhaseContext;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchRequestContext;
import org.opensearch.action.search.SearchRequestOperationsListener;
import org.opensearch.action.search.SearchTask;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.inject.Inject;
import org.opensearch.core.index.Index;
import org.opensearch.core.tasks.resourcetracker.TaskResourceInfo;
import org.opensearch.plugin.insights.core.auth.UserPrincipalContext;
import org.opensearch.plugin.insights.core.metrics.OperationalMetric;
import org.opensearch.plugin.insights.core.metrics.OperationalMetricsCounter;
import org.opensearch.plugin.insights.core.service.FinishedQueriesCache;
import org.opensearch.plugin.insights.core.service.QueryInsightsService;
import org.opensearch.plugin.insights.core.service.TopQueriesService;
import org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator;
import org.opensearch.plugin.insights.rules.model.Attribute;
import org.opensearch.plugin.insights.rules.model.Measurement;
import org.opensearch.plugin.insights.rules.model.MetricType;
import org.opensearch.plugin.insights.rules.model.SearchQueryRecord;
import org.opensearch.plugin.insights.settings.QueryInsightsSettings;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;

/**
 * The listener for query insights services.
 * It forwards query-related data to the appropriate query insights stores,
 * either for each request or for each phase.
 */
public final class QueryInsightsListener extends SearchRequestOperationsListener {

    private static final Logger log = LogManager.getLogger(QueryInsightsListener.class);

    /**
     * Header the SQL plugin sets on each search a SQL/PPL query runs: {@code <source>:<nodeId>:<taskId>}.
     * The plugins share no classes, so it must match the SQL plugin's name.
     */
    static final String QUERY_INSIGHTS_PARENT_HEADER = "X-Query-Insights-Parent";

    private final QueryInsightsService queryInsightsService;
    private final ClusterService clusterService;
    private boolean groupingFieldNameEnabled;
    private boolean groupingFieldTypeEnabled;
    private final QueryShapeGenerator queryShapeGenerator;
    private Set<Pattern> excludedIndicesPattern;
    private final ThreadPool threadPool;

    /**
     * Constructor for QueryInsightsListener
     *
     * @param clusterService       The Node's cluster service.
     * @param queryInsightsService The topQueriesByLatencyService associated with this listener
     * @param threadPool          The thread pool for principal extraction
     */
    @Inject
    public QueryInsightsListener(
        final ClusterService clusterService,
        final QueryInsightsService queryInsightsService,
        final ThreadPool threadPool
    ) {
        this(clusterService, queryInsightsService, threadPool, false);
    }

    /**
     * Constructor for QueryInsightsListener
     *
     * @param clusterService       The Node's cluster service.
     * @param queryInsightsService The topQueriesByLatencyService associated with this listener
     * @param threadPool          The thread pool for principal extraction
     * @param initiallyEnabled Is the listener initially enabled/disabled
     */
    public QueryInsightsListener(
        final ClusterService clusterService,
        final QueryInsightsService queryInsightsService,
        final ThreadPool threadPool,
        boolean initiallyEnabled
    ) {
        super(initiallyEnabled);
        this.clusterService = clusterService;
        this.queryInsightsService = queryInsightsService;
        this.queryShapeGenerator = new QueryShapeGenerator(clusterService);
        this.threadPool = threadPool;
        queryInsightsService.setQueryShapeGenerator(queryShapeGenerator);

        // Setting endpoints set up for top n queries, including enabling top n queries, window size, and top n size
        // Expected metricTypes are Latency, CPU, and Memory.
        for (MetricType type : MetricType.allMetricTypes()) {
            clusterService.getClusterSettings()
                .addSettingsUpdateConsumer(getTopNEnabledSetting(type), v -> this.setEnableTopQueries(type, v));
            clusterService.getClusterSettings()
                .addSettingsUpdateConsumer(getTopNSizeSetting(type), v -> this.queryInsightsService.setTopNSize(type, v));
            clusterService.getClusterSettings()
                .addSettingsUpdateConsumer(getTopNWindowSizeSetting(type), v -> this.queryInsightsService.setWindowSize(type, v));

            this.setEnableTopQueries(type, clusterService.getClusterSettings().get(getTopNEnabledSetting(type)));
            this.queryInsightsService.setTopNSize(type, clusterService.getClusterSettings().get(getTopNSizeSetting(type)));
            this.queryInsightsService.setWindowSize(type, clusterService.getClusterSettings().get(getTopNWindowSizeSetting(type)));
        }

        // Settings endpoints set for grouping top n queries
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(TOP_N_QUERIES_GROUP_BY, v -> this.queryInsightsService.setGrouping(v));
        this.queryInsightsService.setGrouping(clusterService.getClusterSettings().get(TOP_N_QUERIES_GROUP_BY));

        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(TOP_N_QUERIES_MAX_GROUPS_EXCLUDING_N, v -> this.queryInsightsService.setMaximumGroups(v));
        this.queryInsightsService.setMaximumGroups(clusterService.getClusterSettings().get(TOP_N_QUERIES_MAX_GROUPS_EXCLUDING_N));

        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(QueryInsightsSettings.TOP_N_QUERIES_EXCLUDED_INDICES, this::setExcludedIndices);
        setExcludedIndices(clusterService.getClusterSettings().get(TOP_N_QUERIES_EXCLUDED_INDICES));

        // Internal settings for grouping attributes
        clusterService.getClusterSettings().addSettingsUpdateConsumer(TOP_N_QUERIES_GROUPING_FIELD_NAME, this::setGroupingFieldNameEnabled);
        setGroupingFieldNameEnabled(clusterService.getClusterSettings().get(TOP_N_QUERIES_GROUPING_FIELD_NAME));

        clusterService.getClusterSettings().addSettingsUpdateConsumer(TOP_N_QUERIES_GROUPING_FIELD_TYPE, this::setGroupingFieldTypeEnabled);
        setGroupingFieldTypeEnabled(clusterService.getClusterSettings().get(TOP_N_QUERIES_GROUPING_FIELD_TYPE));

        // Settings endpoints set for search query metrics
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(SEARCH_QUERY_METRICS_ENABLED_SETTING, this::setSearchQueryMetricsEnabled);
        setSearchQueryMetricsEnabled(clusterService.getClusterSettings().get(SEARCH_QUERY_METRICS_ENABLED_SETTING));

        // Setting for max source length
        clusterService.getClusterSettings()
            .addSettingsUpdateConsumer(TOP_N_QUERIES_MAX_SOURCE_LENGTH, this.queryInsightsService::setMaxSourceLength);
        this.queryInsightsService.setMaxSourceLength(clusterService.getClusterSettings().get(TOP_N_QUERIES_MAX_SOURCE_LENGTH));

        // Re-evaluate listener state when the finished cache idle timeout changes (e.g. 0 → 5m enables the cache)
        clusterService.getClusterSettings().addSettingsUpdateConsumer(QueryInsightsSettings.LIVE_QUERIES_CACHE_IDLE_TIMEOUT, v -> {
            queryInsightsService.getFinishedQueriesCache().setIdleTimeout(v.millis());
            updateQueryInsightsState();
        });
    }

    private void setExcludedIndices(List<String> excludedIndices) {
        this.excludedIndicesPattern = excludedIndices.stream()
            .map(index -> index.contains("*") ? index.replace("*", ".*") : index)
            .map(Pattern::compile)
            .collect(Collectors.toSet());
    }

    /**
     * Enable or disable top queries insights collection for {@link MetricType}.
     * This function will enable or disable the corresponding listeners
     * and query insights services.
     *
     * @param metricType {@link MetricType}
     * @param isCurrentMetricEnabled boolean
     */
    public void setEnableTopQueries(final MetricType metricType, final boolean isCurrentMetricEnabled) {
        this.queryInsightsService.enableCollection(metricType, isCurrentMetricEnabled);
        updateQueryInsightsState();
    }

    /**
     * Set search query metrics enabled to enable collection of search query categorization metrics.
     * @param searchQueryMetricsEnabled boolean flag
     */
    public void setSearchQueryMetricsEnabled(boolean searchQueryMetricsEnabled) {
        this.queryInsightsService.enableSearchQueryMetricsFeature(searchQueryMetricsEnabled);
        updateQueryInsightsState();
    }

    public void setGroupingFieldNameEnabled(Boolean fieldNameEnabled) {
        this.groupingFieldNameEnabled = fieldNameEnabled;
    }

    public void setGroupingFieldTypeEnabled(Boolean fieldTypeEnabled) {
        this.groupingFieldTypeEnabled = fieldTypeEnabled;
    }

    /**
     * Update the query insights service state based on the enabled features.
     * If any feature is enabled, it starts the service. If no features are enabled, it stops the service.
     */
    private void updateQueryInsightsState() {
        boolean anyFeatureEnabled = queryInsightsService.isAnyFeatureEnabled();

        if (anyFeatureEnabled && !super.isEnabled()) {
            super.setEnabled(true);
            queryInsightsService.stop(); // Ensures a clean restart
            queryInsightsService.start();
        } else if (!anyFeatureEnabled && super.isEnabled()) {
            super.setEnabled(false);
            queryInsightsService.stop();
        }
    }

    @Override
    public boolean isEnabled() {
        return super.isEnabled();
    }

    @Override
    public void onPhaseStart(SearchPhaseContext context) {
        // Issue 6: Skip user capture when listener is disabled
        if (!isEnabled()) {
            return;
        }
        // Capture user identity at search phase start for live queries
        try {
            if (context.getTask() != null) {
                String taskId = QueryInsightsService.buildLiveQueryTaskKey(clusterService.localNode().getId(), context.getTask().getId());
                // Issue 4: Only capture once per request — skip if already captured for this task
                if (queryInsightsService.getLiveQueryUserInfo(taskId) == null) {
                    UserPrincipalContext ctx = new UserPrincipalContext(threadPool);
                    UserPrincipalContext.UserPrincipalInfo userInfo = ctx.extractUserInfo();
                    if (userInfo != null) {
                        log.debug("Captured user for task {}: {}", taskId, userInfo.getUserName());
                        queryInsightsService.putLiveQueryUserInfo(taskId, userInfo);
                    }
                }
            }
        } catch (Exception e) {
            log.debug("Failed to capture user info in onPhaseStart", e);
        }
    }

    @Override
    public void onPhaseEnd(SearchPhaseContext context, SearchRequestContext searchRequestContext) {}

    @Override
    public void onPhaseFailure(SearchPhaseContext context, Throwable cause) {}

    @Override
    public void onRequestStart(SearchRequestContext searchRequestContext) {}

    @Override
    public void onRequestEnd(final SearchPhaseContext context, final SearchRequestContext searchRequestContext) {
        String recordId = UUID.randomUUID().toString();
        SearchQueryRecord record = constructSearchQueryRecord(context, searchRequestContext, recordId, false);
        addToFinishedCache(context, record);
    }

    @Override
    public void onRequestFailure(final SearchPhaseContext context, final SearchRequestContext searchRequestContext) {
        String recordId = UUID.randomUUID().toString();
        SearchQueryRecord record = constructSearchQueryRecord(context, searchRequestContext, recordId, true);
        addToFinishedCache(context, record);
    }

    private void addToFinishedCache(SearchPhaseContext context, SearchQueryRecord record) {
        // Issue 5: Guard null record early before any other work
        if (record == null) {
            // Still clean up the live query user info entry even when record is null
            if (context.getTask() != null) {
                String taskKey = QueryInsightsService.buildLiveQueryTaskKey(clusterService.localNode().getId(), context.getTask().getId());
                queryInsightsService.removeLiveQueryUserInfo(taskKey);
            }
            return;
        }
        try {
            UserPrincipalContext.UserPrincipalInfo cachedUser = null;
            // Clean up live query user map and retrieve cached user info
            if (context.getTask() != null) {
                String taskKey = QueryInsightsService.buildLiveQueryTaskKey(clusterService.localNode().getId(), context.getTask().getId());
                cachedUser = queryInsightsService.getLiveQueryUserInfo(taskKey);
                queryInsightsService.removeLiveQueryUserInfo(taskKey);
            }
            // Populate user info on record (prefer cached identity captured at phase start)
            if (cachedUser != null) {
                if (cachedUser.getUserName() != null) {
                    record.addAttribute(Attribute.USERNAME, cachedUser.getUserName());
                }
                if (cachedUser.getRoles() != null && !cachedUser.getRoles().isEmpty()) {
                    record.addAttribute(Attribute.USER_ROLES, cachedUser.getRoles().toArray(new String[0]));
                }
                if (cachedUser.getBackendRoles() != null && !cachedUser.getBackendRoles().isEmpty()) {
                    record.addAttribute(Attribute.BACKEND_ROLES, cachedUser.getBackendRoles().toArray(new String[0]));
                }
            } else {
                // Fallback: extract from thread context (may be stale on failure paths)
                TopQueriesService.setUserInfo(record);
            }
            FinishedQueriesCache cache = queryInsightsService.getFinishedQueriesCache();
            if (cache == null || context.getTask() == null) return;
            cache.capture(record, context.getTask().getId());
        } catch (Exception e) {
            log.debug("Failed to capture finished query into cache", e);
        }
    }

    private boolean skipSearchRequest(final SearchRequestContext searchRequestContext) {
        // Skip profile queries
        if (Optional.ofNullable(searchRequestContext)
            .map(SearchRequestContext::getRequest)
            .map(SearchRequest::source)
            .map(SearchSourceBuilder::profile)
            .orElse(false)) {
            return true;
        }
        // Skip local index reader requests
        String[] searchIndices = searchRequestContext.getRequest().indices();
        if (searchIndices != null
            && searchIndices.length > 0
            && Arrays.stream(searchIndices).allMatch(index -> index.contains(QueryInsightsSettings.TOP_QUERIES_INDEX_PREFIX))) {
            return true;
        }
        return false;
    }

    /** Whether the search read an index that {@code excluded_indices} names. */
    private boolean readsExcludedIndex(final SearchRequestContext searchRequestContext) {
        if (excludedIndicesPattern.isEmpty()) {
            return false;
        }

        return Optional.ofNullable(searchRequestContext)
            .map(SearchRequestContext::getSuccessfulSearchShardIndices)
            .map(indices -> indices.stream().map(Index::getName).anyMatch(this::matchedExcludedIndices))
            .orElse(false);
    }

    /**
     * The marker of the SQL/PPL query on this node that ran this search, or {@code null} if no such
     * query did. Without the security plugin, the header travels with a cross-cluster search, so the
     * remote cluster sees another cluster's marker. That search is recorded there as a DSL search.
     */
    private String parentMarkerOf(final SearchPhaseContext context) {
        final String marker = context == null || context.getTask() == null
            ? null
            : context.getTask().getHeader(QUERY_INSIGHTS_PARENT_HEADER);
        return isOfAQueryOnThisNode(marker) ? marker : null;
    }

    /**
     * Whether a marker, {@code <source>:<nodeId>:<taskId>}, names a query this node runs. The query's
     * searches are coordinated on its node, which reports it to this one.
     */
    private boolean isOfAQueryOnThisNode(final String marker) {
        if (marker == null || marker.isEmpty()) {
            return false;
        }
        final String[] parts = marker.split(":", -1);
        return parts.length == 3 && parts[1].equals(clusterService.localNode().getId());
    }

    /**
     * A SQL/PPL query opens a point in time for each index it reads in batches. Creating one goes
     * through the search phases but isn't one of the query's searches, so it isn't recorded. Its task
     * carries no headers, so the query's marker is read from the thread context. A point in time
     * created on its own is recorded as before.
     */
    private boolean isPointInTimeCreationOfAQuery(final SearchPhaseContext context) {
        if (context == null || context.getTask() == null || !CreatePitAction.NAME.equals(context.getTask().getAction())) {
            return false;
        }
        final String marker = threadPool == null ? null : threadPool.getThreadContext().getHeader(QUERY_INSIGHTS_PARENT_HEADER);
        return isOfAQueryOnThisNode(marker);
    }

    private boolean matchedExcludedIndices(String indexName) {
        if (indexName == null || excludedIndicesPattern == null) {
            return false;
        }
        return excludedIndicesPattern.stream().anyMatch(pattern -> pattern.matcher(indexName).matches());
    }

    private SearchQueryRecord constructSearchQueryRecord(
        final SearchPhaseContext context,
        final SearchRequestContext searchRequestContext,
        final String recordId,
        final boolean failed
    ) {
        if (skipSearchRequest(searchRequestContext) || isPointInTimeCreationOfAQuery(context)) {
            return null;
        }
        final String parentMarker = parentMarkerOf(context);
        if (readsExcludedIndex(searchRequestContext)) {
            // A SQL/PPL query that reads an excluded index is left out as a whole, as a DSL search is.
            if (parentMarker != null) {
                queryInsightsService.excludeQuery(parentMarker);
            }
            return null;
        }

        SearchTask searchTask = context.getTask();
        List<TaskResourceInfo> tasksResourceUsages = searchRequestContext.getPhaseResourceUsage();
        tasksResourceUsages.add(
            new TaskResourceInfo(
                searchTask.getAction(),
                searchTask.getId(),
                searchTask.getParentTaskId().getId(),
                clusterService.localNode().getId(),
                searchTask.getTotalResourceStats()
            )
        );

        final SearchRequest request = context.getRequest();

        try {
            Map<MetricType, Measurement> measurements = new HashMap<>();
            measurements.put(
                MetricType.LATENCY,
                new Measurement(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - searchRequestContext.getAbsoluteStartNanos()))
            );
            measurements.put(
                MetricType.CPU,
                new Measurement(
                    tasksResourceUsages.stream().map(a -> a.getTaskResourceUsage().getCpuTimeInNanos()).mapToLong(Long::longValue).sum()
                )
            );
            measurements.put(
                MetricType.MEMORY,
                new Measurement(
                    tasksResourceUsages.stream().map(a -> a.getTaskResourceUsage().getMemoryInBytes()).mapToLong(Long::longValue).sum()
                )
            );

            Map<Attribute, Object> attributes = new HashMap<>();
            attributes.put(Attribute.SEARCH_TYPE, request.searchType().toString().toLowerCase(Locale.ROOT));
            attributes.put(Attribute.TOTAL_SHARDS, context.getNumShards());
            attributes.put(Attribute.INDICES, request.indices());
            attributes.put(Attribute.PHASE_LATENCY_MAP, searchRequestContext.phaseTookMap());
            attributes.put(Attribute.TASK_RESOURCE_USAGES, tasksResourceUsages);
            attributes.put(Attribute.GROUP_BY, QueryInsightsSettings.DEFAULT_GROUPING_TYPE);
            attributes.put(Attribute.NODE_ID, clusterService.localNode().getId());
            attributes.put(Attribute.TOP_N_QUERY, new HashMap<>(DEFAULT_TOP_N_QUERY_MAP));
            attributes.put(Attribute.WLM_GROUP_ID, searchTask.getWorkloadGroupId());
            attributes.put(Attribute.FAILED, failed);
            // A cancelled search usually fails, but it can also end with partial results.
            attributes.put(Attribute.IS_CANCELLED, searchTask.isCancelled());
            if (queryInsightsService.isGroupingEnabled() || log.isTraceEnabled()) {
                // Generate the query shape only if grouping is enabled or trace logging is enabled
                final String queryShape = queryShapeGenerator.buildShape(
                    request.source(),
                    groupingFieldNameEnabled,
                    groupingFieldTypeEnabled,
                    searchRequestContext.getSuccessfulSearchShardIndices()
                );

                // Print the query shape if tracer is enabled
                if (log.isTraceEnabled()) {
                    log.trace("Query Shape:\n{}", queryShape);
                }

                // Add hashcode attribute when grouping is enabled
                if (queryInsightsService.isGroupingEnabled()) {
                    String hashcode = queryShapeGenerator.getShapeHashCodeAsString(queryShape);
                    attributes.put(Attribute.QUERY_GROUP_HASHCODE, hashcode);
                }
            }

            Map<String, Object> labels = new HashMap<>();
            // Retrieve user provided label if exists
            String userProvidedLabel = context.getTask().getHeader(Task.X_OPAQUE_ID);
            if (userProvidedLabel != null) {
                labels.put(Task.X_OPAQUE_ID, userProvidedLabel);
            }
            attributes.put(Attribute.LABELS, labels);

            UserPrincipalContext userPrincipalContext = threadPool != null ? new UserPrincipalContext(threadPool) : null;

            // construct SearchQueryRecord from attributes and measurements
            SearchQueryRecord record = new SearchQueryRecord(
                request.getOrCreateAbsoluteStartMillis(),
                measurements,
                attributes,
                request.source(),
                userPrincipalContext,
                recordId
            );
            record.setStreaming(searchRequestContext.isStreamingRequest());
            // A search run by a SQL/PPL query goes into that query's record, by its marker. It isn't
            // ranked or listed as a finished query on its own.
            if (parentMarker != null) {
                queryInsightsService.addChildSearch(parentMarker, record);
                return null;
            }
            queryInsightsService.addRecord(record);
            return record;
        } catch (Exception e) {
            OperationalMetricsCounter.getInstance().incrementCounter(OperationalMetric.DATA_INGEST_EXCEPTIONS);
            log.error(String.format(Locale.ROOT, "fail to ingest query insight data, error: %s", e));
            return null;
        }
    }

}
