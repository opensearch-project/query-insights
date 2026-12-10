/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.core.listener;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.plugin.insights.settings.QueryInsightsSettings.TOP_N_QUERIES_EXCLUDED_INDICES;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.search.CreatePitAction;
import org.opensearch.action.search.SearchPhaseContext;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchRequestContext;
import org.opensearch.action.search.SearchTask;
import org.opensearch.action.search.SearchType;
import org.opensearch.action.support.replication.ClusterStateCreationUtils;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.index.Index;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.plugin.insights.QueryInsightsTestUtils;
import org.opensearch.plugin.insights.core.service.FinishedQueriesCache;
import org.opensearch.plugin.insights.core.service.QueryInsightsService;
import org.opensearch.plugin.insights.core.service.TopQueriesService;
import org.opensearch.plugin.insights.rules.model.Attribute;
import org.opensearch.plugin.insights.rules.model.FinishedQueryRecord;
import org.opensearch.plugin.insights.rules.model.MetricType;
import org.opensearch.plugin.insights.rules.model.SearchQueryRecord;
import org.opensearch.plugin.insights.settings.QueryInsightsSettings;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.aggregations.support.ValueType;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;

/**
 * Unit Tests for {@link QueryInsightsListener}.
 */
public class QueryInsightsListenerTests extends OpenSearchTestCase {
    private final SearchRequestContext searchRequestContext = mock(SearchRequestContext.class);
    private final SearchPhaseContext searchPhaseContext = mock(SearchPhaseContext.class);
    private final SearchRequest searchRequest = mock(SearchRequest.class);
    private final QueryInsightsService queryInsightsService = mock(QueryInsightsService.class);
    private final TopQueriesService topQueriesService = mock(TopQueriesService.class);
    private final ThreadPool threadPool = new TestThreadPool("QueryInsightsThreadPool");
    private ClusterService clusterService;
    private final String WILDCARD_EXCLUDED_PREFIX = "wildcard-excluded-";
    private final List<String> EXCLUDED_INDICES = List.of("first-excluded-index", "second-excluded-index", WILDCARD_EXCLUDED_PREFIX + "*");

    @Before
    public void setup() {
        Settings.Builder settingsBuilder = Settings.builder();
        Settings settings = settingsBuilder.putList(TOP_N_QUERIES_EXCLUDED_INDICES.getKey(), EXCLUDED_INDICES).build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        QueryInsightsTestUtils.registerAllQueryInsightsSettings(clusterSettings);
        ClusterState state = ClusterStateCreationUtils.stateWithActivePrimary("test", true, 1 + randomInt(3), randomInt(2));
        clusterService = ClusterServiceUtils.createClusterService(threadPool, state.getNodes().getLocalNode(), clusterSettings);
        ClusterServiceUtils.setState(clusterService, state);
        when(queryInsightsService.isCollectionEnabled(MetricType.LATENCY)).thenReturn(true);
        when(queryInsightsService.isTopNFeatureEnabled()).thenReturn(true);
        when(queryInsightsService.getTopQueriesService(MetricType.LATENCY)).thenReturn(topQueriesService);
        when(searchRequestContext.getRequest()).thenReturn(searchRequest);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadPool.getThreadContext().setHeaders(new Tuple<>(Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel"), new HashMap<>()));
    }

    @Override
    public void tearDown() throws Exception {
        IOUtils.close(clusterService);
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        super.tearDown();
    }

    @SuppressWarnings("unchecked")
    public void testOnRequestEnd() throws InterruptedException {
        Long timestamp = System.currentTimeMillis() - 100L;
        SearchType searchType = SearchType.QUERY_THEN_FETCH;

        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchSourceBuilder.aggregation(new TermsAggregationBuilder("agg1").userValueTypeHint(ValueType.STRING).field("type.keyword"));
        searchSourceBuilder.size(0);
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );

        String[] indices = new String[] { "index-1", "index-2" };

        Map<String, Long> phaseLatencyMap = new HashMap<>();
        phaseLatencyMap.put("expand", 0L);
        phaseLatencyMap.put("query", 20L);
        phaseLatencyMap.put("fetch", 1L);

        int numberOfShards = 10;

        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);

        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(timestamp);
        when(searchRequest.searchType()).thenReturn(searchType);
        when(searchRequest.source()).thenReturn(searchSourceBuilder);
        when(searchRequest.indices()).thenReturn(indices);
        when(searchRequestContext.phaseTookMap()).thenReturn(phaseLatencyMap);
        when(searchRequestContext.isStreamingRequest()).thenReturn(true);
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(numberOfShards);
        when(searchPhaseContext.getTask()).thenReturn(task);
        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);

        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord generatedRecord = captor.getValue();
        assertEquals(timestamp.longValue(), generatedRecord.getTimestamp());
        assertEquals(numberOfShards, generatedRecord.getAttributes().get(Attribute.TOTAL_SHARDS));
        assertEquals(searchType.toString().toLowerCase(Locale.ROOT), generatedRecord.getAttributes().get(Attribute.SEARCH_TYPE));
        assertTrue(generatedRecord.isStreaming());
        // SOURCE attribute should be null initially (set asynchronously in drainRecords)
        assertNull(generatedRecord.getAttributes().get(Attribute.SOURCE));
        // But SearchSourceBuilder should be available for async processing
        assertEquals(searchSourceBuilder.toString(), generatedRecord.getSearchSourceBuilder().toString());
        Map<String, String> labels = (Map<String, String>) generatedRecord.getAttributes().get(Attribute.LABELS);
        assertEquals("userLabel", labels.get(Task.X_OPAQUE_ID));
        assertEquals(false, generatedRecord.getAttributes().get(Attribute.FAILED));
        assertEquals(false, generatedRecord.getAttributes().get(Attribute.IS_CANCELLED));
    }

    /** Stubs the search phase context for creating a point in time on one index. */
    private void createPointInTimeContext() {
        SearchTask task = new SearchTask(7, "transport", CreatePitAction.NAME, () -> "create pit", TaskId.EMPTY_TASK_ID, Map.of());
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequest.indices()).thenReturn(new String[] { "qibig_scan" });
        when(searchRequestContext.phaseTookMap()).thenReturn(Map.of("create_pit", 0L));
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(1);
        when(searchPhaseContext.getTask()).thenReturn(task);
    }

    public void testAPointInTimeAPplQueryCreatesIsNotRecorded() {
        // A SQL/PPL query opens one for each index it reads in batches; it runs the create_pit phase only.
        createPointInTimeContext();
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);

        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            // The point in time's task has no headers; the query's marker is in the thread context.
            threadPool.getThreadContext().putHeader(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, localMarker());
            queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
            queryInsightsListener.onRequestFailure(searchPhaseContext, searchRequestContext);
        }

        verify(queryInsightsService, never()).addRecord(any());
        verify(queryInsightsService, never()).addChildSearch(any(), any());
        // Its identity, captured as for any search, is still let go.
        String taskKey = QueryInsightsService.buildLiveQueryTaskKey(clusterService.localNode().getId(), 7);
        verify(queryInsightsService, times(2)).removeLiveQueryUserInfo(taskKey);
    }

    public void testAPointInTimeCreatedOnItsOwnIsRecorded() {
        createPointInTimeContext();
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);

        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testSearchOfAPplQueryGoesToItsQuery() {
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, localMarker())
        );
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder().size(100));
        when(searchRequest.indices()).thenReturn(new String[] { "logs" });
        when(searchRequestContext.phaseTookMap()).thenReturn(new HashMap<>());
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(1);
        when(searchPhaseContext.getTask()).thenReturn(task);
        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);

        // As in production, the marker is in the thread context too, not only on the search's task. Only
        // the point in time check's action test keeps this search from being taken for a point in time.
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, localMarker());
            new QueryInsightsListener(clusterService, queryInsightsService, threadPool).onRequestEnd(
                searchPhaseContext,
                searchRequestContext
            );
        }

        // It's held for the PPL query's record, not ranked or listed as a finished query on its own.
        verify(queryInsightsService, times(1)).addChildSearch(eq(localMarker()), captor.capture());
        verify(queryInsightsService, never()).addRecord(any());
        verify(queryInsightsService, never()).getFinishedQueriesCache();
        assertArrayEquals(new String[] { "logs" }, (String[]) captor.getValue().getAttributes().get(Attribute.INDICES));
        // Its identity, captured as for any search, is still let go.
        String taskKey = QueryInsightsService.buildLiveQueryTaskKey(clusterService.localNode().getId(), 0);
        verify(queryInsightsService, times(1)).removeLiveQueryUserInfo(taskKey);
    }

    @SuppressWarnings("unchecked")
    public void testOnRequestFailure() {
        Long timestamp = System.currentTimeMillis() - 100L;
        SearchType searchType = SearchType.QUERY_THEN_FETCH;

        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchSourceBuilder.size(0);
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );

        String[] indices = new String[] { "index-1", "index-2" };
        Map<String, Long> phaseLatencyMap = new HashMap<>();
        phaseLatencyMap.put("query", 20L);

        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);

        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(timestamp);
        when(searchRequest.searchType()).thenReturn(searchType);
        when(searchRequest.source()).thenReturn(searchSourceBuilder);
        when(searchRequest.indices()).thenReturn(indices);
        when(searchRequestContext.phaseTookMap()).thenReturn(phaseLatencyMap);
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(10);
        when(searchPhaseContext.getTask()).thenReturn(task);

        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);

        queryInsightsListener.onRequestFailure(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord generatedRecord = captor.getValue();
        assertEquals(true, generatedRecord.getAttributes().get(Attribute.FAILED));
        // A search that failed for another reason isn't a cancelled one.
        assertEquals(false, generatedRecord.getAttributes().get(Attribute.IS_CANCELLED));
    }

    public void testACancelledSearchThatFailsIsTaggedCancelled() {
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();
        searchPhaseContext.getTask().cancel("by user request");
        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);

        queryInsightsListener.onRequestFailure(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord generatedRecord = captor.getValue();
        assertEquals(true, generatedRecord.getAttributes().get(Attribute.IS_CANCELLED));
        assertEquals(true, generatedRecord.getAttributes().get(Attribute.FAILED));
        assertTrue(generatedRecord.isCancelled());
    }

    public void testACancelledSearchThatReturnsPartialResultsIsTaggedCancelled() {
        // The shards that had answered before the cancellation can still make up a response.
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();
        searchPhaseContext.getTask().cancel("by user request");
        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);

        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord generatedRecord = captor.getValue();
        assertEquals(true, generatedRecord.getAttributes().get(Attribute.IS_CANCELLED));
        assertEquals(false, generatedRecord.getAttributes().get(Attribute.FAILED));
    }

    public void testACancelledSearchIsListedAsCancelledInFinishedQueries() {
        FinishedQueriesCache cache = new FinishedQueriesCache(clusterService, threadPool);
        cache.activate();
        when(queryInsightsService.getFinishedQueriesCache()).thenReturn(cache);
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();
        searchPhaseContext.getTask().cancel("by user request");

        queryInsightsListener.onRequestFailure(searchPhaseContext, searchRequestContext);

        List<FinishedQueryRecord> finished = cache.getFinishedQueriesIfActive();
        assertEquals(1, finished.size());
        // Before the listener set the attribute, the cache listed it as "failed".
        assertEquals("cancelled", finished.get(0).getStatus());
        cache.stop();
    }

    public void testConcurrentOnRequestEnd() throws InterruptedException {
        Long timestamp = System.currentTimeMillis() - 100L;
        SearchType searchType = SearchType.QUERY_THEN_FETCH;

        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
        searchSourceBuilder.aggregation(new TermsAggregationBuilder("agg1").userValueTypeHint(ValueType.STRING).field("type.keyword"));
        searchSourceBuilder.size(0);
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );

        String[] indices = new String[] { "index-1", "index-2" };

        Map<String, Long> phaseLatencyMap = new HashMap<>();
        phaseLatencyMap.put("expand", 0L);
        phaseLatencyMap.put("query", 20L);
        phaseLatencyMap.put("fetch", 1L);

        int numberOfShards = 10;

        final List<QueryInsightsListener> searchListenersList = new ArrayList<>();

        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(timestamp);
        when(searchRequest.searchType()).thenReturn(searchType);
        when(searchRequest.source()).thenReturn(searchSourceBuilder);
        when(searchRequest.indices()).thenReturn(indices);
        when(searchRequestContext.phaseTookMap()).thenReturn(phaseLatencyMap);
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(numberOfShards);
        when(searchPhaseContext.getTask()).thenReturn(task);

        int numRequests = 50;
        Thread[] threads = new Thread[numRequests];
        Phaser phaser = new Phaser(numRequests + 1);
        CountDownLatch countDownLatch = new CountDownLatch(numRequests);

        for (int i = 0; i < numRequests; i++) {
            searchListenersList.add(new QueryInsightsListener(clusterService, queryInsightsService, threadPool));
        }

        for (int i = 0; i < numRequests; i++) {
            int finalI = i;
            threads[i] = new Thread(() -> {
                phaser.arriveAndAwaitAdvance();
                QueryInsightsListener thisListener = searchListenersList.get(finalI);
                thisListener.onRequestEnd(searchPhaseContext, searchRequestContext);
                countDownLatch.countDown();
            });
            threads[i].start();
        }
        phaser.arriveAndAwaitAdvance();
        countDownLatch.await();

        verify(queryInsightsService, times(numRequests)).addRecord(any());
    }

    public void testAllFeatureEnabledDisabled() throws InvocationTargetException, NoSuchMethodException, IllegalAccessException {
        QueryInsightsListener queryInsightsListener;

        // Test case 1
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(true, false),  // Latency enabled, then disabled
            Arrays.asList(false),        // CPU disabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(false)         // Metrics disabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, false);
        assertFalse(queryInsightsListener.isEnabled());  // All metrics are disabled, so QI should be disabled

        // Test case 2
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(false, true),  // Latency disabled, then enabled
            Arrays.asList(false),        // CPU disabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(false)         // Metrics disabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, true);
        assertTrue(queryInsightsListener.isEnabled());  // Latency is enabled, so QI should be enabled

        // Test case 3
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(true, false),  // Latency enabled, then disabled
            Arrays.asList(true),         // CPU enabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(false)         // Metrics disabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, false);
        assertTrue(queryInsightsListener.isEnabled());  // CPU is still enabled, so QI should still be enabled

        // Test case 4
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(false, true),  // Latency disabled, then enabled
            Arrays.asList(true),         // CPU enabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(false)         // Metrics disabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, true);
        assertTrue(queryInsightsListener.isEnabled());  // Latency and CPU is enabled, so QI should be enabled

        // Test case 5
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(true, false),  // Latency enabled, then disabled
            Arrays.asList(true, false),  // CPU enabled, then disabled
            Arrays.asList(false),         // Memory disabled
            Arrays.asList(true)          // Metrics enabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, false);
        queryInsightsListener.setEnableTopQueries(MetricType.CPU, false);
        assertTrue(queryInsightsListener.isEnabled());  // Metrics is still enabled, so QI should still be enabled

        // Test case 6
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(false),        // Latency disabled
            Arrays.asList(false),        // CPU disabled
            Arrays.asList(true, false),  // Memory enabled, then disabled
            Arrays.asList(true)          // Metrics enabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.MEMORY, false);
        assertTrue(queryInsightsListener.isEnabled());  // Metrics is still enabled, so QI should still be enabled

        // Test case 7
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(true, false),  // Latency enabled, then disabled
            Arrays.asList(true, false),  // CPU enabled, then disabled
            Arrays.asList(true, false),  // Memory enabled, then disabled
            Arrays.asList(true)          // Metrics enabled
        );
        queryInsightsListener.setEnableTopQueries(MetricType.LATENCY, false);
        queryInsightsListener.setEnableTopQueries(MetricType.CPU, false);
        queryInsightsListener.setEnableTopQueries(MetricType.MEMORY, false);
        assertTrue(queryInsightsListener.isEnabled());  // Metrics is still enabled, so QI should still be enabled

        // Test case 8
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(true),  // Latency enabled
            Arrays.asList(false),        // CPU disabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(true)         // Metrics enabled then disabled
        );
        queryInsightsListener.setSearchQueryMetricsEnabled(false);
        assertTrue(queryInsightsListener.isEnabled());  // Latency is still enabled, so QI should be enabled

        // Test case 9
        queryInsightsListener = testFeatureEnableDisableSetup(
            Arrays.asList(false),  // Latency disabled
            Arrays.asList(false),        // CPU disabled
            Arrays.asList(false),        // Memory disabled
            Arrays.asList(true, false)   // Metrics enabled then disabled
        );
        queryInsightsListener.setSearchQueryMetricsEnabled(false);
        assertFalse(queryInsightsListener.isEnabled());  // All disabled, so QI should be disabled
    }

    private QueryInsightsListener testFeatureEnableDisableSetup(
        List<Boolean> latencyValues,
        List<Boolean> cpuValues,
        List<Boolean> memoryValues,
        List<Boolean> metricsEnabledValues
    ) throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {

        // Determine initial state: If any of the first values in the lists is true, enable it
        boolean shouldEnable = latencyValues.get(0) || cpuValues.get(0) || memoryValues.get(0) || metricsEnabledValues.get(0);

        QueryInsightsService queryInsightsService = mock(QueryInsightsService.class);
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(
            clusterService,
            queryInsightsService,
            threadPool,
            shouldEnable
        );

        // Configure the mock to return multiple values in sequence for the various metrics
        when(queryInsightsService.isCollectionEnabled(MetricType.LATENCY)).thenReturn(
            latencyValues.get(0),
            latencyValues.subList(1, latencyValues.size()).toArray(new Boolean[0])
        );

        when(queryInsightsService.isCollectionEnabled(MetricType.CPU)).thenReturn(
            cpuValues.get(0),
            cpuValues.subList(1, cpuValues.size()).toArray(new Boolean[0])
        );

        when(queryInsightsService.isCollectionEnabled(MetricType.MEMORY)).thenReturn(
            memoryValues.get(0),
            memoryValues.subList(1, memoryValues.size()).toArray(new Boolean[0])
        );

        when(queryInsightsService.isSearchQueryMetricsFeatureEnabled()).thenReturn(
            metricsEnabledValues.get(0),
            metricsEnabledValues.subList(1, metricsEnabledValues.size()).toArray(new Boolean[0])
        );

        when(queryInsightsService.isTopNFeatureEnabled()).thenCallRealMethod(); // Call real method if needed

        // Logic for isAnyFeatureEnabled() based on the last values in the lists
        boolean isAnyFeatureEnabled = latencyValues.get(latencyValues.size() - 1)
            || cpuValues.get(cpuValues.size() - 1)
            || memoryValues.get(memoryValues.size() - 1)
            || metricsEnabledValues.get(metricsEnabledValues.size() - 1);

        when(queryInsightsService.isAnyFeatureEnabled()).thenReturn(isAnyFeatureEnabled);

        return queryInsightsListener;
    }

    public void testSkipProfileQuery() {
        SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder().profile(true);
        when(searchRequest.source()).thenReturn(searchSourceBuilder);
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(0)).addRecord(any());
    }

    public void testSkipQueryFromExcludedIndices() {
        when(searchRequest.indices()).thenReturn(new String[] { "index-1" });
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        // Search request having one excluded index
        when(searchRequestContext.getSuccessfulSearchShardIndices())
            .thenReturn(new HashSet<>(List.of(
                new Index(EXCLUDED_INDICES.get(0), "uuid-1"),
                new Index("index-2", "uuid-2")
            )));
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(0)).addRecord(any());

        // Search request having all excluded indices
        when(searchRequestContext.getSuccessfulSearchShardIndices())
            .thenReturn(new HashSet<>(List.of(
                new Index(EXCLUDED_INDICES.get(0), "uuid-1"),
                new Index(EXCLUDED_INDICES.get(1), "uuid-2")
            )));
        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(0)).addRecord(any());

        // Search request having index matched wildcard
        when(searchRequestContext.getSuccessfulSearchShardIndices())
            .thenReturn(new HashSet<>(List.of(
                new Index(WILDCARD_EXCLUDED_PREFIX + "first-index", "uuid-1"),
                new Index("non-excluded-index", "uuid-2")
            )));
        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(0)).addRecord(any());


        // Search request having no matched excluded index
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(1);
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );
        when(searchPhaseContext.getTask()).thenReturn(task);
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequestContext.getSuccessfulSearchShardIndices())
            .thenReturn(new HashSet<>(List.of(
                new Index("first", "uuid-1"),
                new Index("second-non-excluded-index", "uuid-2")
            )));
        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testAPplQuerysSearchOnAnExcludedIndexLeavesTheQueryOut() {
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, localMarker())
        );
        when(searchPhaseContext.getTask()).thenReturn(task);
        when(searchRequest.indices()).thenReturn(new String[] { EXCLUDED_INDICES.get(0) });
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index(EXCLUDED_INDICES.get(0), "uuid-1")))
        );

        new QueryInsightsListener(clusterService, queryInsightsService, threadPool).onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).excludeQuery(localMarker());
        verify(queryInsightsService, never()).addChildSearch(any(), any());
        verify(queryInsightsService, never()).addRecord(any());
    }

    /** The marker of a PPL query that this test's node runs. */
    private String localMarker() {
        return "PPL:" + clusterService.localNode().getId() + ":42";
    }

    /** Without the security plugin, the header travels with a cross-cluster search. */
    private static final String MARKER_FROM_ANOTHER_CLUSTER = "PPL:a-node-of-another-cluster:42";

    public void testASearchOfAnotherClustersQueryIsRecordedAsADslSearch() {
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, MARKER_FROM_ANOTHER_CLUSTER)
        );
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder().size(100));
        when(searchRequest.indices()).thenReturn(new String[] { "logs" });
        when(searchRequestContext.phaseTookMap()).thenReturn(new HashMap<>());
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(1);
        when(searchPhaseContext.getTask()).thenReturn(task);

        new QueryInsightsListener(clusterService, queryInsightsService, threadPool).onRequestEnd(searchPhaseContext, searchRequestContext);

        // This node never sees that query reported, so holding the search would only hide it.
        verify(queryInsightsService, times(1)).addRecord(any());
        verify(queryInsightsService, never()).addChildSearch(any(), any());
    }

    public void testAPointInTimeOfAnotherClustersQueryIsRecorded() {
        createPointInTimeContext();
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, MARKER_FROM_ANOTHER_CLUSTER);
            queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        }

        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testAnotherClustersQueryIsNotMarkedForASearchOnAnExcludedIndex() {
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(QueryInsightsListener.QUERY_INSIGHTS_PARENT_HEADER, MARKER_FROM_ANOTHER_CLUSTER)
        );
        when(searchPhaseContext.getTask()).thenReturn(task);
        when(searchRequest.indices()).thenReturn(new String[] { EXCLUDED_INDICES.get(0) });
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index(EXCLUDED_INDICES.get(0), "uuid-1")))
        );

        new QueryInsightsListener(clusterService, queryInsightsService, threadPool).onRequestEnd(searchPhaseContext, searchRequestContext);

        // It's left out as a DSL search on that index is, and nothing is held for the other query.
        verify(queryInsightsService, never()).excludeQuery(any());
        verify(queryInsightsService, never()).addRecord(any());
    }

    public void testADslSearchOnAnExcludedIndexLeavesNoQueryOut() {
        when(searchRequest.indices()).thenReturn(new String[] { EXCLUDED_INDICES.get(0) });
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index(EXCLUDED_INDICES.get(0), "uuid-1")))
        );

        new QueryInsightsListener(clusterService, queryInsightsService, threadPool).onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, never()).excludeQuery(any());
        verify(queryInsightsService, never()).addRecord(any());
    }

    public void testExcludeInternalIndex() {
        QueryInsightsService queryInsightsService = mock(QueryInsightsService.class);
        when(queryInsightsService.isTopNFeatureEnabled()).thenReturn(true);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequest.indices()).thenReturn(new String[] { "top_queries-2025.11.18-85608" });
        // Search request having internal index
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index("top_queries-2025.11.18-85608", "uuid-1")))
        );
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(0)).addRecord(any());

        // test search top_queries* index along with other indices
        queryInsightsService = mock(QueryInsightsService.class);
        when(queryInsightsService.isTopNFeatureEnabled()).thenReturn(true);
        when(searchRequest.indices()).thenReturn(new String[] { "top_queries-2025.11.18-85608", "index-1" });
        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(2);
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );
        when(searchPhaseContext.getTask()).thenReturn(task);
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index("index-1", "uuid-1"), new Index("top_queries-2025.11.18-85608", "uuid-2")))
        );

        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(1)).addRecord(any());

        // test when request indices is null
        queryInsightsService = mock(QueryInsightsService.class);
        when(queryInsightsService.isTopNFeatureEnabled()).thenReturn(true);
        when(searchRequest.indices()).thenReturn(null);
        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(1)).addRecord(any());

        // test search with empty indices array should not skip
        queryInsightsService = mock(QueryInsightsService.class);
        when(queryInsightsService.isTopNFeatureEnabled()).thenReturn(true);
        when(searchRequest.indices()).thenReturn(new String[0]);
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(
            new HashSet<>(List.of(new Index("index-1", "uuid-1"), new Index("index-2", "uuid-2")))
        );
        queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testExcludedIndicesValidation() {
        // Validation is now enforced at the Setting level via ExcludedIndicesValidator
        QueryInsightsSettings.ExcludedIndicesValidator validator = new QueryInsightsSettings.ExcludedIndicesValidator();

        List<String> containNullList = new ArrayList<>();
        containNullList.add("index1");
        containNullList.add(null);
        assertThrows("Excluded index name cannot be null.", IllegalArgumentException.class, () -> validator.validate(containNullList));

        List<String> containEmptyList = List.of("index1", "");
        assertThrows("Excluded index name cannot be blank.", IllegalArgumentException.class, () -> validator.validate(containEmptyList));

        List<String> containBlankList = List.of("index1", "  ");
        assertThrows("Excluded index name cannot be blank.", IllegalArgumentException.class, () -> validator.validate(containBlankList));

        List<String> blankResetValue = List.of("");
        assertThrows("Excluded index name cannot be blank.", IllegalArgumentException.class, () -> validator.validate(blankResetValue));

        List<String> indexNameWithUpperCaseChar = List.of("acceptedIndex", "rejectedIndex");
        assertThrows("Index name must be lowercase.", IllegalArgumentException.class, () -> validator.validate(indexNameWithUpperCaseChar));

        List<String> validIndicesList = List.of("first-index", "wildcard-index*");
        try {
            validator.validate(validIndicesList);
        } catch (Exception e) {
            fail("Expect no exception when valid excluded indices is set.");
        }
    }

    public void testExtractPrincipalAttributesWithThreadContext() {
        // Set up thread context with security user info
        ThreadContext threadContext = threadPool.getThreadContext();
        threadContext.putTransient("_opendistro_security_user_info", "testuser|role1,role2|admin,user|tenant1|access1");

        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();

        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord record = captor.getValue();
        // UserPrincipalContext should be set and contain user string
        assertNotNull(record.getUserPrincipalContext());
        assertEquals("testuser|role1,role2|admin,user|tenant1|access1", record.getUserPrincipalContext().getUserString());
    }

    public void testExtractPrincipalAttributesNoThreadContext() {
        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();

        ArgumentCaptor<SearchQueryRecord> captor = ArgumentCaptor.forClass(SearchQueryRecord.class);
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        verify(queryInsightsService, times(1)).addRecord(captor.capture());
        SearchQueryRecord record = captor.getValue();
        // UserPrincipalContext should be set but user string should be null
        assertNotNull(record.getUserPrincipalContext());
        assertNull(record.getUserPrincipalContext().getUserString());
    }

    public void testAddToFinishedCacheExceptionDoesNotPropagate() {
        // Set up a cache mock that throws on capture
        FinishedQueriesCache mockCache = mock(FinishedQueriesCache.class);
        doThrow(new RuntimeException("simulated capture failure")).when(mockCache).capture(any(), anyLong());
        when(queryInsightsService.getFinishedQueriesCache()).thenReturn(mockCache);

        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();

        // Should not throw — the exception is caught inside addToFinishedCache
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);

        // Verify addRecord was still called (the main listener path wasn't blocked)
        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testAddToFinishedCacheNullCacheDoesNotThrow() {
        when(queryInsightsService.getFinishedQueriesCache()).thenReturn(null);

        QueryInsightsListener queryInsightsListener = new QueryInsightsListener(clusterService, queryInsightsService, threadPool);
        setupValidSearchRequest();

        // Should not throw when cache is null
        queryInsightsListener.onRequestEnd(searchPhaseContext, searchRequestContext);
        verify(queryInsightsService, times(1)).addRecord(any());
    }

    public void testListenerEnabledWhenOnlyCacheIsEnabled() throws InvocationTargetException, NoSuchMethodException,
        IllegalAccessException {
        // All top-N and metrics disabled, but isAnyFeatureEnabled returns true (cache is enabled)
        QueryInsightsService mockService = mock(QueryInsightsService.class);
        QueryInsightsListener listener = new QueryInsightsListener(clusterService, mockService, threadPool, false);

        when(mockService.isCollectionEnabled(MetricType.LATENCY)).thenReturn(false);
        when(mockService.isCollectionEnabled(MetricType.CPU)).thenReturn(false);
        when(mockService.isCollectionEnabled(MetricType.MEMORY)).thenReturn(false);
        when(mockService.isSearchQueryMetricsFeatureEnabled()).thenReturn(false);
        // Cache is the only feature enabled
        when(mockService.isAnyFeatureEnabled()).thenReturn(true);

        listener.setEnableTopQueries(MetricType.LATENCY, false);
        // Listener should be enabled because isAnyFeatureEnabled() returns true (cache)
        assertTrue("Listener should be enabled when only cache is enabled", listener.isEnabled());
    }

    public void testListenerDisabledWhenAllFeaturesIncludingCacheDisabled() throws InvocationTargetException, NoSuchMethodException,
        IllegalAccessException {
        QueryInsightsService mockService = mock(QueryInsightsService.class);
        QueryInsightsListener listener = new QueryInsightsListener(clusterService, mockService, threadPool, true);

        when(mockService.isCollectionEnabled(MetricType.LATENCY)).thenReturn(false);
        when(mockService.isCollectionEnabled(MetricType.CPU)).thenReturn(false);
        when(mockService.isCollectionEnabled(MetricType.MEMORY)).thenReturn(false);
        when(mockService.isSearchQueryMetricsFeatureEnabled()).thenReturn(false);
        when(mockService.isAnyFeatureEnabled()).thenReturn(false);

        listener.setEnableTopQueries(MetricType.LATENCY, false);
        assertFalse("Listener should be disabled when all features including cache are disabled", listener.isEnabled());
    }

    private void setupValidSearchRequest() {
        SearchTask task = new SearchTask(
            0,
            "n/a",
            "n/a",
            () -> "test",
            TaskId.EMPTY_TASK_ID,
            Collections.singletonMap(Task.X_OPAQUE_ID, "userLabel")
        );

        when(searchPhaseContext.getRequest()).thenReturn(searchRequest);
        when(searchPhaseContext.getNumShards()).thenReturn(1);
        when(searchPhaseContext.getTask()).thenReturn(task);
        when(searchRequest.getOrCreateAbsoluteStartMillis()).thenReturn(System.currentTimeMillis());
        when(searchRequest.searchType()).thenReturn(SearchType.QUERY_THEN_FETCH);
        when(searchRequest.source()).thenReturn(new SearchSourceBuilder());
        when(searchRequest.indices()).thenReturn(new String[] { "test-index" });
        when(searchRequestContext.getSuccessfulSearchShardIndices()).thenReturn(new HashSet<>());
        when(searchRequestContext.phaseTookMap()).thenReturn(new HashMap<>());
    }

}
