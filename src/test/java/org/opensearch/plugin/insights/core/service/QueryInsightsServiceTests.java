/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.core.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.opensearch.cluster.metadata.IndexMetadata.SETTING_CREATION_DATE;
import static org.opensearch.plugin.insights.core.service.QueryInsightsService.QUERY_INSIGHTS_INDEX_TAG_NAME;
import static org.opensearch.plugin.insights.core.service.QueryInsightsService.getInitialDelay;
import static org.opensearch.plugin.insights.core.service.TopQueriesService.TOP_QUERIES_EXPORTER_ID;
import static org.opensearch.plugin.insights.core.service.TopQueriesService.TOP_QUERIES_INDEX_TAG_VALUE;
import static org.opensearch.plugin.insights.core.service.TopQueriesService.TOP_QUERIES_REMOTE_EXPORTER_ID;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.ENTRY_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.EVICTIONS;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.HIT_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.MISS_COUNT;
import static org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator.SIZE_IN_BYTES;
import static org.opensearch.plugin.insights.core.utils.ExporterReaderUtils.generateLocalIndexDateHash;
import static org.opensearch.plugin.insights.rules.model.healthStats.QueryInsightsHealthStats.RECORDS_ADMITTED;
import static org.opensearch.plugin.insights.rules.model.healthStats.QueryInsightsHealthStats.RECORDS_DROPPED_QUEUE_FULL;
import static org.opensearch.plugin.insights.rules.model.healthStats.QueryInsightsHealthStats.RECORDS_OFFERED;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.junit.Before;
import org.opensearch.Version;
import org.opensearch.action.admin.cluster.state.ClusterStateRequest;
import org.opensearch.action.admin.cluster.state.ClusterStateResponse;
import org.opensearch.action.support.replication.ClusterStateCreationUtils;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.lifecycle.AbstractLifecycleComponent;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.util.io.IOUtils;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.plugin.insights.QueryInsightsTestUtils;
import org.opensearch.plugin.insights.core.auth.UserPrincipalContext.UserPrincipalInfo;
import org.opensearch.plugin.insights.core.exporter.DebugExporter;
import org.opensearch.plugin.insights.core.exporter.LocalIndexExporter;
import org.opensearch.plugin.insights.core.exporter.QueryInsightsExporterFactory;
import org.opensearch.plugin.insights.core.exporter.RemoteRepositoryExporter;
import org.opensearch.plugin.insights.core.exporter.SinkType;
import org.opensearch.plugin.insights.core.metrics.OperationalMetricsCounter;
import org.opensearch.plugin.insights.core.reader.QueryInsightsReader;
import org.opensearch.plugin.insights.core.reader.QueryInsightsReaderFactory;
import org.opensearch.plugin.insights.core.service.categorizer.QueryShapeGenerator;
import org.opensearch.plugin.insights.rules.action.report_query.ReportQueryBytesAction;
import org.opensearch.plugin.insights.rules.model.Attribute;
import org.opensearch.plugin.insights.rules.model.ChildSearches;
import org.opensearch.plugin.insights.rules.model.FilterByMode;
import org.opensearch.plugin.insights.rules.model.FinishedSearches;
import org.opensearch.plugin.insights.rules.model.GroupingType;
import org.opensearch.plugin.insights.rules.model.Measurement;
import org.opensearch.plugin.insights.rules.model.MetricType;
import org.opensearch.plugin.insights.rules.model.SearchQueryRecord;
import org.opensearch.plugin.insights.rules.model.healthStats.QueryInsightsHealthStats;
import org.opensearch.plugin.insights.rules.model.healthStats.TopQueriesHealthStats;
import org.opensearch.plugin.insights.rules.transport.report_query.ReportQueryBytesRequestHandler;
import org.opensearch.plugin.insights.settings.QueryInsightsSettings;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.tasks.Task;
import org.opensearch.telemetry.metrics.Counter;
import org.opensearch.telemetry.metrics.Histogram;
import org.opensearch.telemetry.metrics.MetricsRegistry;
import org.opensearch.telemetry.metrics.noop.NoopMetricsRegistry;
import org.opensearch.telemetry.metrics.tags.Tags;
import org.opensearch.test.ClusterServiceUtils;
import org.opensearch.test.MockLogAppender;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.ScalingExecutorBuilder;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.BytesTransportRequest;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.client.AdminClient;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.ClusterAdminClient;
import org.opensearch.transport.client.IndicesAdminClient;

/**
 * Unit Tests for {@link QueryInsightsService}.
 */
public class QueryInsightsServiceTests extends OpenSearchTestCase {
    private final DateTimeFormatter format = DateTimeFormatter.ofPattern("yyyy.MM.dd", Locale.ROOT);
    private ThreadPool threadPool;
    private final Client client = mock(Client.class);
    private final RepositoriesService repositoriesService = mock(RepositoriesService.class);
    private final NamedXContentRegistry namedXContentRegistry = mock(NamedXContentRegistry.class);
    private QueryInsightsService queryInsightsService;
    private QueryInsightsService queryInsightsServiceSpy;
    private final AdminClient adminClient = mock(AdminClient.class);
    private final IndicesAdminClient indicesAdminClient = mock(IndicesAdminClient.class);
    private final ClusterAdminClient clusterAdminClient = mock(ClusterAdminClient.class);
    private ClusterService clusterService;
    private LocalIndexExporter mockLocalIndexExporter;
    private LocalIndexLifecycleManager mockLocalIndexLifecycleManagerSpy;
    private DebugExporter mockDebugExporter;
    private RemoteRepositoryExporter mockRemoteRepositoryExporter;
    private QueryInsightsReader mockReader;
    private QueryInsightsExporterFactory queryInsightsExporterFactory;
    private QueryInsightsReaderFactory queryInsightsReaderFactory;

    @Before
    public void setup() {
        Settings.Builder settingsBuilder = Settings.builder();
        Settings settings = settingsBuilder.build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        QueryInsightsTestUtils.registerAllQueryInsightsSettings(clusterSettings);
        this.threadPool = new TestThreadPool(
            "QueryInsightsServiceTests",
            new ScalingExecutorBuilder(QueryInsightsSettings.QUERY_INSIGHTS_EXECUTOR, 1, 5, TimeValue.timeValueMinutes(5))
        );
        when(client.admin()).thenReturn(adminClient);
        when(adminClient.indices()).thenReturn(indicesAdminClient);
        when(adminClient.cluster()).thenReturn(clusterAdminClient);
        mockLocalIndexLifecycleManagerSpy = spy(
            new LocalIndexLifecycleManager(threadPool, client, QueryInsightsSettings.DEFAULT_DELETE_AFTER_VALUE)
        );
        clusterService = ClusterServiceUtils.createClusterService(settings, clusterSettings, threadPool);

        queryInsightsExporterFactory = mock(QueryInsightsExporterFactory.class);
        queryInsightsReaderFactory = mock(QueryInsightsReaderFactory.class);
        mockLocalIndexExporter = mock(LocalIndexExporter.class);
        mockDebugExporter = mock(DebugExporter.class);
        mockRemoteRepositoryExporter = mock(RemoteRepositoryExporter.class);
        mockReader = mock(QueryInsightsReader.class);

        // Mock the remote exporter creation that happens in constructor
        when(
            queryInsightsExporterFactory.createRemoteRepositoryExporter(
                eq(TOP_QUERIES_REMOTE_EXPORTER_ID),
                anyString(),
                anyString(),
                anyBoolean()
            )
        ).thenReturn(mockRemoteRepositoryExporter);
        when(mockRemoteRepositoryExporter.getBasePath()).thenReturn("query-insights");
        when(mockRemoteRepositoryExporter.isEnabled()).thenReturn(false);
        when(queryInsightsExporterFactory.getExporter(TOP_QUERIES_REMOTE_EXPORTER_ID)).thenReturn(mockRemoteRepositoryExporter);

        queryInsightsService = new QueryInsightsService(
            clusterService,
            threadPool,
            client,
            NoopMetricsRegistry.INSTANCE,
            namedXContentRegistry,
            queryInsightsExporterFactory,
            queryInsightsReaderFactory
        );
        queryInsightsService.enableCollection(MetricType.LATENCY, true);
        queryInsightsService.enableCollection(MetricType.CPU, true);
        queryInsightsService.enableCollection(MetricType.MEMORY, true);
        queryInsightsService.setQueryShapeGenerator(new QueryShapeGenerator(clusterService));
        queryInsightsService.setLocalIndexLifecycleManager(mockLocalIndexLifecycleManagerSpy);
        queryInsightsServiceSpy = spy(queryInsightsService);

        MetricsRegistry metricsRegistry = mock(MetricsRegistry.class);
        when(metricsRegistry.createCounter(any(String.class), any(String.class), any(String.class))).thenAnswer(
            invocation -> mock(Counter.class)
        );
        OperationalMetricsCounter.initialize("cluster", metricsRegistry);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        if (clusterService != null) {
            IOUtils.close(clusterService);
        }
        if (queryInsightsService != null) {
            queryInsightsService.doClose();
        }

        ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
    }

    public void testAddRecordToLimitAndDrain() {
        SearchQueryRecord record = QueryInsightsTestUtils.generateQueryInsightRecords(1, 1, System.currentTimeMillis(), 0).get(0);
        for (int i = 0; i < QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY; i++) {
            assertTrue(queryInsightsService.addRecord(record));
        }
        // exceed capacity
        assertFalse(queryInsightsService.addRecord(record));
        queryInsightsService.drainRecords();
        assertEquals(
            QueryInsightsSettings.DEFAULT_TOP_N_SIZE,
            queryInsightsService.getTopQueriesService(MetricType.LATENCY).getTopQueriesRecords(false, null, null, null, null).size()
        );
    }

    public void testRecordsDroppedByAFullQueueAreCounted() {
        // timestamp ahead of now so the records always fall in the current window, even if a window boundary passes mid-test
        long timestamp = System.currentTimeMillis() + 60_000;
        SearchQueryRecord record = QueryInsightsTestUtils.generateQueryInsightRecords(1, 1, timestamp, 0).get(0);
        int dropped = randomIntBetween(1, 10);
        for (int i = 0; i < QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY + dropped; i++) {
            queryInsightsService.addRecord(record);
        }
        assertCaptureStats(QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY, dropped);

        // After the drain, Top N holds copies of the record. One more copy cannot make Top N and is skipped: that is not a drop.
        queryInsightsService.drainRecords();
        assertFalse(queryInsightsService.addRecord(record));
        assertCaptureStats(QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY, dropped);

        // The drained queue takes a record that can make Top N, and the dropped records stay counted
        SearchQueryRecord slowerRecord = QueryInsightsTestUtils.generateQueryInsightRecords(1, 1, timestamp, 0).get(0);
        slowerRecord.getMeasurements().put(MetricType.LATENCY, new Measurement(record.getMeasurement(MetricType.LATENCY).longValue() + 1));
        assertTrue(queryInsightsService.addRecord(slowerRecord));
        assertCaptureStats(QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY + 1, dropped);
    }

    public void testReportOfDroppedRecordsCoversWhatWasDroppedSinceTheLastReport() throws Exception {
        Counter droppedRecordsCounter = mock(Counter.class);
        MetricsRegistry metricsRegistry = mock(MetricsRegistry.class);
        when(metricsRegistry.createCounter(anyString(), anyString(), anyString())).thenAnswer(
            invocation -> invocation.getArgument(0).toString().contains("query_records_dropped")
                ? droppedRecordsCounter
                : mock(Counter.class)
        );
        OperationalMetricsCounter.initialize("cluster", metricsRegistry);

        // Nothing was dropped: nothing to report
        assertDropReport(null);

        SearchQueryRecord record = QueryInsightsTestUtils.generateQueryInsightRecords(1, 1, System.currentTimeMillis(), 0).get(0);
        int dropped = randomIntBetween(2, 10);
        int offered = QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY + dropped;
        for (int i = 0; i < offered; i++) {
            queryInsightsService.addRecord(record);
        }
        assertDropReport("Dropped [" + dropped + "] of [" + offered + "] query records in the last [*");
        verify(droppedRecordsCounter).add(eq((double) dropped), any(Tags.class));

        // The next report covers only what was dropped since: nothing
        assertDropReport(null);

        // The queue is still full, so one more record is one more drop, out of one offered since the last report
        queryInsightsService.addRecord(record);
        assertDropReport("Dropped [1] of [1] query records in the last [*");
        verify(droppedRecordsCounter).add(eq(1.0d), any(Tags.class));
        verifyNoMoreInteractions(droppedRecordsCounter);
    }

    public void testDroppedRecordsAreReportedWhenTheServiceStops() throws Exception {
        queryInsightsService.doStart();
        SearchQueryRecord record = QueryInsightsTestUtils.generateQueryInsightRecords(1, 1, System.currentTimeMillis(), 0).get(0);
        int dropped = randomIntBetween(1, 10);
        int offered = QueryInsightsSettings.QUERY_RECORD_QUEUE_CAPACITY + dropped;
        for (int i = 0; i < offered; i++) {
            queryInsightsService.addRecord(record);
        }
        // The scheduled report is a minute away. Stopping the service reports the drops without waiting for it.
        assertDropWarning("Dropped [" + dropped + "] of [" + offered + "] query records in the last [*", queryInsightsService::doStop);

        // They are not reported again when the service starts again
        assertDropWarning(null, queryInsightsService::doStart);
        queryInsightsService.doStop();
    }

    private void assertDropReport(String expectedWarning) throws Exception {
        assertDropWarning(expectedWarning, queryInsightsService::reportDroppedRecords);
    }

    /** Runs the action and checks that it logs a warning that matches the pattern, or no warning if the pattern is null. */
    private void assertDropWarning(String expectedWarning, Runnable action) throws Exception {
        try (MockLogAppender appender = MockLogAppender.createForLoggers(LogManager.getLogger(QueryInsightsService.class))) {
            appender.addExpectation(
                expectedWarning == null
                    ? new MockLogAppender.UnseenEventExpectation("no warning", QueryInsightsService.class.getName(), Level.WARN, "*")
                    : new MockLogAppender.SeenEventExpectation(
                        "dropped records warning",
                        QueryInsightsService.class.getName(),
                        Level.WARN,
                        expectedWarning
                    )
            );
            action.run();
            appender.assertAllExpectationsMatched();
        }
    }

    private void assertCaptureStats(long admitted, long dropped) {
        Map<String, Long> captureStats = queryInsightsService.getHealthStats().getCaptureStats();
        assertEquals(3, captureStats.size());
        assertEquals(admitted + dropped, (long) captureStats.get(RECORDS_OFFERED));
        assertEquals(admitted, (long) captureStats.get(RECORDS_ADMITTED));
        assertEquals(dropped, (long) captureStats.get(RECORDS_DROPPED_QUEUE_FULL));
    }

    public void testDrainRecordsContinuesWhenOneMetricTypeFails() {
        // timestamp ahead of now so the records always fall in the current window, even if a window boundary passes mid-test
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightRecords(2, 2, System.currentTimeMillis() + 60_000, 0);
        Measurement failingMeasurement = mock(Measurement.class);
        when(failingMeasurement.getMeasurement()).thenThrow(new IllegalStateException("simulated failure"));
        for (SearchQueryRecord record : records) {
            record.getMeasurements().put(MetricType.CPU, failingMeasurement);
            assertTrue(queryInsightsService.addRecord(record));
        }

        queryInsightsService.drainRecords();

        assertEquals(
            2,
            queryInsightsService.getTopQueriesService(MetricType.LATENCY).getTopQueriesRecords(false, null, null, null, null).size()
        );
        assertEquals(
            2,
            queryInsightsService.getTopQueriesService(MetricType.MEMORY).getTopQueriesRecords(false, null, null, null, null).size()
        );
    }

    public void testCategorizingSkipsPplRecordsAndKeepsTheRestOfTheBatch() {
        queryInsightsService.getSearchQueryCategorizer().reset();
        MetricsRegistry metricsRegistry = mock(MetricsRegistry.class);
        when(metricsRegistry.createCounter(anyString(), anyString(), anyString())).thenAnswer(invocation -> mock(Counter.class));
        when(metricsRegistry.createHistogram(anyString(), anyString(), anyString())).thenAnswer(invocation -> mock(Histogram.class));
        QueryInsightsService service = new QueryInsightsService(
            clusterService,
            threadPool,
            client,
            metricsRegistry,
            namedXContentRegistry,
            queryInsightsExporterFactory,
            queryInsightsReaderFactory
        );
        try {
            service.enableSearchQueryMetricsFeature(true);
            long now = System.currentTimeMillis();
            // The PPL record sorts first, so a failure on it would stop the DSL search after it.
            assertTrue(service.addRecord(pplQuery(now)));
            SearchSourceBuilder source = new SearchSourceBuilder().aggregation(new TermsAggregationBuilder("by_user").field("user"));
            assertTrue(service.addRecord(new SearchQueryRecord(now + 1, measurements(1L, 10L), new HashMap<>(), source, null, "dsl-1")));

            service.drainRecords();

            verify(service.getSearchQueryCategorizer().getSearchQueryCounters().getAggCounter()).add(eq(1.0d), any(Tags.class));
        } finally {
            service.getSearchQueryCategorizer().reset();
        }
    }

    public void testSearchesOfAQueryAreHeldForItsRecordAndNotRanked() {
        // More than Top N keeps: none of them is ranked on its own.
        int searches = QueryInsightsSettings.DEFAULT_TOP_N_SIZE * 3;
        for (int i = 0; i < searches; i++) {
            queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(1L, 10L));
        }

        queryInsightsService.drainRecords();

        for (MetricType metricType : MetricType.allMetricTypes()) {
            assertTrue(queryInsightsService.getTopQueriesService(metricType).getTopQueriesRecords(false, null, null, null, null).isEmpty());
        }
        ChildSearches held = queryInsightsService.takeChildSearches("PPL:node-1:42").toChildSearches();
        assertEquals(searches, held.getCount());
        assertEquals(searches, held.getSearches().size());
    }

    public void testAQueryTakesItsSearchesOnce() {
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(10L, 100L));
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(20L, 200L));
        queryInsightsService.addChildSearch("PPL:node-1:43", searchOfQuery(5L, 50L));

        ChildSearchTracker.Tracked taken = queryInsightsService.takeChildSearches("PPL:node-1:42");

        assertEquals(30L, taken.getCpuNanos());
        assertEquals(300L, taken.getMemoryBytes());
        assertEquals(2, taken.toChildSearches().getCount());
        assertNull(queryInsightsService.takeChildSearches("PPL:node-1:42"));
        assertNull(queryInsightsService.takeChildSearches(null));
    }

    public void testAQueryGetsItsSearchesIndicesShardsAndType() {
        SearchQueryRecord search = searchOfQuery(10L, 100L);
        search.addAttribute(Attribute.SEARCH_TYPE, "dfs_query_then_fetch");
        queryInsightsService.addChildSearch("PPL:node-1:42", search);
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(20L, 200L));

        ChildSearchTracker.Tracked taken = queryInsightsService.takeChildSearches("PPL:node-1:42");

        assertArrayEquals(new String[] { "logs" }, taken.getIndices());
        assertEquals(2, taken.getTotalShards());
        assertEquals("dfs_query_then_fetch", taken.getSearchType());
    }

    /** The service's max_source_length reaches a reported PPL query's text, as it does a DSL source. */
    public void testAMaxSourceLengthOfZeroHidesAReportedPplQuerysText() throws Exception {
        queryInsightsService.setMaxSourceLength(0);

        // Ahead of now, so the record stays in the current window even if a window ends mid-test.
        new ReportQueryBytesRequestHandler(queryInsightsService).messageReceived(
            new BytesTransportRequest(pplReport("source=logs | head 5", System.currentTimeMillis() + 60_000), Version.CURRENT),
            mock(TransportChannel.class),
            mock(Task.class)
        );
        queryInsightsService.drainRecords();

        List<SearchQueryRecord> topN = queryInsightsService.getTopQueriesService(MetricType.LATENCY)
            .getTopQueriesRecords(false, null, null, null, null);
        assertEquals(1, topN.size());
        assertEquals("", topN.get(0).getAttributes().get(Attribute.QUERY_TEXT));
        assertEquals(true, topN.get(0).getAttributes().get(Attribute.SOURCE_TRUNCATED));
        assertNull("draining gives it no source", topN.get(0).getAttributes().get(Attribute.SOURCE));
    }

    /** A PPL query's report, in the field order the SQL plugin writes it. */
    private static BytesReference pplReport(String queryText, long startMillis) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeVInt(ReportQueryBytesAction.FORMAT_VERSION);
        out.writeString("PPL");
        out.writeString("PPL:node-1:42");
        out.writeString("node-1");
        out.writeString(queryText);
        out.writeVLong(startMillis);
        out.writeVLong(15L);
        out.writeVLong(1_000L);
        out.writeVLong(2_048L);
        out.writeString("");
        out.writeBoolean(false);
        return out.bytes();
    }

    public void testAQueryGetsTheOpaqueIdItsSearchesCarry() {
        // The listener keeps a search's X-Opaque-Id, which it has from the query's request, in its labels.
        SearchQueryRecord search = searchOfQuery(10L, 100L);
        search.addAttribute(Attribute.LABELS, new HashMap<>(Map.of(Task.X_OPAQUE_ID, "dashboards-app")));
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(5L, 50L));
        queryInsightsService.addChildSearch("PPL:node-1:42", search);

        assertEquals("dashboards-app", queryInsightsService.takeChildSearches("PPL:node-1:42").getOpaqueId());
    }

    public void testAQueryWithASearchOnAnExcludedIndexIsLeftOut() {
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(10L, 100L));
        queryInsightsService.excludeQuery("PPL:node-1:42");

        assertTrue(queryInsightsService.takeChildSearches("PPL:node-1:42").isExcluded());
    }

    public void testARunningPplQuerysFinishedSearchesAreReadByItsLiveId() {
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(10L, 100L));
        queryInsightsService.addChildSearch("PPL:node-1:42", searchOfQuery(20L, 200L));
        queryInsightsService.addChildSearch("PPL:node-1:43", searchOfQuery(5L, 50L));

        Map<String, FinishedSearches> finished = queryInsightsService.getFinishedSearchesOfPplQueries(
            List.of("node-1:42", "node-1:44", "node-2:42")
        );

        assertEquals(Map.of("node-1:42", new FinishedSearches(2, 30L, 300L)), finished);
        // Reading them leaves them for the query's own record.
        assertEquals(2, queryInsightsService.takeChildSearches("PPL:node-1:42").toChildSearches().getCount());
        assertTrue(queryInsightsService.getFinishedSearchesOfPplQueries(List.of("node-1:42")).isEmpty());
        assertTrue(queryInsightsService.getFinishedSearchesOfPplQueries(null).isEmpty());
    }

    public void testSearchesOfAQueryAreCategorized() {
        queryInsightsService.getSearchQueryCategorizer().reset();
        MetricsRegistry metricsRegistry = mock(MetricsRegistry.class);
        when(metricsRegistry.createCounter(anyString(), anyString(), anyString())).thenAnswer(invocation -> mock(Counter.class));
        when(metricsRegistry.createHistogram(anyString(), anyString(), anyString())).thenAnswer(invocation -> mock(Histogram.class));
        QueryInsightsService service = new QueryInsightsService(
            clusterService,
            threadPool,
            client,
            metricsRegistry,
            namedXContentRegistry,
            queryInsightsExporterFactory,
            queryInsightsReaderFactory
        );
        try {
            service.enableSearchQueryMetricsFeature(true);
            SearchSourceBuilder source = new SearchSourceBuilder().aggregation(new TermsAggregationBuilder("by_user").field("user"));
            service.addChildSearch(
                "PPL:node-1:42",
                new SearchQueryRecord(System.currentTimeMillis(), measurements(1L, 10L), new HashMap<>(), source, null, "search-1")
            );

            service.drainRecords();

            verify(service.getSearchQueryCategorizer().getSearchQueryCounters().getAggCounter()).add(eq(1.0d), any(Tags.class));
        } finally {
            service.getSearchQueryCategorizer().reset();
        }
    }

    /** A search a PPL query ran, as the search listener records it. */
    private static SearchQueryRecord searchOfQuery(long cpu, long memory) {
        Map<Attribute, Object> attributes = new HashMap<>();
        attributes.put(Attribute.INDICES, new String[] { "logs" });
        attributes.put(Attribute.TOTAL_SHARDS, 1);
        return new SearchQueryRecord(System.currentTimeMillis(), measurements(cpu, memory), attributes, UUID.randomUUID().toString());
    }

    private static Map<MetricType, Measurement> measurements(long cpu, long memory) {
        Map<MetricType, Measurement> measurements = new HashMap<>();
        measurements.put(MetricType.LATENCY, new Measurement(5L));
        measurements.put(MetricType.CPU, new Measurement(cpu));
        measurements.put(MetricType.MEMORY, new Measurement(memory));
        return measurements;
    }

    /** A reported PPL query's record: its text is in query_text, and it has no SearchSourceBuilder. */
    private static SearchQueryRecord pplQuery(long timestamp) {
        Map<Attribute, Object> attributes = new HashMap<>();
        attributes.put(Attribute.QUERY_SOURCE, "PPL");
        attributes.put(Attribute.QUERY_TEXT, "source=logs | stats count()");
        return new SearchQueryRecord(timestamp, measurements(100L, 1000L), attributes, null, null, UUID.randomUUID().toString());
    }

    public void testDoStart() throws IOException {
        List<AbstractLifecycleComponent> updatedService = createQueryInsightsServiceWithIndexState(Map.of());
        QueryInsightsService updatedQueryInsightsService = (QueryInsightsService) updatedService.getFirst();
        try {
            updatedQueryInsightsService.doStart();
        } catch (Exception e) {
            fail(String.format(Locale.ROOT, "No exception expected when starting query insights service: %s", e.getMessage()));
        }
        // the queue drain and the report of dropped records
        assertEquals(2, updatedQueryInsightsService.scheduledFutures.size());
        updatedQueryInsightsService.scheduledFutures.forEach(scheduled -> assertFalse(scheduled.isCancelled()));
        assertNotNull(updatedQueryInsightsService.deleteIndicesScheduledFuture);
        assertFalse(updatedQueryInsightsService.deleteIndicesScheduledFuture.isCancelled());

        updatedQueryInsightsService.doStop();
        IOUtils.close(updatedService.get(1));
        updatedQueryInsightsService.doClose();
    }

    public void testClose() {
        try {
            queryInsightsService.doClose();
        } catch (Exception e) {
            fail("No exception expected when closing query insights service");
        }
    }

    public void testSearchQueryMetricsEnabled() {
        // Initially, searchQueryMetricsEnabled should be false and searchQueryCategorizer should be null
        assertFalse(queryInsightsService.isSearchQueryMetricsFeatureEnabled());
        assertNotNull(queryInsightsService.getSearchQueryCategorizer());

        // Enable search query metrics
        queryInsightsService.enableSearchQueryMetricsFeature(true);

        // Assert that searchQueryMetricsEnabled is true and searchQueryCategorizer is initialized
        assertTrue(queryInsightsService.isSearchQueryMetricsFeatureEnabled());
        assertNotNull(queryInsightsService.getSearchQueryCategorizer());

        // Disable search query metrics
        queryInsightsService.enableSearchQueryMetricsFeature(false);

        // Assert that searchQueryMetricsEnabled is false and searchQueryCategorizer is not null
        assertFalse(queryInsightsService.isSearchQueryMetricsFeatureEnabled());
        assertNotNull(queryInsightsService.getSearchQueryCategorizer());

    }

    public void testAddRecordGroupBySimilarityWithDifferentGroups() {

        int numberOfRecordsRequired = 10;
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightsRecordsWithMeasurement(
            numberOfRecordsRequired,
            MetricType.LATENCY,
            5
        );

        queryInsightsService.setGrouping(GroupingType.SIMILARITY.getValue());
        assertEquals(queryInsightsService.getGrouping(), GroupingType.SIMILARITY);

        for (int i = 0; i < numberOfRecordsRequired; i++) {
            assertTrue(queryInsightsService.addRecord(records.get(i)));
        }
        // exceed capacity but handoff to grouping
        assertTrue(queryInsightsService.addRecord(records.get(numberOfRecordsRequired - 1)));

        queryInsightsService.drainRecords();

        assertEquals(
            QueryInsightsSettings.DEFAULT_TOP_N_SIZE,
            queryInsightsService.getTopQueriesService(MetricType.LATENCY).getTopQueriesRecords(false, null, null, null, null).size()
        );
    }

    public void testAddRecordGroupBySimilarityWithOneGroup() {
        int numberOfRecordsRequired = 10;
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightsRecordsWithMeasurement(
            numberOfRecordsRequired,
            MetricType.LATENCY,
            5
        );
        QueryInsightsTestUtils.populateSameQueryHashcodes(records);

        queryInsightsService.setGrouping(GroupingType.SIMILARITY.getValue());
        assertEquals(queryInsightsService.getGrouping(), GroupingType.SIMILARITY);

        for (int i = 0; i < numberOfRecordsRequired; i++) {
            assertTrue(queryInsightsService.addRecord(records.get(i)));
        }
        // exceed capacity but handoff to grouping service
        assertTrue(queryInsightsService.addRecord(records.get(numberOfRecordsRequired - 1)));

        queryInsightsService.drainRecords();
        assertEquals(
            1,
            queryInsightsService.getTopQueriesService(MetricType.LATENCY).getTopQueriesRecords(false, null, null, null, null).size()
        );
    }

    public void testAddRecordGroupBySimilarityWithTwoGroups() {
        List<SearchQueryRecord> records1 = QueryInsightsTestUtils.generateQueryInsightRecords(2, 2, System.currentTimeMillis(), 0);
        QueryInsightsTestUtils.populateHashcode(records1, 1);

        List<SearchQueryRecord> records2 = QueryInsightsTestUtils.generateQueryInsightRecords(2, 2, System.currentTimeMillis(), 0);
        QueryInsightsTestUtils.populateHashcode(records2, 2);

        queryInsightsService.setGrouping(GroupingType.SIMILARITY.getValue());
        assertEquals(queryInsightsService.getGrouping(), GroupingType.SIMILARITY);

        for (int i = 0; i < 2; i++) {
            assertTrue(queryInsightsService.addRecord(records1.get(i)));
            assertTrue(queryInsightsService.addRecord(records2.get(i)));
        }

        queryInsightsService.drainRecords();
        assertEquals(
            2,
            queryInsightsService.getTopQueriesService(MetricType.LATENCY).getTopQueriesRecords(false, null, null, null, null).size()
        );
    }

    public void testGetHealthStats() {
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightRecords(2);
        queryInsightsService.addRecord(records.get(0));
        QueryInsightsHealthStats healthStats = queryInsightsService.getHealthStats();
        assertNotNull(healthStats);
        assertEquals(threadPool.info(QueryInsightsSettings.QUERY_INSIGHTS_EXECUTOR), healthStats.getThreadPoolInfo());
        assertEquals(1, healthStats.getQueryRecordsQueueSize());
        Map<MetricType, TopQueriesHealthStats> topQueriesHealthStatsMap = healthStats.getTopQueriesHealthStats();
        assertNotNull(topQueriesHealthStatsMap);
        assertEquals(3, topQueriesHealthStatsMap.size());
        assertTrue(topQueriesHealthStatsMap.containsKey(MetricType.LATENCY));
        assertTrue(topQueriesHealthStatsMap.containsKey(MetricType.CPU));
        assertTrue(topQueriesHealthStatsMap.containsKey(MetricType.MEMORY));
        Map<String, Long> fieldTypeCacheStats = healthStats.getFieldTypeCacheStats();
        assertNotNull(fieldTypeCacheStats);
        assertEquals(5, fieldTypeCacheStats.size());
        assertTrue(fieldTypeCacheStats.containsKey(SIZE_IN_BYTES));
        assertTrue(fieldTypeCacheStats.containsKey(ENTRY_COUNT));
        assertTrue(fieldTypeCacheStats.containsKey(EVICTIONS));
        assertTrue(fieldTypeCacheStats.containsKey(HIT_COUNT));
        assertTrue(fieldTypeCacheStats.containsKey(MISS_COUNT));
        assertEquals(Map.of(RECORDS_OFFERED, 1L, RECORDS_ADMITTED, 1L, RECORDS_DROPPED_QUEUE_FULL, 0L), healthStats.getCaptureStats());
    }

    public void testDeleteAllTopNIndices() throws IOException, InterruptedException {
        // Create 9 top_queries-* indices
        Map<String, IndexMetadata> indexMetadataMap = new HashMap<>();
        for (int i = 1; i < 10; i++) {
            String indexName = "top_queries-2024.01.0"
                + i
                + "-"
                + generateLocalIndexDateHash(ZonedDateTime.of(2024, 1, i, 0, 0, 0, 0, ZoneId.of("UTC")).toLocalDate());
            long creationTime = Instant.now().minus(i, ChronoUnit.DAYS).toEpochMilli();

            IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
                .settings(
                    Settings.builder()
                        .put("index.version.created", Version.CURRENT.id)
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(SETTING_CREATION_DATE, creationTime)
                )
                .putMapping(
                    new MappingMetadata("_doc", Map.of("_meta", Map.of(QUERY_INSIGHTS_INDEX_TAG_NAME, TOP_QUERIES_INDEX_TAG_VALUE)))
                )
                .build();
            indexMetadataMap.put(indexName, indexMetadata);
        }
        // Create 5 user indices
        for (int i = 0; i < 5; i++) {
            String indexName = "my_index-" + i;
            long creationTime = Instant.now().minus(i, ChronoUnit.DAYS).toEpochMilli();

            IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
                .settings(
                    Settings.builder()
                        .put("index.version.created", Version.CURRENT.id)
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(SETTING_CREATION_DATE, creationTime)
                )
                .putMapping(
                    new MappingMetadata("_doc", Map.of("_meta", Map.of(QUERY_INSIGHTS_INDEX_TAG_NAME, TOP_QUERIES_INDEX_TAG_VALUE)))
                )
                .build();
            indexMetadataMap.put(indexName, indexMetadata);
        }
        List<AbstractLifecycleComponent> updatedService = createQueryInsightsServiceWithIndexState(indexMetadataMap);
        QueryInsightsService updatedQueryInsightsService = (QueryInsightsService) updatedService.get(0);
        ClusterService updatedClusterService = (ClusterService) updatedService.get(1);

        CountDownLatch latch = new CountDownLatch(9);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(mockLocalIndexLifecycleManagerSpy).deleteSingleIndex(any(), any());

        // Call the method under test
        updatedQueryInsightsService.getLocalIndexLifecycleManager().deleteAllTopNIndices();

        latch.await(5, TimeUnit.SECONDS);

        // Clean up resources
        IOUtils.close(updatedClusterService);
        updatedQueryInsightsService.doClose();

        // All 10 top_queries-* indices should be deleted, while none of the users indices should be deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(9)).deleteSingleIndex(any(), any());
    }

    public void testDeleteExpiredTopNIndices() throws InterruptedException, IOException {
        logger.info("starting testDeleteExpiredTopNIndices");
        // Test with a new cluster state with expired index mappings
        // Create 9 top_queries-* indices with creation dates older than the retention period
        Map<String, IndexMetadata> indexMetadataMap = new HashMap<>();
        for (int i = 1; i < 10; i++) {
            LocalDate date = LocalDate.of(2023, 1, i);
            String indexName = "top_queries-" + date.format(format) + "-" + generateLocalIndexDateHash(date);
            long creationTime = Instant.now().minus(i, ChronoUnit.DAYS).toEpochMilli();
            IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
                .settings(
                    Settings.builder()
                        .put("index.version.created", Version.CURRENT.id)
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(SETTING_CREATION_DATE, creationTime)
                )
                .putMapping(
                    new MappingMetadata("_doc", Map.of("_meta", Map.of(QUERY_INSIGHTS_INDEX_TAG_NAME, TOP_QUERIES_INDEX_TAG_VALUE)))
                )
                .build();
            indexMetadataMap.put(indexName, indexMetadata);
        }
        // Create some non Query Insights indices
        for (String indexName : List.of("logs-1", "logs-2", "top_queries-2023.01.01-12345", "top_queries-2023.01.02-12345")) {
            IndexMetadata indexMetadata = IndexMetadata.builder(indexName)
                .settings(
                    Settings.builder()
                        .put("index.version.created", Version.CURRENT.id)
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(SETTING_CREATION_DATE, Instant.now().minus(100, ChronoUnit.DAYS).toEpochMilli())
                )
                .build();
            indexMetadataMap.put(indexName, indexMetadata);
        }

        List<AbstractLifecycleComponent> updatedService = createQueryInsightsServiceWithIndexState(indexMetadataMap);
        QueryInsightsService updatedQueryInsightsService = (QueryInsightsService) updatedService.get(0);
        ClusterService updatedClusterService = (ClusterService) updatedService.get(1);

        final int expectedIndicesDeleted = 2;
        CountDownLatch latch = new CountDownLatch(expectedIndicesDeleted);
        doAnswer(invocation -> {
            latch.countDown();
            return null;
        }).when(mockLocalIndexLifecycleManagerSpy).deleteSingleIndex(any(), any());

        // Call the method under test
        updatedQueryInsightsService.getLocalIndexLifecycleManager().deleteExpiredTopNIndices();
        latch.await(5, TimeUnit.SECONDS);

        // Clean up resources
        IOUtils.close(updatedClusterService);
        updatedQueryInsightsService.doClose();

        verify(mockLocalIndexLifecycleManagerSpy, times(expectedIndicesDeleted)).deleteSingleIndex(any(), any());
    }

    public void testSetDeleteAfterToNotZero() {
        queryInsightsServiceSpy.getLocalIndexLifecycleManager().setDeleteAfterAndDelete(100);
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteAllTopNIndices();
    }

    public void testSetDeleteAfterToZero() {
        queryInsightsServiceSpy.getLocalIndexLifecycleManager().setDeleteAfterAndDelete(0);
        verify(mockLocalIndexLifecycleManagerSpy, times(1)).deleteAllTopNIndices();
    }

    public void testSetExporterAndReaderType_SwitchFromLocalIndexToNone() throws IOException {
        // Mock current exporter and reader
        queryInsightsServiceSpy.sinkType = SinkType.LOCAL_INDEX;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(mockLocalIndexExporter);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(mockReader);

        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.NONE);
        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(1)).closeExporter(mockLocalIndexExporter);
        verify(queryInsightsReaderFactory, times(1)).closeReader(mockReader);
        // Verify exporter is set to NONE
        assertEquals(SinkType.NONE, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_SwitchFromLocalIndexToDebug() throws IOException {
        // Mock current exporter and reader
        queryInsightsServiceSpy.sinkType = SinkType.LOCAL_INDEX;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(mockLocalIndexExporter);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(mockReader);

        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.DEBUG);
        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(1)).closeExporter(mockLocalIndexExporter);
        verify(queryInsightsReaderFactory, times(1)).closeReader(mockReader);
        // Verify exporter is set to NONE
        assertEquals(SinkType.DEBUG, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_SwitchFromNoneToLocalIndex() throws IOException {
        queryInsightsServiceSpy.sinkType = SinkType.NONE;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(null);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(null);
        // Ignore calls made while constructing the service, since they depend on the default exporter type
        clearInvocations(queryInsightsExporterFactory, queryInsightsReaderFactory);
        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.LOCAL_INDEX);
        // Verify new local index exporter setup
        verify(queryInsightsExporterFactory, times(1)).createLocalIndexExporter(
            eq(TopQueriesService.TOP_QUERIES_EXPORTER_ID),
            anyString(),
            anyString()
        );
        verify(queryInsightsReaderFactory, times(1)).createLocalIndexReader(
            eq(TopQueriesService.TOP_QUERIES_READER_ID),
            anyString(),
            eq(namedXContentRegistry),
            anyInt()
        );
        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(0)).closeExporter(any());
        verify(queryInsightsReaderFactory, times(0)).closeReader(any());
        assertEquals(SinkType.LOCAL_INDEX, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_SwitchFromNoneToDebug() throws IOException {
        queryInsightsServiceSpy.sinkType = SinkType.NONE;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(null);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(null);

        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.DEBUG);
        // Verify new local index exporter setup
        verify(queryInsightsExporterFactory, times(1)).createDebugExporter(eq(TopQueriesService.TOP_QUERIES_EXPORTER_ID));
        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(0)).closeExporter(any());
        verify(queryInsightsReaderFactory, times(0)).closeReader(any());
        assertEquals(SinkType.DEBUG, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_SwitchFromDebugToLocalIndex() throws IOException {
        queryInsightsServiceSpy.sinkType = SinkType.DEBUG;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(mockDebugExporter);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(mockReader);
        // Ignore calls made while constructing the service, since they depend on the default exporter type
        clearInvocations(queryInsightsExporterFactory, queryInsightsReaderFactory);

        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.LOCAL_INDEX);
        // Verify new local index exporter setup
        verify(queryInsightsExporterFactory, times(1)).createLocalIndexExporter(
            eq(TopQueriesService.TOP_QUERIES_EXPORTER_ID),
            anyString(),
            anyString()
        );
        verify(queryInsightsReaderFactory, times(1)).createLocalIndexReader(
            eq(TopQueriesService.TOP_QUERIES_READER_ID),
            anyString(),
            eq(namedXContentRegistry),
            anyInt()
        );
        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(1)).closeExporter(mockDebugExporter);
        verify(queryInsightsReaderFactory, times(1)).closeReader(mockReader);
        assertEquals(SinkType.LOCAL_INDEX, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_SwitchFromDebugToNone() throws IOException {
        queryInsightsServiceSpy.sinkType = SinkType.DEBUG;
        // Mock current exporter and reader
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(mockDebugExporter);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(mockReader);
        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.NONE);

        // Verify local indices are not deleted
        verify(mockLocalIndexLifecycleManagerSpy, times(0)).deleteSingleIndex(any(), any());
        // Verify exporter and reader are closed
        verify(queryInsightsExporterFactory, times(1)).closeExporter(mockDebugExporter);
        verify(queryInsightsReaderFactory, times(1)).closeReader(mockReader);
        assertEquals(SinkType.NONE, queryInsightsServiceSpy.sinkType);
    }

    public void testSetExporterAndReaderType_CloseWithException() throws IOException {
        queryInsightsServiceSpy.sinkType = SinkType.LOCAL_INDEX;
        // Mock current exporter that throws an exception when closing
        when(queryInsightsExporterFactory.getExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID)).thenReturn(mockLocalIndexExporter);
        when(queryInsightsReaderFactory.getReader(TopQueriesService.TOP_QUERIES_READER_ID)).thenReturn(mockReader);
        doThrow(new IOException("Exporter close error")).when(queryInsightsExporterFactory).closeExporter(mockLocalIndexExporter);
        doThrow(new IOException("Reader close error")).when(queryInsightsReaderFactory).closeReader(mockReader);
        // Execute method
        queryInsightsServiceSpy.setExporterAndReaderType(SinkType.DEBUG);
        // Verify exception handling
        verify(queryInsightsExporterFactory, times(1)).closeExporter(mockLocalIndexExporter);
        verify(queryInsightsReaderFactory, times(1)).closeReader(any());
        // Ensure new exporter is still created
        verify(queryInsightsExporterFactory, times(1)).createDebugExporter(TopQueriesService.TOP_QUERIES_EXPORTER_ID);
    }

    public void testGetInitialDelay() {
        //// First Test Case (Normal Case) ////
        Instant instantNormal = Instant.parse("2025-03-26T10:15:30Z");
        Instant startOfNextDayNormal = instantNormal.truncatedTo(ChronoUnit.DAYS).plus(1, ChronoUnit.DAYS);
        final long expectedDelayNormal = Duration.between(instantNormal, startOfNextDayNormal).toMillis();
        assertEquals(expectedDelayNormal, getInitialDelay(instantNormal));

        //// Second Test Case (Edge Case: Midnight UTC) ////
        Instant instantEdge = Instant.parse("2025-03-26T00:00:00Z");
        Instant startOfNextDayEdge = instantEdge.plus(1, ChronoUnit.DAYS);
        final long expectedDelayEdge = Duration.between(instantEdge, startOfNextDayEdge).toMillis();
        assertEquals(expectedDelayEdge, getInitialDelay(instantEdge));
    }

    public void testEnableCollectionClearsQueueWhenAllFeaturesDisabled() {
        // Disable the finished cache so only top-N features control the queue lifecycle
        queryInsightsService.getFinishedQueriesCache().setIdleTimeout(0);

        // Add some records to the queue
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightRecords(5);
        for (SearchQueryRecord record : records) {
            queryInsightsService.addRecord(record);
        }

        // Verify queue has records
        QueryInsightsHealthStats healthStats = queryInsightsService.getHealthStats();
        assertEquals(5, healthStats.getQueryRecordsQueueSize());

        // Disable all features one by one
        queryInsightsService.enableCollection(MetricType.LATENCY, false);
        queryInsightsService.enableCollection(MetricType.CPU, false);

        // Queue should not be cleared yet as MEMORY is still enabled
        healthStats = queryInsightsService.getHealthStats();
        assertEquals(5, healthStats.getQueryRecordsQueueSize());

        // Disable the last feature
        queryInsightsService.enableCollection(MetricType.MEMORY, false);

        // Now the queue should be cleared
        healthStats = queryInsightsService.getHealthStats();
        assertEquals(0, healthStats.getQueryRecordsQueueSize());
    }

    public void testEnableCollectionDoesNotClearQueueWhenOtherFeaturesEnabled() {
        // Add some records to the queue
        List<SearchQueryRecord> records = QueryInsightsTestUtils.generateQueryInsightRecords(5);
        for (SearchQueryRecord record : records) {
            queryInsightsService.addRecord(record);
        }

        // Verify queue has records
        QueryInsightsHealthStats healthStats = queryInsightsService.getHealthStats();
        assertEquals(5, healthStats.getQueryRecordsQueueSize());

        // Disable only LATENCY, but keep CPU and MEMORY enabled
        queryInsightsService.enableCollection(MetricType.LATENCY, false);

        // Queue should NOT be cleared as other features are still enabled
        healthStats = queryInsightsService.getHealthStats();
        assertEquals(5, healthStats.getQueryRecordsQueueSize());

        // Disable CPU as well, but keep MEMORY enabled
        queryInsightsService.enableCollection(MetricType.CPU, false);

        // Queue should still NOT be cleared
        healthStats = queryInsightsService.getHealthStats();
        assertEquals(5, healthStats.getQueryRecordsQueueSize());
    }

    public void testGetFilterByMode_defaultIsNone() {
        assertEquals(FilterByMode.NONE, queryInsightsService.getFilterByMode());
    }

    public void testSetFilterByMode_username() {
        queryInsightsService.setFilterByMode("username");
        assertEquals(FilterByMode.USERNAME, queryInsightsService.getFilterByMode());
    }

    public void testSetFilterByMode_backendRoles() {
        queryInsightsService.setFilterByMode("backend_roles");
        assertEquals(FilterByMode.BACKEND_ROLES, queryInsightsService.getFilterByMode());
    }

    public void testValidateFilterByMode_validValues() {
        // Validation is now enforced at the Setting level via FilterByModeValidator
        FilterByMode.fromString("none");
        FilterByMode.fromString("username");
        FilterByMode.fromString("backend_roles");
    }

    public void testValidateFilterByMode_invalidValue() {
        assertThrows(IllegalArgumentException.class, () -> FilterByMode.fromString("invalid"));
    }

    // Util functions
    private List<AbstractLifecycleComponent> createQueryInsightsServiceWithIndexState(Map<String, IndexMetadata> indexMetadataMap) {
        Settings.Builder settingsBuilder = Settings.builder();
        Settings settings = settingsBuilder.build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        QueryInsightsTestUtils.registerAllQueryInsightsSettings(clusterSettings);
        // Create a mock cluster state with expired indices
        ClusterState state = ClusterStateCreationUtils.stateWithActivePrimary("", true, 1 + randomInt(3), randomInt(2));
        RoutingTable.Builder routingTable = RoutingTable.builder(state.routingTable());
        indexMetadataMap.forEach((indexName, indexMetadata) -> { routingTable.addAsRecovery(indexMetadata); });
        // Update the cluster state with the new indices
        ClusterState updatedState = ClusterState.builder(state)
            .metadata(Metadata.builder(state.metadata()).indices(indexMetadataMap).build())
            .routingTable(routingTable.build())
            .build();
        // Create a new cluster service with the updated state
        ClusterService updatedClusterService = ClusterServiceUtils.createClusterService(
            threadPool,
            state.getNodes().getLocalNode(),
            clusterSettings
        );
        ClusterServiceUtils.setState(updatedClusterService, updatedState);

        ClusterStateResponse mockClusterStateResponse = mock(ClusterStateResponse.class);
        when(mockClusterStateResponse.getState()).thenReturn(updatedState);

        doAnswer(invocation -> {
            ActionListener<ClusterStateResponse> actionListener = invocation.getArgument(1);
            actionListener.onResponse(mockClusterStateResponse);
            return null;
        }).when(clusterAdminClient).state(any(ClusterStateRequest.class), any(ActionListener.class));

        // Initialize the QueryInsightsService with the new cluster service
        QueryInsightsService updatedQueryInsightsService = new QueryInsightsService(
            updatedClusterService,
            threadPool,
            client,
            NoopMetricsRegistry.INSTANCE,
            namedXContentRegistry,
            new QueryInsightsExporterFactory(client, clusterService, threadPool, () -> repositoriesService),
            new QueryInsightsReaderFactory(client)
        );
        updatedQueryInsightsService.enableCollection(MetricType.LATENCY, true);
        updatedQueryInsightsService.enableCollection(MetricType.CPU, true);
        updatedQueryInsightsService.enableCollection(MetricType.MEMORY, true);
        updatedQueryInsightsService.setQueryShapeGenerator(new QueryShapeGenerator(updatedClusterService));
        updatedQueryInsightsService.setLocalIndexLifecycleManager(mockLocalIndexLifecycleManagerSpy);
        // Create a local index exporter with a retention period of 7 days
        updatedQueryInsightsService.queryInsightsExporterFactory.createLocalIndexExporter(TOP_QUERIES_EXPORTER_ID, "YYYY.MM.dd", "");
        return List.of(updatedQueryInsightsService, updatedClusterService);
    }

    public void testGetFinishedQueriesCache() {
        // Test lazy initialization
        FinishedQueriesCache cache1 = queryInsightsService.getFinishedQueriesCache();
        assertNotNull(cache1);

        // Test that subsequent calls return the same instance
        FinishedQueriesCache cache2 = queryInsightsService.getFinishedQueriesCache();
        assertSame(cache1, cache2);
    }

    public void testIsFinishedCacheEnabledWithDefaultTimeout() {
        assertTrue("Finished cache should be enabled with default 5min timeout", queryInsightsService.isFinishedCacheEnabled());
    }

    public void testIsFinishedCacheEnabledReturnsFalseWhenDisabled() {
        queryInsightsService.getFinishedQueriesCache().setIdleTimeout(0);
        assertFalse("Finished cache should be disabled when timeout is 0", queryInsightsService.isFinishedCacheEnabled());
    }

    public void testIsAnyFeatureEnabledReturnsTrueWhenOnlyCacheEnabled() {
        // Disable all top-N features
        queryInsightsService.enableCollection(MetricType.LATENCY, false);
        queryInsightsService.enableCollection(MetricType.CPU, false);
        queryInsightsService.enableCollection(MetricType.MEMORY, false);
        queryInsightsService.enableSearchQueryMetricsFeature(false);

        // Cache is still enabled (default 5min timeout)
        assertTrue("isAnyFeatureEnabled should return true when only cache is enabled", queryInsightsService.isAnyFeatureEnabled());
    }

    public void testIsAnyFeatureEnabledReturnsFalseWhenAllDisabled() {
        // Disable all top-N features
        queryInsightsService.enableCollection(MetricType.LATENCY, false);
        queryInsightsService.enableCollection(MetricType.CPU, false);
        queryInsightsService.enableCollection(MetricType.MEMORY, false);
        queryInsightsService.enableSearchQueryMetricsFeature(false);
        // Disable cache
        queryInsightsService.getFinishedQueriesCache().setIdleTimeout(0);

        assertFalse("isAnyFeatureEnabled should return false when everything is disabled", queryInsightsService.isAnyFeatureEnabled());
    }

    public void testRemoteExporterInitializationWithDefaults() {
        // Verify remote exporter is initialized with default values from settings
        RemoteRepositoryExporter remoteExporter = (RemoteRepositoryExporter) queryInsightsExporterFactory.getExporter(
            TOP_QUERIES_REMOTE_EXPORTER_ID
        );
        assertNotNull(remoteExporter);
        // Default path should be "query-insights"
        assertEquals("query-insights", remoteExporter.getBasePath());
        // Default enabled should be false
        assertFalse(remoteExporter.isEnabled());
    }

    public void testUpdateRemoteExporterEnabledWithNullExporter() {
        // Mock getExporter to return null (simulating shutdown scenario)
        when(queryInsightsExporterFactory.getExporter(TOP_QUERIES_REMOTE_EXPORTER_ID)).thenReturn(null);

        // This should not throw NPE
        try {
            clusterService.getClusterSettings().applySettings(Settings.builder().put("search.insights.top_queries.exporter.remote.enabled", true).build());
        } catch (NullPointerException e) {
            fail("Should not throw NPE when exporter is null");
        }
    }

    public void testUpdateRemoteExporterRepositoryWithNullExporter() {
        // Mock getExporter to return null (simulating shutdown scenario)
        when(queryInsightsExporterFactory.getExporter(TOP_QUERIES_REMOTE_EXPORTER_ID)).thenReturn(null);

        // This should not throw NPE
        try {
            clusterService.getClusterSettings().applySettings(Settings.builder().put("search.insights.top_queries.exporter.remote.repository", "new-repo").build());
        } catch (NullPointerException e) {
            fail("Should not throw NPE when exporter is null");
        }
    }

    public void testUpdateRemoteExporterPathWithNullExporter() {
        // Mock getExporter to return null (simulating shutdown scenario)
        when(queryInsightsExporterFactory.getExporter(TOP_QUERIES_REMOTE_EXPORTER_ID)).thenReturn(null);

        // This should not throw NPE
        try {
            clusterService.getClusterSettings().applySettings(Settings.builder().put("search.insights.top_queries.exporter.remote.path", "new-path").build());
        } catch (NullPointerException e) {
            fail("Should not throw NPE when exporter is null");
        }
    }

    public void testRemoteExporterPathInvalidCharsRejectedAtValidationTime() {
        // An invalid base path must be rejected while validating the update, before it is
        // committed to cluster state and applied. Otherwise the throw lands on the
        // settings-apply path, which aborts cluster state application on the cluster-manager.
        Settings invalid = Settings.builder().put("search.insights.top_queries.exporter.remote.path", "bad path#with@chars").build();

        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class,
            () -> clusterService.getClusterSettings().validateUpdate(invalid)
        );
        // The validator's message is surfaced as the cause of the settings-level rejection.
        assertTrue(e.getMessage().contains("illegal value can't update [search.insights.top_queries.exporter.remote.path]"));
        assertNotNull(e.getCause());
        assertTrue(e.getCause().getMessage().contains("Base path contains invalid characters"));

        // The setting must not have been applied.
        RemoteRepositoryExporter remoteExporter = (RemoteRepositoryExporter) queryInsightsExporterFactory.getExporter(
            TOP_QUERIES_REMOTE_EXPORTER_ID
        );
        assertNotNull(remoteExporter);
        verify(remoteExporter, times(0)).setBasePath("bad path#with@chars");
    }

    public void testRemoteExporterPathInvalidCharsRejectedAtNodeScope() {
        // A node-level (opensearch.yml) value is also validated on read, consistent with the
        // plugin's other validated string settings such as grouping.group_by.
        Settings bad = Settings.builder().put("search.insights.top_queries.exporter.remote.path", "bad path#with@chars").build();
        ClusterSettings badClusterSettings = new ClusterSettings(bad, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        QueryInsightsTestUtils.registerAllQueryInsightsSettings(badClusterSettings);

        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class,
            () -> badClusterSettings.get(QueryInsightsSettings.REMOTE_EXPORTER_PATH)
        );
        assertTrue(e.getMessage().contains("Base path contains invalid characters"));
    }

    public void testRemoteExporterPathValidCharsPassValidation() {
        Settings valid = Settings.builder()
            .put("search.insights.top_queries.exporter.remote.path", "query-insights/path-with_special.chars*()!'")
            .build();

        // Should not throw.
        clusterService.getClusterSettings().validateUpdate(valid);
        clusterService.getClusterSettings().applySettings(valid);
    }

    public void testValidateBasePathAcceptsAndRejects() {
        // Valid values, including the allowed punctuation set and the empty string.
        RemoteRepositoryExporter.validateBasePath("query-insights");
        RemoteRepositoryExporter.validateBasePath("a/b/c");
        RemoteRepositoryExporter.validateBasePath("query-insights/path-with_special.chars*()!'");
        RemoteRepositoryExporter.validateBasePath("");
        RemoteRepositoryExporter.validateBasePath(null);

        // Invalid values.
        for (String invalid : List.of("has space", "has#hash", "has@at", "has\\backslash", "has%percent", "has\nnewline")) {
            IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> RemoteRepositoryExporter.validateBasePath(invalid)
            );
            assertTrue(e.getMessage().contains("Base path contains invalid characters"));
        }
    }

    public void testLiveQueryUserInfoPutGetRemove() {
        String key = QueryInsightsService.buildLiveQueryTaskKey("nodeA", 1);
        UserPrincipalInfo info = new UserPrincipalInfo("alice", List.of("backend1"), List.of("role1"));

        assertNull(queryInsightsService.getLiveQueryUserInfo(key));

        queryInsightsService.putLiveQueryUserInfo(key, info);
        UserPrincipalInfo retrieved = queryInsightsService.getLiveQueryUserInfo(key);
        assertNotNull(retrieved);
        assertEquals("alice", retrieved.getUserName());
        assertEquals(List.of("role1"), retrieved.getRoles());
        assertEquals(List.of("backend1"), retrieved.getBackendRoles());

        queryInsightsService.removeLiveQueryUserInfo(key);
        assertNull(queryInsightsService.getLiveQueryUserInfo(key));
    }

    public void testLiveQueryUserInfoPersistsUntilExplicitRemoval() {
        AtomicLong now = new AtomicLong(0L);
        queryInsightsService.setLiveQueryUserInfoClock(now::get);

        String key = QueryInsightsService.buildLiveQueryTaskKey("nodeA", 2);
        queryInsightsService.putLiveQueryUserInfo(key, new UserPrincipalInfo("bob", List.of(), List.of()));

        // Entry persists regardless of time elapsed (no TTL-on-read)
        now.set(60 * 60 * 1000L); // 1 hour later
        assertNotNull(queryInsightsService.getLiveQueryUserInfo(key));

        // Only removed by explicit call (simulates onRequestEnd cleanup)
        queryInsightsService.removeLiveQueryUserInfo(key);
        assertNull(queryInsightsService.getLiveQueryUserInfo(key));
        assertEquals(0, queryInsightsService.getLiveQueryUserInfoMapSize());
    }

    public void testLiveQueryUserInfoForKeysResolvesOnlyPresentKeys() {
        String present = QueryInsightsService.buildLiveQueryTaskKey("nodeA", 3);
        String absent = QueryInsightsService.buildLiveQueryTaskKey("nodeB", 4);
        queryInsightsService.putLiveQueryUserInfo(present, new UserPrincipalInfo("carol", List.of(), List.of("r")));

        Map<String, UserPrincipalInfo> resolved = queryInsightsService.getLiveQueryUserInfoForKeys(List.of(present, absent));
        assertEquals(1, resolved.size());
        assertTrue(resolved.containsKey(present));
        assertFalse(resolved.containsKey(absent));
        assertEquals("carol", resolved.get(present).getUserName());
    }

    public void testLiveQueryUserInfoForKeysWithNullReturnsEmpty() {
        assertTrue(queryInsightsService.getLiveQueryUserInfoForKeys(null).isEmpty());
    }
}
