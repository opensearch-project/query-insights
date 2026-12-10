/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.rules.resthandler.top_queries;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.opensearch.client.Request;
import org.opensearch.client.ResponseException;
import org.opensearch.plugin.insights.QueryInsightsRestTestCase;
import org.opensearch.plugin.insights.settings.QueryInsightsSettings;

/**
 * Runs a search that its {@code cancel_after_time_interval} cancels, and checks that Query Insights
 * records it as cancelled.
 */
public class CancelledSearchRestIT extends QueryInsightsRestTestCase {

    private static final String INDEX = "cancelled-search-index";
    private static final int DOCUMENTS = 2000;
    private static final String FINISHED_QUERIES_URI = QueryInsightsSettings.LIVE_QUERIES_BASE_URI + "?use_finished_cache=true";

    /**
     * A script query that loops for every document, so the search runs many times longer than its
     * {@code cancel_after_time_interval}. The loop stays well under the million iterations Painless
     * allows one run of a script.
     */
    private static final String SLOW_SEARCH = "{ \"size\": 0, \"query\": { \"script\": { \"script\": { \"lang\": \"painless\", \"source\": "
        + "\"long x = 0; for (int i = 0; i < 300000; ++i) { x = (x * 31 + i) % 1000003; } return x >= 0;\" } } } }";

    public void testACancelledSearchIsRecordedAsCancelled() throws Exception {
        try {
            // Disable first to clear the queries other tests left.
            updateClusterSettings(this::disableTopQueriesSettings);
            waitForSettingsDisabled("latency");
            updateClusterSettings(this::defaultTopQueriesSettings);
            waitForSettingsPropagation("latency");
            indexDocuments();
            // A node keeps no finished queries until the API has been read on it, and the client goes round the nodes.
            for (int i = 0; i < 10; i++) {
                client().performRequest(new Request("GET", FINISHED_QUERIES_URI));
            }

            Request search = new Request("POST", "/" + INDEX + "/_search");
            search.addParameter("cancel_after_time_interval", "100ms");
            search.setJsonEntity(SLOW_SEARCH);
            try {
                client().performRequest(search);
            } catch (ResponseException e) {
                // A cancelled search usually fails. How it was recorded is checked below.
            }

            assertBusy(() -> {
                Map<String, Object> topQueries = entityAsMap(
                    client().performRequest(new Request("GET", "/_insights/top_queries?type=latency"))
                );
                assertTrue(
                    "Expected a top query on [" + INDEX + "] with is_cancelled set, got " + topQueries,
                    anyOnTheIndex(topQueries.get("top_queries"), "is_cancelled", true)
                );
            }, 60, TimeUnit.SECONDS);

            Map<String, Object> liveQueries = entityAsMap(client().performRequest(new Request("GET", FINISHED_QUERIES_URI)));
            assertTrue(
                "Expected a finished query on [" + INDEX + "] with the status cancelled, got " + liveQueries,
                anyOnTheIndex(liveQueries.get("finished_queries"), "status", "cancelled")
            );
        } finally {
            updateClusterSettings(this::disableTopQueriesSettings);
            try {
                client().performRequest(new Request("DELETE", "/" + INDEX));
            } catch (ResponseException e) {
                // The index was never created.
            }
        }
    }

    private void indexDocuments() throws IOException {
        createIndexWithSettings(INDEX);
        StringBuilder documents = new StringBuilder();
        for (int i = 0; i < DOCUMENTS; i++) {
            documents.append("{ \"index\": {} }\n{ \"number\": ").append(i).append(" }\n");
        }
        Request bulk = new Request("POST", "/" + INDEX + "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity(documents.toString());
        client().performRequest(bulk);
    }

    /** Whether one of the records is of a search on the test's index and has {@code value} in {@code field}. */
    @SuppressWarnings("unchecked")
    private static boolean anyOnTheIndex(Object records, String field, Object value) {
        return records instanceof List<?> list
            && list.stream()
                .map(record -> (Map<String, Object>) record)
                .anyMatch(
                    record -> record.get("indices") instanceof List<?> indices && indices.contains(INDEX) && value.equals(record.get(field))
                );
    }
}
