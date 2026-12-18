/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.rules.model;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.opensearch.Version;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.test.OpenSearchTestCase;

/**
 * Tests for the {@link Attribute} class, focusing on version compatibility
 * for rolling upgrades between different OpenSearch versions.
 */
public class AttributeTests extends OpenSearchTestCase {

    /**
     * Test that SOURCE attribute works correctly within same version (3.5+)
     */
    public void testSourceAttributeSameNewVersion() throws IOException {
        String sourceString = "{\"size\":5,\"query\":{\"term\":{\"field\":\"value\"}}}";
        SourceString sourceStringObj = new SourceString(sourceString);

        // Both write and read with 3.5+ version
        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.fromString("3.5.0"));
        Attribute.writeValueTo(out, sourceStringObj);

        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.fromString("3.5.0"));
        Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);

        assertTrue("Should remain as SourceString", result instanceof SourceString);
        assertEquals("String content should match", sourceString, ((SourceString) result).getValue());
    }

    /**
     * Test version boundary conditions around V_3_5_0
     */
    public void testVersionBoundaryConditions() throws IOException {
        String sourceString = "{\"query\":{\"match_all\":{}}}";
        SourceString sourceStringObj = new SourceString(sourceString);

        // Test exactly at version boundary
        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.V_3_5_0);
        Attribute.writeValueTo(out, sourceStringObj);

        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.V_3_5_0);
        Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);

        assertTrue("Should handle V_3_5_0 as SourceString", result instanceof SourceString);
        assertEquals("Content should match", sourceString, ((SourceString) result).getValue());
    }

    /**
     * Test realistic scenario: 3.5+ node reading index data written by 3.3 node
     * This simulates reading old index data after a node upgrade
     */
    public void testReadingOldIndexData() throws IOException {
        // Use a simple SearchSourceBuilder that doesn't require NamedWriteableRegistry
        SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().size(100);

        // Simulate data written to index by 3.3 node
        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.fromString("3.3.0"));
        Attribute.writeValueTo(out, sourceBuilder);

        // Simulate 3.5+ node reading from that index
        // The stream version reflects the original writer (3.3), not the current reader
        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.fromString("3.3.0")); // This is key - version reflects the data format
        Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);

        // Result should be a SourceString (converted from SearchSourceBuilder)
        assertTrue("Should read as SourceString", result instanceof SourceString);
        assertNotNull("Result should not be null", result);

        // Verify the string contains the original query information
        String resultString = ((SourceString) result).getValue();
        assertTrue("Should contain \"size\":100", resultString.contains("100"));
    }

    /**
     * Test 3.5+ node writing to old node (< 3.5)
     * SourceString should be converted to SearchSourceBuilder object
     */
    public void testNewNodeWriteToOldNode() throws IOException {
        // Use a SearchSourceBuilder directly to ensure size is preserved
        SearchSourceBuilder originalBuilder = new SearchSourceBuilder().size(10);
        String sourceString = originalBuilder.toString();
        SourceString sourceStringObj = new SourceString(sourceString);

        // 3.5+ node writing to 3.3 node
        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.fromString("3.3.0"));
        Attribute.writeValueTo(out, sourceStringObj);

        // Old node reading - should get SearchSourceBuilder object
        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.fromString("3.3.0"));
        Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);

        assertTrue("Should convert to SourceString", result instanceof SourceString);
        String resultString = ((SourceString) result).getValue();
        assertNotNull("Result string should not be null", resultString);
        assertTrue("Should contain \"size\":10", resultString.contains("\"size\":10"));
    }

    /**
     * Test 3.5+ node writing to old node with invalid JSON
     * Should fallback to dummy SearchSourceBuilder
     */
    public void testNewNodeWriteToOldNodeInvalidJson() throws IOException {
        String invalidJson = "invalid json string";
        SourceString sourceStringObj = new SourceString(invalidJson);

        // 3.5+ node writing to 3.3 node with invalid JSON
        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.fromString("3.3.0"));
        Attribute.writeValueTo(out, sourceStringObj);

        // Should not throw exception, should write dummy object
        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.fromString("3.3.0"));
        Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);

        assertTrue("Should handle invalid JSON gracefully", result instanceof SourceString);
        assertNotNull("Should not be null", result);
    }

    /**
     * NamedXContentRegistry.EMPTY cannot parse a query or aggregation clause. Converting such a source for a
     * node before 3.5 must fall back to an empty source instead of failing.
     */
    public void testNewNodeWriteToOldNodeQuerySource() throws IOException {
        List<String> sources = List.of(
            new SearchSourceBuilder().query(QueryBuilders.termQuery("user", "alice")).toString(),
            new SearchSourceBuilder().size(0).aggregation(AggregationBuilders.terms("by_user").field("user")).toString()
        );
        for (String source : sources) {
            assertNull(SourceString.toSearchSourceBuilder(source, NamedXContentRegistry.EMPTY));
            for (Version version : List.of(Version.V_2_19_0, Version.V_3_0_0, Version.V_3_4_0)) {
                BytesStreamOutput out = new BytesStreamOutput();
                out.setVersion(version);
                Attribute.writeValueTo(out, new SourceString(source));
                out.writeString("next-field");

                StreamInput in = out.bytes().streamInput();
                in.setVersion(version);
                Object result = Attribute.readAttributeValue(in, Attribute.SOURCE);
                assertEquals(new SearchSourceBuilder().toString(), ((SourceString) result).getValue());
                assertEquals("next-field", in.readString());
            }
        }
    }

    /**
     * A record whose source has a query still serializes for a node before 3.5, so the node response
     * does not fail. The other attributes arrive intact.
     */
    public void testRecordWithQuerySourceSerializesToOldNode() throws IOException {
        String source = new SearchSourceBuilder().query(QueryBuilders.termQuery("user", "alice")).toString();
        Map<Attribute, Object> attributes = new HashMap<>();
        attributes.put(Attribute.SOURCE, new SourceString(source));
        attributes.put(Attribute.NODE_ID, "node-1");
        SearchQueryRecord record = new SearchQueryRecord(123L, Map.of(MetricType.LATENCY, new Measurement(7L)), attributes, "query-id");

        BytesStreamOutput out = new BytesStreamOutput();
        out.setVersion(Version.V_3_4_0);
        record.writeTo(out);

        StreamInput in = out.bytes().streamInput();
        in.setVersion(Version.V_3_4_0);
        SearchQueryRecord copy = new SearchQueryRecord(in);
        assertEquals("node-1", copy.getAttributes().get(Attribute.NODE_ID));
        assertEquals(new SearchSourceBuilder().toString(), ((SourceString) copy.getAttributes().get(Attribute.SOURCE)).getValue());
        assertEquals(0, in.available());
    }

    public void testWriteEmptyAttributeMap() throws IOException {
        assertEmptyAttributeMapRoundTrip(Map.of());
    }

    public void testWriteAttributeMapWithOnlyUnsupportedAttributes() throws IOException {
        assertEmptyAttributeMapRoundTrip(Map.of(Attribute.USER_ROLES, new String[] { "admin" }, Attribute.FAILED, true));
    }

    private void assertEmptyAttributeMapRoundTrip(Map<Attribute, Object> attributes) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setVersion(Version.V_3_4_0);
            Attribute.writeAttributeMap(out, attributes);
            out.writeString("next-field");
            try (StreamInput in = out.bytes().streamInput()) {
                in.setVersion(Version.V_3_4_0);
                assertEquals(0, in.readVInt());
                assertEquals("next-field", in.readString());
                assertEquals(0, in.available());
            }
        }
    }

    public void testUnknownAttributeFailsWithoutGuessingValueEncoding() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeVInt(1);
            out.writeString("unknown_attribute");
            // A future attribute could use a bespoke codec, so a generic skip is unsafe.
            out.writeString("bespoke-value");
            try (StreamInput in = out.bytes().streamInput()) {
                expectThrows(IllegalArgumentException.class, () -> Attribute.readAttributeMap(in));
                assertEquals("bespoke-value", in.readString());
            }
        }
    }
}
