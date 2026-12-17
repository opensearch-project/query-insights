/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.plugin.insights.rules.model;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.lucene.util.ArrayUtil;
import org.opensearch.Version;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.tasks.resourcetracker.TaskResourceInfo;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.search.builder.SearchSourceBuilder;

/**
 * Valid attributes for a search query record
 */
public enum Attribute {
    /**
     * The search query type
     */
    SEARCH_TYPE(Version.V_2_16_0),
    /**
     * The search query source
     */
    SOURCE(Version.V_2_16_0),
    /**
     * Total shards queried
     */
    TOTAL_SHARDS(Version.V_2_16_0),
    /**
     * The indices involved
     */
    INDICES(Version.V_2_16_0),
    /**
     * The per phase level latency map for a search query
     */
    PHASE_LATENCY_MAP(Version.V_2_16_0),
    /**
     * The node id for this request
     */
    NODE_ID(Version.V_2_16_0),
    /**
     * Tasks level resource usages in this request
     */
    TASK_RESOURCE_USAGES(Version.V_2_16_0),
    /**
     * Custom search request labels
     */
    LABELS(Version.V_2_16_0),
    /**
     * Query Group hashcode
     */
    QUERY_GROUP_HASHCODE(Version.V_2_19_0),
    /**
     * Grouping type of the query record (none, similarity)
     */
    GROUP_BY(Version.V_2_19_0),
    /**
     * The description of the search query, often used in live queries.
     */
    DESCRIPTION(Version.V_3_0_0),
    /**
     * A map indicating for which metric type(s) this record was in the Top N
     */
    TOP_N_QUERY(Version.V_3_1_0, Version.V_2_19_3),

    /**
     * The WLM query group ID associated with the query.
     */
    WLM_GROUP_ID(Version.V_3_3_0),

    /**
     * Whether the search's task was cancelled before the search ended.
     */
    IS_CANCELLED(Version.V_3_1_0),

    /**
     * The username who initiated the search query.
     */
    USERNAME(Version.V_3_5_0),

    /**
     * The roles of the user who initiated the search query.
     */
    USER_ROLES(Version.V_3_5_0),

    /**
     * The backend roles of the user who initiated the search query.
     */
    BACKEND_ROLES(Version.V_3_6_0),

    /**
     * Indicates if the source was truncated due to length limits.
     */
    SOURCE_TRUNCATED(Version.V_3_5_0),

    /**
     * Indicates if the search request failed during execution.
     */
    FAILED(Version.V_3_6_0),

    /** Query language: DSL, SQL or PPL. */
    QUERY_SOURCE(Version.V_3_11_0),

    /**
     * On a SQL/PPL query's record: the query as written, cut to max_source_length. It's kept out of
     * {@link #SOURCE}, which readers parse as a DSL body.
     */
    QUERY_TEXT(Version.V_3_11_0),

    /** On a SQL/PPL query's record: the searches it ran, as {@link ChildSearches}. */
    CHILD_SEARCHES(Version.V_3_11_0);

    private final Version introducedVersion;
    private final Version backportVersion;

    // Every new attribute must declare the first release whose reader recognizes its name.
    Attribute(Version introducedVersion) {
        this(introducedVersion, null);
    }

    Attribute(Version introducedVersion, Version backportVersion) {
        this.introducedVersion = introducedVersion;
        this.backportVersion = backportVersion;
    }

    private boolean isSupportedBy(Version version) {
        return version.onOrAfter(introducedVersion)
            // A 2.x backport does not imply support in an earlier 3.x release.
            || (backportVersion != null && version.major == backportVersion.major && version.onOrAfter(backportVersion));
    }

    /**
     * Write only attributes recognized by the receiving node. Filter before writing the map
     * so its entry count matches the number of key/value pairs on the wire. The original
     * record remains intact for local use and responses to newer nodes.
     *
     * @param out the output stream, carrying the negotiated transport version
     * @param attributes the record's attributes
     * @throws IOException if serialization fails
     */
    public static void writeAttributeMap(StreamOutput out, Map<Attribute, Object> attributes) throws IOException {
        Map<Attribute, Object> supportedAttributes = new LinkedHashMap<>();
        for (Map.Entry<Attribute, Object> entry : attributes.entrySet()) {
            if (entry.getKey().isSupportedBy(out.getVersion())) {
                supportedAttributes.put(entry.getKey(), entry.getValue());
            }
        }
        out.writeMap(supportedAttributes, Attribute::writeTo, Attribute::writeValueTo);
    }

    /**
     * Read an Attribute from a StreamInput
     *
     * @param in the StreamInput to read from
     * @return Attribute
     * @throws IOException IOException
     */
    static Attribute readFromStream(final StreamInput in) throws IOException {
        return Attribute.valueOf(in.readString().toUpperCase(Locale.ROOT));
    }

    /**
     * Write Attribute to a StreamOutput
     *
     * @param out       the StreamOutput to write
     * @param attribute the Attribute to write
     * @throws IOException IOException
     */
    static void writeTo(final StreamOutput out, final Attribute attribute) throws IOException {
        out.writeString(attribute.toString());
    }

    /**
     * Write Attribute value to a StreamOutput
     *
     * @param out            the StreamOutput to write
     * @param attributeValue the Attribute value to write
     * @throws IOException exception
     */
    @SuppressWarnings("unchecked")
    public static void writeValueTo(StreamOutput out, Object attributeValue) throws IOException {
        if (attributeValue instanceof List) {
            out.writeList((List<? extends Writeable>) attributeValue);
        } else if (attributeValue instanceof SourceString) {
            if (out.getVersion().onOrAfter(Version.V_3_5_0)) {
                out.writeString(((SourceString) attributeValue).getValue());
            } else {
                // Convert source to SearchSourceBuilder
                String sourceStr = ((SourceString) attributeValue).getValue();
                SearchSourceBuilder ssb = SourceString.toSearchSourceBuilder(sourceStr, NamedXContentRegistry.EMPTY);
                if (ssb == null) {
                    ssb = new SearchSourceBuilder();
                }
                ssb.writeTo(out);
            }
        } else if (attributeValue instanceof SearchSourceBuilder) {
            ((SearchSourceBuilder) attributeValue).writeTo(out);
        } else if (attributeValue instanceof GroupingType) {
            out.writeString(((GroupingType) attributeValue).getValue());
        } else if (attributeValue instanceof ChildSearches) {
            ((ChildSearches) attributeValue).writeTo(out);
        } else {
            out.writeGenericValue(attributeValue);
        }
    }

    /**
     * Read attribute value from the input stream given the Attribute type
     *
     * @param in        the {@link StreamInput} input to read
     * @param attribute attribute type to differentiate between Source and others
     * @return parse value
     * @throws IOException IOException
     */
    public static Object readAttributeValue(StreamInput in, Attribute attribute) throws IOException {
        if (attribute == Attribute.TASK_RESOURCE_USAGES) {
            return in.readList(TaskResourceInfo::readFromStream);
        } else if (attribute == Attribute.SOURCE) {
            if (in.getVersion().onOrAfter(Version.V_3_5_0)) {
                return new SourceString(in.readString());
            } else {
                return new SourceString(new SearchSourceBuilder(in).toString());
            }
        } else if (attribute == Attribute.GROUP_BY) {
            return GroupingType.valueOf(in.readString().toUpperCase(Locale.ROOT));
        } else if (attribute == Attribute.CHILD_SEARCHES) {
            return new ChildSearches(in);
        } else {
            return in.readGenericValue();
        }
    }

    /**
     * Read attribute map from the input stream
     *
     * @param in the {@link StreamInput} to read
     * @return parsed attribute map
     * @throws IOException IOException
     */
    public static Map<Attribute, Object> readAttributeMap(StreamInput in) throws IOException {
        int size = readArraySize(in);
        if (size == 0) {
            return Collections.emptyMap();
        }
        Map<Attribute, Object> map = new HashMap<>(size);

        for (int i = 0; i < size; i++) {
            Attribute key = readFromStream(in);
            Object value = readAttributeValue(in, key);
            map.put(key, value);
        }
        return map;
    }

    private static int readArraySize(StreamInput in) throws IOException {
        final int arraySize = in.readVInt();
        if (arraySize > ArrayUtil.MAX_ARRAY_LENGTH) {
            throw new IllegalStateException("array length must be <= to " + ArrayUtil.MAX_ARRAY_LENGTH + " but was: " + arraySize);
        }
        if (arraySize < 0) {
            throw new NegativeArraySizeException("array size must be positive but was: " + arraySize);
        }
        return arraySize;
    }

    @Override
    public String toString() {
        return this.name().toLowerCase(Locale.ROOT);
    }
}
