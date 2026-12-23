package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;

/**
 * Graph metadata carried on every {@link GraphUrdData} node.
 *
 * <ul>
 *   <li>{@code sharedSubgraphId}: full 64-char lowercase hex SHA-256 of the shared subgraph (the sensor's
 *       location block with firmware version and update time). This is the content-addressed dedup key: the
 *       unit of dedup is the shared block, not the sensor id. {@code null} while metadata has not yet joined.</li>
 *   <li>{@code depth}: longest path from a source node (source/map readings are depth 0, the join node depth 1,
 *       the window aggregate depth {@code maxParentDepth + 1}).</li>
 *   <li>{@code fanIn}: number of direct parents of the node (join = 2, or 1 while metadata is pending;
 *       aggregate = window tuple count).</li>
 * </ul>
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class ProvenanceGraphMeta implements Serializable {

    private String sharedSubgraphId;
    private int depth;
    private int fanIn;
}
