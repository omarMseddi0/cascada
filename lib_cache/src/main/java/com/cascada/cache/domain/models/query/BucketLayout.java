package com.cascada.cache.domain.models.query;

import com.cascada.cache.domain.models.cube.CubeColumns;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** A bucket has stable physical labels. A request can project those columns under its own aliases. */
@lombok.EqualsAndHashCode
public final class BucketLayout {
    public static final BucketLayout ORIGINAL = new BucketLayout(
            HashComponents.of(List.of(), List.of(), List.of()), List.of(), Map.of(), Set.of());

    private final HashComponents identity;
    private final List<String> projections;
    private final Map<String, String> labels;
    private final Map<String, String> writeNames;
    private final Map<String, String> readNames;

    public BucketLayout(HashComponents identity, List<String> projections, Map<String, String> labels,
                        Set<String> averages) {
        this.identity = identity;
        this.projections = List.copyOf(projections);
        this.labels = Map.copyOf(labels);
        var names = new HashMap<String, String>();
        labels.forEach((requested, stored) -> {
            if (averages.contains(requested)) {
                names.put(AverageIngredients.sumColumn(requested), AverageIngredients.sumColumn(stored));
                names.put(AverageIngredients.countColumn(requested), AverageIngredients.countColumn(stored));
                names.put(AverageIngredients.nativeColumn(requested), AverageIngredients.nativeColumn(stored));
                names.put(AverageIngredients.typeColumn(requested), AverageIngredients.typeColumn(stored));
            } else if (!requested.equals(stored)) {
                names.put(requested, stored);
            }
        });
        writeNames = Map.copyOf(names);
        var reverse = new HashMap<String, String>();
        names.forEach((requested, stored) -> reverse.put(stored, requested));
        readNames = Map.copyOf(reverse);
    }

    public HashComponents identity() { return identity; }
    public List<String> projections() { return projections; }
    public String storedLabel(String name) { return labels.getOrDefault(name, name); }
    public ResultFrame store(ResultFrame frame) { return rename(frame, writeNames); }
    public ResultFrame restore(ResultFrame frame) {
        if (frame.columnNames().contains(CubeColumns.SUPPORT_COUNT)) {
            var visible = frame.columnNames().stream().filter(name -> !name.equals(CubeColumns.SUPPORT_COUNT)).toList();
            return frame.project(visible, visible.stream().map(name -> readNames.getOrDefault(name, name)).toList());
        }
        return rename(frame, readNames);
    }

    private static ResultFrame rename(ResultFrame frame, Map<String, String> names) {
        if (names.isEmpty()) return frame;
        var columns = frame.columnNames();
        var renamed = columns.stream().map(name -> names.getOrDefault(name, name)).toList();
        return columns.equals(renamed) ? frame : frame.project(columns, renamed);
    }
}
