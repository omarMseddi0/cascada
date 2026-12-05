package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;

public interface ReadExactCubePort {
    List<ExactCubeFragment> candidates(CubePopulation population, CubeInterval interval,
                                       List<String> grain, Set<CubeMeasure> measures);

    /** Look up candidate buckets in disjoint time ranges. */
    default List<ExactCubeFragment> candidates(CubePopulation population, List<CubeInterval> intervals,
                                               List<String> grain, Set<CubeMeasure> measures) {
        return intervals.stream().flatMap(interval -> candidates(population, interval, grain, measures).stream()).toList();
    }

    void visitBuckets(List<ExactCubeFragment> manifests, BiConsumer<Integer, Optional<ResultFrame>> visitor);
}
