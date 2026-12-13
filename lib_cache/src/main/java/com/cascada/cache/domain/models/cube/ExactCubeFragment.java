package com.cascada.cache.domain.models.cube;

import java.util.List;
import java.util.Set;
import lombok.Builder;

/** Published manifest of a complete pre-HAVING, pre-sort, pre-limit frame. */
@Builder
public record ExactCubeFragment(String generation, CubePopulation population, CubeInterval interval,
                                List<String> grain, Set<CubeMeasure> measures, int rows,
                                int compressedBytes, int decodedBytes, String digest, String bucketKey, CubeColumns columns,
                                String sourceCertificate) {
    public ExactCubeFragment(String generation, CubePopulation population, CubeInterval interval,
                             List<String> grain, Set<CubeMeasure> measures, int rows,
                             int compressedBytes, int decodedBytes, String digest) {
        this(generation, population, interval, grain, measures, rows, compressedBytes, decodedBytes, digest, "", CubeColumns.average(""), "");
    }

    public ExactCubeFragment {
        grain = List.copyOf(grain);
        measures = Set.copyOf(measures);
    }

}
