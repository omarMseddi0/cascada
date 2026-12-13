package com.cascada.cache.domain.models.cube;

import com.cascada.cache.domain.models.merge.AverageIngredients;
import java.util.Objects;
import java.util.Set;

/** Physical columns in the ordinary payload. COUNT also proves the integral sum's population bound. */
public record CubeColumns(String sum, String count) {
    public static final String SUPPORT_COUNT = AverageIngredients.RESERVED_PREFIX + "support_count";

    public CubeColumns {
        Objects.requireNonNull(count);
        if (count.isBlank() || count.equals(sum)) throw new IllegalArgumentException("invalid measure columns");
    }

    public static CubeColumns average(String alias) {
        return new CubeColumns(AverageIngredients.sumColumn(alias), AverageIngredients.countColumn(alias));
    }

    public Set<CubeMeasure> measures() {
        return sum == null ? Set.of(CubeMeasure.COUNT) : Set.of(CubeMeasure.SUM, CubeMeasure.COUNT);
    }

    public String column(CubeMeasure measure) {
        return measure == CubeMeasure.COUNT ? count : Objects.requireNonNull(sum);
    }
}
