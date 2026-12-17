package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.exceptions.CubePopulationBoundException;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeKeyFilter;
import com.cascada.cache.domain.models.cube.CubeKeyFilterOperator;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.CubeOperation;
import com.cascada.cache.domain.models.cube.CubeProjection;
import com.cascada.cache.domain.models.cube.CubeSort;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactCubeStateTest {
    private static final List<String> KEYS = List.of("id", "device");
    private static final Map<CubeMeasure, String> BOTH = Map.of(CubeMeasure.SUM, "s", CubeMeasure.COUNT, "n");

    private static ExactCubeQuery query(Integer limit) {
        return new ExactCubeQuery("facts", "ts", new CubeInterval(0, 3), "", Map.of(), List.of(),
                List.of("id"), Set.of(), "amount", BOTH.keySet(),
                List.of(new CubeProjection(CubeOperation.KEY, "id", "id"),
                        new CubeProjection(CubeOperation.AVG, "amount", "mean"),
                        new CubeProjection(CubeOperation.COUNT, "amount", "n"),
                        new CubeProjection(CubeOperation.SUM, "amount", "s")),
                List.of(new CubeSort("mean", true, false), new CubeSort("id", false, true)), limit, null, null);
    }

    private static ResultFrame frame(long id, Long sum, long count) {
        return ResultFrame.builder().column("id", ColumnType.LONG).column("device", ColumnType.STRING)
                .column("s", ColumnType.LONG).column("n", ColumnType.LONG)
                .row(id, "x", sum, count).build();
    }

    @Test void separateMeasuresAlignByKeyAndCombineWithSharedBuckets() {
        var state = new ExactCubeState(query(null), true, 2, Runnable::run);
        state.add(frame(2, 20L, 2), KEYS, KEYS, "n", BOTH, List.of());
        for (long id : List.of(2L, 1L))
            state.add(frame(id, 10L, 1), KEYS, KEYS, "n", Map.of(CubeMeasure.SUM, "s"), List.of());
        for (long id : List.of(1L, 2L))
            state.add(frame(id, null, 1), KEYS, KEYS, "n", Map.of(CubeMeasure.COUNT, "n"), List.of());
        assertThat(state.finish().rows()).containsExactly(
                Map.of("id", 1L, "mean", 10.0, "s", 10L, "n", 1L),
                Map.of("id", 2L, "mean", 10.0, "s", 30L, "n", 3L));
    }

    @Test void rejectsDifferentGroupsEvenWhenRowCountsMatch() {
        var state = new ExactCubeState(query(null), true, 1, Runnable::run);
        state.add(frame(1, 1L, 1), KEYS, KEYS, "n", Map.of(CubeMeasure.SUM, "s"), List.of());
        state.add(frame(2, null, 1), KEYS, KEYS, "n", Map.of(CubeMeasure.COUNT, "n"), List.of());
        assertThatThrownBy(state::finish).isInstanceOf(IllegalStateException.class);
    }

    @Test void validatesEvenGroupsOutsideTopK() {
        var state = new ExactCubeState(query(1), false, 1, Runnable::run);
        state.add(frame(1, 99L, 1), KEYS, KEYS, "n", BOTH, List.of());
        state.add(frame(2, 1L, (1L << 22) + 1), KEYS, KEYS, "n", BOTH, List.of());
        assertThatThrownBy(state::finish).isInstanceOf(CubePopulationBoundException.class);
    }

    @Test void filteredHighCardinalityTopKMatchesForOneAndFourWorkers() {
        var builder = ResultFrame.builder().column("id", ColumnType.LONG).column("device", ColumnType.STRING)
                .column("s", ColumnType.LONG).column("n", ColumnType.LONG);
        for (long i = 0; i < 70000; i++) {
            builder.row(i, "x", i, 1L).row(i, "y", -i, 1L);
        }
        var input = builder.build();
        var filters = List.of(new CubeKeyFilter("device", CubeKeyFilterOperator.STRING_EQUALS, "x"));
        for (int workers : List.of(1, 4)) {
            try (var pool = Executors.newFixedThreadPool(workers)) {
                var state = new ExactCubeState(query(10), false, workers, pool);
                for (int day = 0; day < 3; day++) state.add(input, KEYS, KEYS, "n", BOTH, filters);
                var result = state.finish();
                assertThat(result.rowCount()).isEqualTo(10);
                for (int i = 0; i < 10; i++) {
                    assertThat(result.longAt(i, 0)).isEqualTo(69999L - i);
                    assertThat(result.doubleAt(i, 1)).isEqualTo(69999.0 - i);
                    assertThat(result.longAt(i, 2)).isEqualTo(3L);
                }
            }
        }
    }
}
