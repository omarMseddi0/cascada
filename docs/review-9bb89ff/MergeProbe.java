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

public class MergeProbe {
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

    public static void main(String[] args) {
        var builder = ResultFrame.builder().expectedRows(1_000_000)
                .column("id", ColumnType.LONG).column("device", ColumnType.STRING)
                .column("s", ColumnType.LONG).column("n", ColumnType.LONG);
        for (long i=0;i<500000;i++) builder.row(i,"x",i,1L).row(i,"y",-i,1L);
        var frame=builder.build();
        var filter=List.of(new CubeKeyFilter("device",CubeKeyFilterOperator.STRING_EQUALS,"x"));
        try(var one=Executors.newFixedThreadPool(1);var four=Executors.newFixedThreadPool(4)){
            for(int round=0;round<=10;round++) for(int workers:round%2==0?List.of(1,4):List.of(4,1)){
                long start=System.nanoTime();
                var state=new ExactCubeState(query(10),false,workers,workers==1?one:four);
                for(int day=0;day<3;day++) state.add(frame,KEYS,KEYS,"n",BOTH,filter);
                long added=System.nanoTime();
                var result=state.finish();
                long end=System.nanoTime();
                assertThat(result.rowCount()).isEqualTo(10);
                for(int i=0;i<10;i++){
                    long id=499999L-i;
                    assertThat(result.longAt(i,0)).isEqualTo(id);
                    assertThat(result.doubleAt(i,1)).isEqualTo((double)id);
                    assertThat(result.longAt(i,2)).isEqualTo(3L);
                    assertThat(result.longAt(i,3)).isEqualTo(3*id);
                }
                System.out.println(round+","+workers+","+(added-start)+","+(end-added)+","+(end-start));
            }
        }
    }
}
