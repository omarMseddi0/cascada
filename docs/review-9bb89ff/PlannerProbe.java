package com.cascada.cache.domain.services.cube;

import com.cascada.cache.domain.models.query.ExactCubePlan;
import com.cascada.cache.domain.models.query.CubeCoverEdge;
import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.ExactCubeFragment;
import com.cascada.cache.domain.models.cube.CubePopulation;
import com.cascada.cache.domain.models.cube.ExactCubeQuery;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.CubeMeasure;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static com.cascada.cache.domain.models.cube.CubeMeasure.COUNT;
import static com.cascada.cache.domain.models.cube.CubeMeasure.SUM;
import static org.assertj.core.api.Assertions.assertThat;

public class PlannerProbe {
    private static final CubePopulation POPULATION = new CubePopulation(
            new ExactCubeSource("path", "table", "schema", "semantics", "scope",
                    Map.of("region", CubeColumnType.STRING, "device", CubeColumnType.LONG), true), "ts", "", "amount");
    private static final CubeInterval WINDOW = new CubeInterval(0, 9);

    public static void main(String[] args) {
        var random=new Random(147811);
        int passed=0;
        var grain=List.of("region");
        for(int days:List.of(1,2,7,30,90,365,730,1460,2048))
        for(int pct:List.of(0,10,25,50,75,90,99,100))
        for(var measures:List.of(Set.of(SUM),Set.of(COUNT),Set.of(SUM,COUNT))){
            var q=query(measures,grain,new CubeInterval(0,days));
            var candidates=new ArrayList<ExactCubeFragment>();
            var ids=new ArrayList<Integer>();
            for(int i=0;i<days;i++) ids.add(i);
            Collections.shuffle(ids,random);
            var cached=Set.copyOf(ids.subList(0,days*pct/100));
            for(int d:cached){
                var f=fragment("b"+d,d,d+1,grain,measures,1);
                candidates.add(f); candidates.add(f);
                candidates.add(fragment("w"+d,d,d+1,List.of("region","device"),measures,1));
            }
            var plan=ExactCubePlanner.select(q,POPULATION,candidates,1);
            Collections.shuffle(candidates,random);
            assertThat(ExactCubePlanner.select(q,POPULATION,candidates,1)).isEqualTo(plan);
            assertThat(plan.isPresent()).isEqualTo(!cached.isEmpty());
            if(plan.isPresent()) for(var m:measures){
                int cursor=0;
                for(var edge:plan.get().covers().get(m)){
                    if(edge.interval().start()!=cursor) throw new AssertionError();
                    while(cursor<edge.interval().end()){
                        if(cached.contains(cursor)!=(edge.fragment()!=null)) throw new AssertionError();
                        cursor++;
                    }
                }
                if(cursor!=days) throw new AssertionError();
            }
            passed++;
        }
        System.out.println("passed="+passed);
    }
    private static ExactCubeQuery query(Set<CubeMeasure> measures, List<String> grain, CubeInterval interval) {
        return new ExactCubeQuery("path", "ts", interval, "", Map.of(), List.of(), grain, Set.of(), "amount", measures, List.of(), List.of(),
                null, null, null);
    }

    private static ExactCubeFragment fragment(String id, long start, long end, List<String> grain,
                                               Set<CubeMeasure> measures, int bytes) {
        return new ExactCubeFragment(id, POPULATION, new CubeInterval(start, end), grain, measures, 1, bytes, bytes, "");
    }
}
