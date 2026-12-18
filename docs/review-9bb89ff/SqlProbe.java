import com.cascada.sql.infra.calcite.*;
import com.cascada.sql.infra.configs.*;
import com.cascada.sql.infra.configs.models.*;
import com.cascada.cache.domain.services.hashing.QueryHashGenerator;
import java.util.*;
class SqlProbe {
 public static void main(String[] args) {
  var cat=new TableCatalog().register(RegisteredTable.of("traffic","/t",Map.of("ts","ts","country","c","bytes","b"),"ts"));
  var tr=new LogicalToPhysicalSqlTranslator(300,cat);
  var fac=new CalciteCanonicalObjectFactory();
  var cube=new ExactCubeSqlAdapter(Set.of("/t"),"ts");
  for(String sql:List.of(
   "WITH events AS (SELECT country AS market, bytes AS volume, ts AS event_time FROM traffic), renamed AS (SELECT market AS territory, volume AS metric, event_time AS timestamp_value FROM events), aggregated AS (SELECT territory, SUM(metric) AS total FROM renamed WHERE timestamp_value >= 0 AND timestamp_value < 259200 GROUP BY territory) SELECT * FROM aggregated ORDER BY total DESC",
   "WITH traffic AS (SELECT bytes AS country FROM traffic), projected AS (SELECT * FROM traffic) SELECT country FROM projected",
   "WITH q(t,x) AS (SELECT ts,bytes FROM traffic) SELECT t, SUM(x) AS v FROM q GROUP BY t",
   "WITH q AS (SELECT ts AS t,bytes AS x FROM traffic) SELECT t, SUM(x) AS v FROM q GROUP BY t",
   "SELECT ts AS t,SUM(bytes) AS v FROM traffic GROUP BY t",
   "SELECT country,SUM(bytes) AS v FROM traffic WHERE ts >= 0 AND ts < 86400 GROUP BY country",
   "SELECT country AS market,SUM(bytes) AS volume FROM traffic WHERE ts BETWEEN 86400 AND 172799 GROUP BY country",
   "SELECT country,SUM(bytes) AS v FROM traffic WHERE ts > -1 AND ts <= 86399 GROUP BY country",
   "SELECT country,SUM(bytes) AS v FROM traffic WHERE 0 <= ts AND 86400 > ts GROUP BY country",
   "SELECT country,SUM(z) AS v FROM (SELECT country,ts,SUM(bytes) AS z FROM traffic WHERE ts>=0 AND ts<86400 GROUP BY country,ROLLUP(ts)) q GROUP BY country",
   "SELECT country, SUM(bytes) AS v FROM traffic WHERE ts>=0 AND ts<86400 GROUP BY country ORDER BY country",
   "SELECT t.country FROM traffic t WHERE EXISTS (SELECT 1 FROM traffic s WHERE s.bytes=t.bytes)",
   "WITH q AS (SELECT country,bytes FROM traffic) SELECT q.country FROM q JOIN traffic t ON q.country=t.country",
   "SELECT * FROM (SELECT country,bytes FROM traffic) q WHERE q.country='x'")) {
   System.out.println(sql);
   try{
    var p=tr.translateToPhysicalSql(sql);System.out.println(p);
    System.out.println("cube "+cube.recognize(p));
    var c=fac.canonicalize(p);
    System.out.println(c.physicalSql()+" "+c.timeRange()+" "+new QueryHashGenerator().generateQueryHash(c)+" "+c.logicSignature());
   } catch(Exception e){System.out.println(e);}
  }
 }
}
