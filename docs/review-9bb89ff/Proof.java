package com.cascada.cache.domain.services.cube;
import com.cascada.sql.infra.calcite.*;
import com.cascada.sql.infra.configs.*;
import com.cascada.sql.infra.configs.models.*;
import com.cascada.fabric.domain.services.*;
import com.cascada.fabric.infra.manifest.*;
import com.cascada.sparkconfig.domain.services.*;
import com.cascada.app.app.models.ServerSettings;
import java.util.*;
import org.apache.spark.sql.SparkSession;
public class Proof {
 public static void main(String[] args) {
  var svc=new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit);
  for(var settings:List.of(Map.of("CASCADA_HTTP_PORT","9090"),Map.of("CASCADA_EXECUTOR_MEMORY","9223372036854775807g"))) {
   var v=svc.prepareClusterSettings(settings);
   System.out.println(v.capacity()+" "+v.ports());
   new ClusterManifestRenderer().render(v);
   try {new ServerSettings(v.ports().http(),v.ports().grpc(),java.time.Duration.ofSeconds(30));}
   catch(IllegalArgumentException ex){System.out.println(ex);}
  }
  for(long n:new long[]{4194304,4194305,500000000}) {
   try {ExactCubeState.checkPopulation(n);System.out.println("accepted "+n);}
   catch(Exception ex){System.out.println(ex);}
  }
  var cat=new TableCatalog().register(RegisteredTable.of("traffic","/t",Map.of("ts","ts","country","c","bytes","b"),"ts"));
  var tr=new LogicalToPhysicalSqlTranslator(300,cat);
  var s=SparkSession.builder().master("local[2]").appName("audit").getOrCreate();
  s.sparkContext().setLogLevel("ERROR");
  try {
   s.sql("CREATE OR REPLACE TEMP VIEW fixture AS SELECT * FROM VALUES ('TN',1L,3),('TN',2L,4) AS t(c,ts,b)");
   for(String q:List.of("SELECT country,SUM(z) AS v FROM (SELECT country,ts,SUM(bytes) AS z FROM traffic WHERE ts>=0 AND ts<86400 GROUP BY country,ROLLUP(ts)) q GROUP BY country",
    "WITH q(t,x) AS (SELECT ts,bytes FROM traffic) SELECT t, SUM(x) AS v FROM q GROUP BY t",
    "WITH q AS (SELECT ts AS t,bytes AS x FROM traffic) SELECT t, SUM(x) AS v FROM q GROUP BY t")) {
    String p=tr.translateToPhysicalSql(q);
    System.out.println(p+" => "+s.sql(p.replace("delta.`/t`","fixture")).collectAsList());
    if(q.contains("ROLLUP")) {
     String c=new CalciteCanonicalObjectFactory().canonicalize(p).physicalSql();
     System.out.println(c+" => "+s.sql(c.replace("delta.`/t`","fixture")).collectAsList());
    }
   }
   for(String ansi:List.of("true","false")){
    s.conf().set("spark.sql.ansi.enabled",ansi);
    System.out.println(ansi+" "+s.sql("SELECT sum(x), count(x), avg(x), cast(sum(x) as double)/count(x) FROM (SELECT cast(2147483647 - id%2 as int) x FROM range(5000000, 10000000, 1, 1))").collectAsList());
   }
  } finally {s.stop();}
 }
}
