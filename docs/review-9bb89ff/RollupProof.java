package com.cascada.app.bootstrap;

import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.app.infra.configs.*;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.infra.configs.models.TableSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.spark.infra.spark.SparkDeltaQueryExecutor;
import java.time.Duration;
import java.util.*;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.extension.RegisterExtension;
import static org.assertj.core.api.Assertions.*;

/** Real Spark SQL differential check. A temporary view substitutes only for the Delta storage location. */
public class RollupProof {
 public static void main(String[] args) throws Exception {
  var s=LocalSparkFixtures.localDeltaSession().master("local[2]").appName("audit").getOrCreate();
  try(var spark=new SparkDeltaQueryExecutor(s)){
   s.sparkContext().setLogLevel("ERROR");
   var path=java.nio.file.Files.createTempDirectory("rollup").toString();
   s.sql("SELECT * FROM VALUES ('TN',1L,3),('TN',2L,4) AS t(country,ts,bytes)").write().format("delta").save(path);
   var settings=new EngineSettings(CacheExecutionConfiguration.defaults(),System.getenv("CASCADA_TEST_VALKEY_URI"),"traffic",path,true,20);
   var app=new ApplicationSettings(ServerSettings.defaults(),new WarmingSettings(true,Duration.ofHours(1),Duration.ofDays(7),100),List.of());
   String q="SELECT country,SUM(z) AS v FROM (SELECT country,ts,SUM(bytes) AS z FROM traffic WHERE ts>=0 AND ts<86400 GROUP BY country,ROLLUP(ts)) q GROUP BY country";
   try(var e=new CascadaEngineFactory(settings,spark,app,false,"audit")){
    var expected=spark.execute(q.replace("traffic","delta.`"+path+"`")).longAt(0,1);
    System.out.println("direct="+expected);
    var use=e.executeLogicalQueryUseCase();
    System.out.println("cold="+use.query(q).frame().rows());
    System.out.println(e.warmCacheUseCase().warmRequestedWindow(new WarmWindowRequest(0,86399,false)));
    var result=use.query(q);
    System.out.println("warm="+result.frame().rows()+" cached="+result.servedThroughCache());
    assertThat(result.frame().longAt(0,1)).isEqualTo(expected);
   }
  }finally{s.stop();}
 }
}
