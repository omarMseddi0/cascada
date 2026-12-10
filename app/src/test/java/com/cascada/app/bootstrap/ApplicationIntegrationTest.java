package com.cascada.app.bootstrap;

import com.cascada.app.adapter.in.grpc.protocol.*;
import com.cascada.app.infra.configs.*;
import com.cascada.app.infra.configs.CascadaEngineFactory;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.infra.configs.models.TableSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.models.frame.*;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.fabric.infra.manifest.ClusterManifestRenderer;
import com.cascada.fabric.infra.kubernetes.KubernetesClusterDeployment;
import com.cascada.fabric.infra.kubernetes.KubernetesControlPlane;
import com.cascada.fabric.domain.services.ClusterLifecycleService;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.*;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.*;

class ApplicationIntegrationTest {
    @RegisterExtension
    final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    private static final ObjectMapper JSON = new ObjectMapper();
    private static HttpResponse<String> post(HttpClient client, int port, String path, String body) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }
    @EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
    @Test void drivesTheExistingLibraryGraphThroughBothTransports() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        List<String> clusterActions = new ArrayList<>();
        KubernetesControlPlane orchestrator = new KubernetesControlPlane() {
            public List<String> apply(List<String> documents) {
                assertThat(documents).hasSize(10);
                assertThat(String.join("\n", documents)).contains("org.apache.gluten.GlutenPlugin");
                clusterActions.add("deploy"); return List.of("Deployment/cascada-driver-copy1");
            }
            public void delete(List<String> documents) { clusterActions.add("delete"); }
            public void scaleWorkload(String namespace, String name, int replicas) { clusterActions.add("scale=" + replicas); }
            public void restartWorkload(String namespace, String name) { clusterActions.add("restart"); }
        };
        var settings = new EngineSettings(CacheExecutionConfiguration.defaults(), valkey.uri(), "traffic", "/tmp/traffic", true, 10);
        var application = new ApplicationSettings(new ServerSettings(0, 0, Duration.ofSeconds(2)),
                new WarmingSettings(true, Duration.ofHours(1), Duration.ofDays(7), 32),
                List.of(TableSettings.builder()
                        .logicalName("traffic")
                        .deltaPath("/tmp/traffic")
                        .columnMappings(Map.of("ts", "ts", "bytes", "C6"))
                        .timeColumns(Set.of("ts"))
                        .build()));
        try (var runtime = new CascadaRuntime(settings, () -> sql -> {
            assertThat(sql).contains("delta.`/tmp/traffic`");
            if (!sql.contains(" JOIN ")) assertThat(sql).contains("C6");
            executions.incrementAndGet();
            return ResultFrame.builder().column("n", ColumnType.DOUBLE).row(10.0).build();
        }, application, new ClusterLifecycleService(new KubernetesClusterDeployment(new ClusterManifestRenderer(), orchestrator)))) {
            runtime.start(); HttpClient client = HttpClient.newHttpClient();
            String body = "{\"sql\":\"SELECT SUM(bytes) AS n FROM traffic WHERE ts >= 0 AND ts <= 86399\"}";
            assertThat(post(client, runtime.httpPort(), "/query", body).statusCode()).isEqualTo(200);
            assertThat(post(client, runtime.httpPort(), "/query", body).statusCode()).isEqualTo(200);
            assertThat(executions).hasValue(1);
            var warmed = post(client, runtime.httpPort(), "/cache/warm", "{\"start\":0,\"end\":86399}");
            assertThat(warmed.statusCode()).isEqualTo(200);
            assertThat(JSON.readTree(warmed.body()).get("bucketsWarmed").asInt()).isEqualTo(1);
            var size = client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + runtime.httpPort() + "/cache/size")).build(), HttpResponse.BodyHandlers.ofString());
            assertThat(JSON.readTree(size.body()).get("bucketCount").asInt()).isEqualTo(1);
            ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", runtime.grpcPort()).usePlaintext().build();
            try {
                var cache = CacheServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
                var reversedWindow = post(client, runtime.httpPort(), "/cache/warm",
                        "{\"start\":86399,\"end\":0,\"forceOverwrite\":true}");
                assertThat(reversedWindow.statusCode()).isEqualTo(400);
                assertThat(JSON.readTree(reversedWindow.body()).get("error").asText()).isEqualTo("start must be <= end");
                assertThatThrownBy(() -> cache.warmCache(WarmCacheRequest.getDefaultInstance()))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                            assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                            assertThat(failure.getStatus().getDescription()).isEqualTo("start and end are required");
                        });
                assertThat(cache.measureCache(EmptyRequest.getDefaultInstance()).getBucketCount()).isEqualTo(1);
                var badPrefix = post(client, runtime.httpPort(), "/cache/flush", "{\"prefix\":\"other:\"}");
                assertThat(badPrefix.statusCode()).isEqualTo(400);
                assertThat(JSON.readTree(badPrefix.body()).get("error").asText())
                        .isEqualTo("prefix must select Cascada bucket keys (QC:V4:)");
                assertThat(cache.measureCache(EmptyRequest.getDefaultInstance()).getBucketCount()).isEqualTo(1);
                assertThat(cache.flushCache(FlushCacheRequest.getDefaultInstance()).getBucketsPurged()).isEqualTo(1);
                var query = QueryServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS).query(QueryRequest.newBuilder()
                        .setSql("SELECT SUM(bytes) AS n FROM traffic WHERE ts >= 0 AND ts <= 86399").build());
                query.forEachRemaining(chunk -> { });
                assertThat(executions).hasValue(3);
                var clusters = ClusterServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
                assertThat(clusters.changeCluster(ClusterRequest.newBuilder().setOperation(ClusterOperation.DEPLOY).build()).getResourcesCount()).isEqualTo(1);
                clusters.changeCluster(ClusterRequest.newBuilder().setOperation(ClusterOperation.STOP).build());
                assertThat(post(client, runtime.httpPort(), "/cluster/start", "{}").statusCode()).isEqualTo(200);
                var invalid = post(client, runtime.httpPort(), "/cluster/start",
                        "{\"CASCADA_EXECUTOR_CORES\":\"invalid\"}");
                assertThat(invalid.statusCode()).isEqualTo(400);
                assertThat(JSON.readTree(invalid.body()).get("error").asText()).isEqualTo("Invalid cluster settings");
                var invalidRequest = ClusterRequest.newBuilder().setOperation(ClusterOperation.START)
                        .putSettings("CASCADA_EXECUTOR_CORES", "invalid").build();
                assertThatThrownBy(() -> clusters.changeCluster(invalidRequest))
                        .isInstanceOfSatisfying(StatusRuntimeException.class, failure -> {
                            assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
                            assertThat(failure.getStatus().getDescription()).isEqualTo("Invalid cluster settings");
                        });
                assertThat(clusterActions).containsExactly("deploy", "scale=0", "scale=1");
                assertThat(cache.flushCache(FlushCacheRequest.getDefaultInstance()).getBucketsPurged()).isZero();
            } finally { channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); }
            assertThat(post(client, runtime.httpPort(), "/query", "{\"sql\":\"SELECT t.ts FROM traffic t JOIN traffic u ON t.ts=u.ts\"}").statusCode()).isEqualTo(200);
        }
    }
    @Test
    void rejectsFractionalHourBucketsBeforeOpeningTheBackend() {
        var execution = new CacheExecutionConfiguration(5_400, 300, "ts");
        var settings = new EngineSettings(execution, "invalid-uri", "traffic", "/tmp/traffic", true, 10);

        assertThatThrownBy(() -> new CascadaEngineFactory(settings, sql -> ResultFrame.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("CASCADA_BUCKET_SECONDS must be a whole number of hours");
    }

    @Test void rejectsIncompatibleTableClocksBeforeOpeningTheBackend() {
        var application = new ApplicationSettings(ServerSettings.defaults(), WarmingSettings.defaults(),
                List.of(TableSettings.builder()
                        .logicalName("traffic")
                        .deltaPath("/tmp/traffic")
                        .columnMappings(Map.of("ts", "other_clock"))
                        .timeColumns(Set.of("ts"))
                        .build()));
        assertThatThrownBy(() -> new CascadaEngineFactory(EngineSettings.localDefaults(), sql -> ResultFrame.empty(), application))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("physical time columns");
    }
}
