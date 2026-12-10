package com.cascada.app.bootstrap;

import com.cascada.app.app.grpc.CacheGrpcService;
import com.cascada.app.app.grpc.CancellationInterceptor;
import com.cascada.app.app.grpc.ClusterGrpcService;
import com.cascada.app.app.grpc.GrpcServer;
import com.cascada.app.app.grpc.QueryGrpcService;
import com.cascada.app.app.http.QueryHttpServer;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.app.schedulers.CacheWarmingScheduler;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.app.infra.configs.CascadaEngineFactory;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.CacheSafetySettings;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.infra.execution.LazyQueryExecutor;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.fabric.domain.ports.in.ManageClusterLifecycleUseCase;
import com.cascada.fabric.domain.ports.in.PrepareClusterSettingsUseCase;
import com.cascada.fabric.domain.services.ChangeClusterService;
import com.cascada.fabric.domain.services.ClusterLifecycleService;
import com.cascada.fabric.domain.services.ClusterSettingsService;
import com.cascada.fabric.infra.kubernetes.FabricClusterDeployer;
import com.cascada.fabric.infra.kubernetes.KubernetesClusterDeployment;
import com.cascada.fabric.infra.kubernetes.LazyClusterOrchestrator;
import com.cascada.fabric.infra.manifest.ClusterManifestRenderer;
import com.cascada.sparkconfig.domain.ports.in.DeriveSparkConfigurationUseCase;
import com.cascada.sparkconfig.domain.services.SparkConfigurationDeriver;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Owns server and engine lifetimes, including startup failures and concurrent shutdown. */
final class CascadaRuntime implements AutoCloseable {
    private final List<AutoCloseable> resources = new ArrayList<>();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final CountDownLatch closed = new CountDownLatch(1);
    private final QueryHttpServer http;
    private final GrpcServer grpc;
    private final CacheWarmingScheduler warming;

    CascadaRuntime(EngineSettings settings, Supplier<? extends QueryExecutorPort> executorFactory,
                   int httpPort, int grpcPort) throws Exception {
        this(settings, executorFactory, ApplicationSettings.builder()
                .server(ServerSettings.builder()
                        .httpPort(httpPort)
                        .grpcPort(grpcPort)
                        .shutdownTimeout(Duration.ofSeconds(30))
                        .build())
                .warming(WarmingSettings.defaults())
                .tables(List.of())
                .cacheSafety(CacheSafetySettings.defaults())
                .build(), null);
    }

    CascadaRuntime(EngineSettings settings, Supplier<? extends QueryExecutorPort> executorFactory,
                   ApplicationSettings applicationSettings, ManageClusterLifecycleUseCase suppliedClusters) throws Exception {
        try {
            LazyQueryExecutor executor = new LazyQueryExecutor(executorFactory);
            resources.add(executor);
            CascadaEngineFactory factory = new CascadaEngineFactory(settings, executor, applicationSettings);
            resources.add(factory);
            QueryGrpcService service = new QueryGrpcService(factory.executeLogicalQueryUseCase(), applicationSettings.server());
            resources.add(service);
            ManageClusterLifecycleUseCase clusters = suppliedClusters;
            if (clusters == null) {
                LazyClusterOrchestrator orchestrator = new LazyClusterOrchestrator(FabricClusterDeployer::autoConfigured);
                resources.add(orchestrator);
                clusters = new ClusterLifecycleService(new KubernetesClusterDeployment(new ClusterManifestRenderer(), orchestrator));
            }
            http = new QueryHttpServer(applicationSettings.server(), factory.executeLogicalQueryUseCase());
            resources.add(http);
            http.bindCacheAdministration(factory.measureCacheSizeUseCase(), factory.flushCacheUseCase(), factory.warmCacheUseCase());
            DeriveSparkConfigurationUseCase sparkConfiguration = new SparkConfigurationDeriver();
            PrepareClusterSettingsUseCase preparation = new ClusterSettingsService(sparkConfiguration::deriveMemorySplit);
            var clusterChanges = new ChangeClusterService(preparation, clusters);
            http.bindClusterLifecycle(clusterChanges);
            warming = new CacheWarmingScheduler(factory.warmRecentBucketsUseCase(), applicationSettings.warming(), Clock.systemUTC());
            resources.add(warming);
            CancellationInterceptor administration = new CancellationInterceptor(applicationSettings.server());
            resources.add(administration);
            grpc = new GrpcServer(applicationSettings.server(), service,
                    new CacheGrpcService(factory.measureCacheSizeUseCase(), factory.flushCacheUseCase(), factory.warmCacheUseCase()),
                    new ClusterGrpcService(clusterChanges), administration);
            resources.add(grpc);
        } catch (Exception failure) {
            try {
                closeResources();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    void start() throws Exception {
        grpc.start();
        http.start();
        warming.start();
    }
    int httpPort() { return http.port(); }
    int grpcPort() { return grpc.port(); }
    void awaitTermination() throws InterruptedException { grpc.awaitTermination(); }

    @Override public void close() throws Exception {
        if (!closing.compareAndSet(false, true)) {
            closed.await();
            return;
        }
        try {
            closeResources();
        } finally {
            closed.countDown();
        }
    }
    private void closeResources() throws Exception {
        Exception failure = null;
        for (AutoCloseable resource : resources.reversed()) {
            try {
                resource.close();
            } catch (Exception cleanupFailure) {
                if (failure == null) {
                    failure = cleanupFailure;
                } else {
                    failure.addSuppressed(cleanupFailure);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
