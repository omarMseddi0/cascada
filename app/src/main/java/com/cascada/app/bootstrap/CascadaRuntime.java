package com.cascada.app.bootstrap;

import com.cascada.app.app.api.CacheGrpcService;
import com.cascada.app.app.api.CancellationInterceptor;
import com.cascada.app.app.api.ClusterGrpcService;
import com.cascada.app.app.api.QueryGrpcService;
import com.cascada.app.app.api.QueryHttpServer;
import com.cascada.app.app.schedulers.CacheWarmingScheduler;
import com.cascada.app.infra.execution.LazyQueryExecutor;
import com.cascada.fabric.infra.kubernetes.KubernetesClusterDeployment;
import com.cascada.fabric.infra.kubernetes.LazyClusterOrchestrator;
import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.CascadaEngineFactory;
import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.fabric.infra.kubernetes.FabricClusterDeployer;
import com.cascada.fabric.infra.manifest.ClusterManifestRenderer;
import com.cascada.fabric.domain.ports.in.ManageClusterLifecycleUseCase;
import com.cascada.fabric.domain.ports.in.PrepareClusterSettingsUseCase;
import com.cascada.fabric.domain.services.ChangeClusterService;
import com.cascada.fabric.domain.services.ClusterLifecycleService;
import com.cascada.fabric.domain.services.ClusterSettingsService;
import com.cascada.sparkconfig.domain.ports.in.DeriveSparkConfigurationUseCase;
import com.cascada.sparkconfig.domain.services.SparkConfigurationDeriver;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Owns server and engine lifetimes, including startup failures and concurrent shutdown. */
final class CascadaRuntime implements AutoCloseable {
    private final List<AutoCloseable> resources = new ArrayList<>();
    private final AtomicBoolean closing = new AtomicBoolean();
    private final CountDownLatch closed = new CountDownLatch(1);
    private final QueryHttpServer http;
    private final Server grpc;
    private final CacheWarmingScheduler warming;

    CascadaRuntime(EngineSettings settings, Supplier<? extends QueryExecutorPort> executorFactory,
                   int httpPort, int grpcPort) throws Exception {
        this(settings, executorFactory, new ApplicationSettings(
                new ServerSettings(httpPort, grpcPort, java.time.Duration.ofSeconds(30)),
                WarmingSettings.defaults(), java.util.List.of()), null);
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
            warming = new CacheWarmingScheduler(factory.warmRecentBucketsUseCase(), applicationSettings.warming(), java.time.Clock.systemUTC());
            resources.add(warming);
            CancellationInterceptor administration = new CancellationInterceptor(applicationSettings.server());
            resources.add(administration);
            grpc = ServerBuilder.forPort(applicationSettings.server().grpcPort()).addService(service)
                    .addService(ServerInterceptors.intercept(new CacheGrpcService(factory.measureCacheSizeUseCase(),
                            factory.flushCacheUseCase(), factory.warmCacheUseCase()), administration))
                    .addService(ServerInterceptors.intercept(new ClusterGrpcService(clusterChanges), administration))
                    .build();
            resources.add(() -> {
                grpc.shutdownNow();
                grpc.awaitTermination(applicationSettings.server().shutdownTimeout().toMillis(), TimeUnit.MILLISECONDS);
            });
        } catch (Exception failure) {
            try { closeResources(); } catch (Exception cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    void start() throws Exception { grpc.start(); http.start(); warming.start(); }
    int httpPort() { return http.port(); }
    int grpcPort() { return grpc.getPort(); }
    void awaitTermination() throws InterruptedException { grpc.awaitTermination(); }

    @Override public void close() throws Exception {
        if (!closing.compareAndSet(false, true)) { closed.await(); return; }
        try { closeResources(); } finally { closed.countDown(); }
    }
    private void closeResources() throws Exception {
        Exception failure = null;
        for (int i = resources.size() - 1; i >= 0; i--) {
            try { resources.get(i).close(); }
            catch (Exception exception) {
                if (failure == null) failure = exception; else failure.addSuppressed(exception);
            }
        }
        if (failure != null) throw failure;
    }
}
