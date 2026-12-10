package com.cascada.app.app.grpc;

import com.cascada.app.app.models.ServerSettings;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

public final class GrpcServer implements AutoCloseable {
    private final Server server;
    private final Duration shutdownTimeout;

    public GrpcServer(ServerSettings settings, QueryGrpcService queries, CacheGrpcService cache,
                      ClusterGrpcService clusters, CancellationInterceptor administration) {
        shutdownTimeout = settings.shutdownTimeout();
        server = ServerBuilder.forPort(settings.grpcPort()).addService(queries)
                .addService(ServerInterceptors.intercept(cache, administration))
                .addService(ServerInterceptors.intercept(clusters, administration))
                .build();
    }

    public void start() throws IOException {
        server.start();
    }

    public int port() {
        return server.getPort();
    }

    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    @Override
    public void close() throws InterruptedException {
        server.shutdownNow();
        server.awaitTermination(shutdownTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
