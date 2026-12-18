package com.cascada.app.app.http;

import com.cascada.app.app.concurrent.RequestExecutor;
import com.cascada.app.app.encoding.QueryResponseEncoder;
import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.app.models.api.ApiFailure;
import com.cascada.app.app.models.api.ParquetResult;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.ports.in.ExecuteLogicalQueryUseCase;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.MeasureCacheSizeUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.ports.in.ChangeClusterUseCase;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;

/** Transport binding only; query, cache and cluster operations use their existing inbound ports. */
public final class QueryHttpServer implements AutoCloseable {
    private final HttpServer server;
    private final InetSocketAddress address;
    private final RequestExecutor requests;
    private final ExecuteLogicalQueryUseCase queries;
    private final ServerSettings settings;
    private boolean started;

    public QueryHttpServer(int port, ExecuteLogicalQueryUseCase queries) throws IOException {
        this(ServerSettings.builder()
                .httpPort(port)
                .grpcPort(port == 9090 ? 9091 : 9090)
                .shutdownTimeout(java.time.Duration.ofSeconds(30))
                .build(), queries);
    }
    public QueryHttpServer(ServerSettings settings, ExecuteLogicalQueryUseCase queries) throws IOException {
        this.settings = settings;
        this.queries = queries;
        address = new InetSocketAddress(settings.httpPort());
        server = HttpServer.create();
        requests = new RequestExecutor(settings);
        // HttpServer parses headers on this executor before invoking our route handler.
        // A partial header must not block the shared socket dispatcher.
        server.setExecutor(requests::submit);
        server.createContext("/health", exchange -> {
            try (exchange) {
                if (!exchange.getRequestURI().getPath().equals("/health")) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                HttpJson.send(exchange, Map.of("status", "up"));
            }
        });
        route("/query", "POST", this::query);
    }

    public void bindCacheAdministration(MeasureCacheSizeUseCase measure, FlushCacheUseCase flush, WarmCacheUseCase warm) {
        var routes = new CacheHttpEndpoints(measure, flush, warm);
        route("/cache/size", "GET", routes::size);
        route("/cache/flush", "POST", routes::flush);
        route("/cache/warm", "POST", routes::warm);
    }

    public void bindClusterLifecycle(ChangeClusterUseCase clusters) {
        var routes = new ClusterHttpEndpoints(clusters);
        for (ClusterChange operation : ClusterChange.values()) {
            route("/cluster/" + operation.name().toLowerCase(Locale.ROOT), "POST",
                    exchange -> routes.change(exchange, operation));
        }
    }

    private void route(String path, String method, HttpHandler operation) {
        server.createContext(path, exchange -> {
            if (!exchange.getRequestURI().getPath().equals(path)) {
                try (exchange) {
                    exchange.sendResponseHeaders(404, -1);
                }
                return;
            }
            if (!exchange.getRequestMethod().equals(method)) {
                try (exchange) {
                    exchange.getResponseHeaders().set("Allow", method);
                    exchange.sendResponseHeaders(405, -1);
                }
                return;
            }
            QueryCancellation cancellation = new QueryCancellation();
            try {
                requests.submit(cancellation, () -> serve(exchange, operation, cancellation), exchange::close);
            } catch (RejectedExecutionException busy) {
                try (exchange) {
                    sendFailure(exchange, ApiFailure.from(busy));
                }
            }
        });
    }

    private void serve(HttpExchange exchange, HttpHandler operation, QueryCancellation cancellation) {
        try (exchange) {
            try {
                operation.handle(exchange);
            } catch (Throwable failure) {
                if (failure instanceof IOException && exchange.getResponseCode() != -1) {
                    cancellation.cancel();
                    return;
                }
                ApiFailure apiFailure = ApiFailure.from(failure);
                if (httpStatus(apiFailure) == 500) {
                    java.util.logging.Logger.getLogger(getClass().getName())
                            .log(java.util.logging.Level.WARNING, "API operation failed", failure);
                }
                if (exchange.getResponseCode() == -1) {
                    sendFailure(exchange, apiFailure);
                }
                if (failure instanceof Error fatal) {
                    throw fatal;
                }
            }
        } catch (IOException disconnected) {
            cancellation.cancel();
        }
    }

    public void start() throws IOException {
        server.bind(address, 64);
        server.start();
        started = true;
    }
    public int port() { return server.getAddress().getPort(); }

    private void query(HttpExchange exchange) throws IOException {
        var request = HttpJson.readRequest(exchange);
        String sql = HttpJson.requiredText(request, "sql");
        String format = request.path("format").asText("json");
        if (!format.equals("json") && !format.equals("parquet")) {
            throw new InvalidRequestException("format must be json or parquet");
        }
        var result = queries.query(sql);
        exchange.getResponseHeaders().set("X-Cascada-Cache", Boolean.toString(result.servedThroughCache()));
        exchange.getResponseHeaders().set("X-Cascada-Row-Count", Integer.toString(result.frame().rowCount()));
        if (format.equals("json")) {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, 0);
            QueryResponseEncoder.json(result.frame(), exchange.getResponseBody());
        } else {
            try (var parquet = new ParquetResult(QueryResponseEncoder.parquet(result.frame()))) {
                exchange.getResponseHeaders().set("Content-Type", "application/vnd.apache.parquet");
                exchange.getResponseHeaders().set("Content-Disposition", "attachment; filename=result.parquet");
                exchange.sendResponseHeaders(200, parquet.size());
                parquet.copyTo(exchange.getResponseBody());
            }
        }
    }

    private static void sendFailure(HttpExchange exchange, ApiFailure failure) throws IOException {
        byte[] body = HttpJson.encode(Map.of("code", failure.code(), "error", failure.message()));
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(httpStatus(failure), body.length);
        exchange.getResponseBody().write(body);
    }

    private static int httpStatus(ApiFailure failure) {
        return switch (failure.code()) {
            case "INVALID_REQUEST" -> 400;
            case "UNSUPPORTED_QUERY" -> 422;
            case "SERVICE_UNAVAILABLE", "QUERY_CANCELLED" -> 503;
            default -> 500;
        };
    }
    @Override public void close() {
        if (started) {
            server.stop(1);
        }
        requests.close();
    }
}
