package com.cascada.app.app.api;

import com.cascada.app.app.models.api.ParquetResult;
import com.cascada.app.app.models.api.WarmWindowResponse;
import com.cascada.app.app.concurrent.RequestExecutor;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.app.models.api.ApiFailure;
import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cancellation.QueryExecutionScope;
import com.cascada.cache.domain.ports.in.ExecuteLogicalQueryUseCase;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.MeasureCacheSizeUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.ports.in.ChangeClusterUseCase;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.*;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.*;

/** Transport binding only; query, cache and cluster operations use their existing inbound ports. */
public final class QueryHttpServer implements AutoCloseable {
    private static final ObjectMapper JSON = QueryResponseEncoder.JSON;
    private final HttpServer server;
    private final InetSocketAddress address;
    private final RequestExecutor requests;
    private final ExecuteLogicalQueryUseCase queries;
    private final ServerSettings settings;
    private boolean started;

    public QueryHttpServer(int port, ExecuteLogicalQueryUseCase queries) throws IOException {
        this(new ServerSettings(port, port == 9090 ? 9091 : 9090, java.time.Duration.ofSeconds(30)), queries);
    }
    public QueryHttpServer(ServerSettings settings, ExecuteLogicalQueryUseCase queries) throws IOException {
        this.settings = settings;
        this.queries = queries;
        address = new InetSocketAddress(settings.httpPort());
        server = HttpServer.create();
        requests = new RequestExecutor(settings);
        // Dispatch only admission and a tiny health response; request bodies and operations run on workers.
        server.setExecutor(Runnable::run);
        server.createContext("/health", exchange -> {
            try (exchange) {
                if (!exchange.getRequestURI().getPath().equals("/health")) exchange.sendResponseHeaders(404, -1);
                else json(exchange, Map.of("status", "up"));
            }
        });
        route("/query", "POST", this::query);
    }

    public void bindCacheAdministration(MeasureCacheSizeUseCase measure, FlushCacheUseCase flush, WarmCacheUseCase warm) {
        route("/cache/size", "GET", exchange -> {
            var report = measure.measureCacheSize();
            json(exchange, Map.of("totalBytes", report.totalBytes(), "totalMegabytes", report.totalMegabytes(), "bucketCount", report.bucketCount()));
        });
        route("/cache/flush", "POST", exchange -> {
            JsonNode request = readRequest(exchange);
            java.util.Optional<String> prefix = java.util.Optional.empty();
            if (request.has("prefix")) {
                if (!request.path("prefix").isTextual()) throw new InvalidRequestException("prefix must be a string");
                prefix = java.util.Optional.of(request.path("prefix").asText());
            }
            json(exchange, Map.of("bucketsPurged", CacheAdministrationRequests.flush(flush, prefix)));
        });
        route("/cache/warm", "POST", exchange -> {
            JsonNode request = readRequest(exchange);
            var command = new WarmWindowRequest(requiredTimestamp(request, "start"),
                    requiredTimestamp(request, "end"), request.path("forceOverwrite").asBoolean(false));
            var report = warm.warmRequestedWindow(command);
            json(exchange, new WarmWindowResponse(report.patternsWarmed(), report.bucketsWarmed(), report.bucketsSkipped()));
        });
    }

    public void bindClusterLifecycle(ChangeClusterUseCase clusters) {
        for (ClusterChange operation : ClusterChange.values()) {
            route("/cluster/" + operation.name().toLowerCase(java.util.Locale.ROOT), "POST", exchange -> {
                var result = clusters.changeCluster(operation, clusterSettings(exchange));
                json(exchange, operation == ClusterChange.DEPLOY
                        ? Map.of("status", result.status(), "resources", result.resources())
                        : Map.of("status", result.status()));
            });
        }
    }

    private void route(String path, String method, HttpHandler operation) {
        server.createContext(path, exchange -> {
            if (!exchange.getRequestURI().getPath().equals(path)) {
                try (exchange) { exchange.sendResponseHeaders(404, -1); }
                return;
            }
            if (!exchange.getRequestMethod().equals(method)) {
                try (exchange) { exchange.getResponseHeaders().set("Allow", method); exchange.sendResponseHeaders(405, -1); }
                return;
            }
            QueryCancellation cancellation = new QueryCancellation();
            try { requests.submit(cancellation, () -> serve(exchange, operation, cancellation), exchange::close); }
            catch (RejectedExecutionException busy) {
                try (exchange) { error(exchange, ApiFailure.from(busy)); }
            }
        });
    }

    private void serve(HttpExchange exchange, HttpHandler operation, QueryCancellation cancellation) {
        try (exchange) {
            try { operation.handle(exchange); }
            catch (Throwable failure) {
                ApiFailure error = ApiFailure.from(failure);
                if (httpStatus(error) == 500) java.util.logging.Logger.getLogger(getClass().getName())
                        .log(java.util.logging.Level.WARNING, "API operation failed", failure);
                if (exchange.getResponseCode() == -1) error(exchange, error);
                if (failure instanceof Error fatal) throw fatal;
            }
        } catch (IOException disconnected) {
            cancellation.cancel();
        }
    }

    public void start() throws IOException { server.bind(address, 64); server.start(); started = true; }
    public int port() { return server.getAddress().getPort(); }

    private void query(HttpExchange exchange) throws IOException {
        JsonNode request = readRequest(exchange);
        String sql = requiredText(request, "sql");
        String format = request.path("format").asText("json");
        if (!format.equals("json") && !format.equals("parquet")) throw new InvalidRequestException("format must be json or parquet");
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

    private static JsonNode readRequest(HttpExchange exchange) throws IOException {
        JsonNode request = JSON.readTree(exchange.getRequestBody());
        if (request == null || !request.isObject()) throw new InvalidRequestException("Request must be a JSON object");
        return request;
    }
    private static String requiredText(JsonNode request, String name) {
        if (!request.path(name).isTextual() || request.path(name).asText().isBlank()) throw new InvalidRequestException(name + " is required");
        return request.path(name).asText();
    }
    private static long requiredTimestamp(JsonNode request, String name) {
        if (!request.path(name).isIntegralNumber() || !request.path(name).canConvertToLong()) throw new InvalidRequestException(name + " must be an epoch-second integer");
        return request.path(name).longValue();
    }
    private static Map<String, String> clusterSettings(HttpExchange exchange) throws IOException {
        JsonNode request = readRequest(exchange);
        Map<String, String> values = new java.util.LinkedHashMap<>();
        request.fields().forEachRemaining(entry -> {
            if (!entry.getValue().isTextual()) throw new InvalidRequestException("Cluster settings must be strings");
            values.put(entry.getKey(), entry.getValue().textValue());
        });
        return values;
    }
    private static void json(HttpExchange exchange, Object response) throws IOException {
        byte[] body = JSON.writeValueAsBytes(response);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }
    private static void error(HttpExchange exchange, ApiFailure failure) throws IOException {
        byte[] body = JSON.writeValueAsBytes(Map.of("code", failure.code(), "error", failure.message()));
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
        if (started) server.stop(1);
        requests.close();
    }
}
