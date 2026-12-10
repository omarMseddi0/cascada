package com.cascada.app.app.http;

import com.cascada.app.app.api.CacheAdministrationRequests;
import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.app.app.models.api.WarmWindowResponse;
import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.MeasureCacheSizeUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;

final class CacheHttpEndpoints {
    private final MeasureCacheSizeUseCase measure;
    private final FlushCacheUseCase flush;
    private final WarmCacheUseCase warm;

    CacheHttpEndpoints(MeasureCacheSizeUseCase measure, FlushCacheUseCase flush, WarmCacheUseCase warm) {
        this.measure = measure;
        this.flush = flush;
        this.warm = warm;
    }

    void size(HttpExchange exchange) throws IOException {
        var report = measure.measureCacheSize();
        HttpJson.send(exchange, Map.of("totalBytes", report.totalBytes(), "totalMegabytes", report.totalMegabytes(),
                "bucketCount", report.bucketCount()));
    }

    void flush(HttpExchange exchange) throws IOException {
        var request = HttpJson.readRequest(exchange);
        Optional<String> prefix = Optional.empty();
        if (request.has("prefix")) {
            if (!request.path("prefix").isTextual()) throw new InvalidRequestException("prefix must be a string");
            prefix = Optional.of(request.path("prefix").asText());
        }
        HttpJson.send(exchange, Map.of("bucketsPurged", CacheAdministrationRequests.flush(flush, prefix)));
    }

    void warm(HttpExchange exchange) throws IOException {
        var request = HttpJson.readRequest(exchange);
        var command = WarmWindowRequest.builder()
                .startTimestampSeconds(HttpJson.requiredTimestamp(request, "start"))
                .endTimestampSeconds(HttpJson.requiredTimestamp(request, "end"))
                .forceOverwrite(request.path("forceOverwrite").asBoolean(false))
                .build();
        var report = warm.warmRequestedWindow(command);
        HttpJson.send(exchange, WarmWindowResponse.builder()
                .patternsWarmed(report.patternsWarmed())
                .bucketsWarmed(report.bucketsWarmed())
                .bucketsSkipped(report.bucketsSkipped())
                .build());
    }
}
