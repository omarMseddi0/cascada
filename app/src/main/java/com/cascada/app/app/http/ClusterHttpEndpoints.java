package com.cascada.app.app.http;

import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.ports.in.ChangeClusterUseCase;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

final class ClusterHttpEndpoints {
    private final ChangeClusterUseCase clusters;

    ClusterHttpEndpoints(ChangeClusterUseCase clusters) {
        this.clusters = clusters;
    }

    void change(HttpExchange exchange, ClusterChange operation) throws IOException {
        var request = HttpJson.readRequest(exchange);
        Map<String, String> settings = new LinkedHashMap<>();
        request.fields().forEachRemaining(entry -> {
            if (!entry.getValue().isTextual()) throw new InvalidRequestException("Cluster settings must be strings");
            settings.put(entry.getKey(), entry.getValue().textValue());
        });
        var result = clusters.changeCluster(operation, settings);
        HttpJson.send(exchange, operation == ClusterChange.DEPLOY
                ? Map.of("status", result.status(), "resources", result.resources())
                : Map.of("status", result.status()));
    }
}
