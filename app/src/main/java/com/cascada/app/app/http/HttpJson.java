package com.cascada.app.app.http;

import com.cascada.app.app.exceptions.InvalidRequestException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;

final class HttpJson {
    private static final ObjectMapper JSON = new ObjectMapper();

    private HttpJson() { }

    static JsonNode readRequest(HttpExchange exchange) throws IOException {
        JsonNode request = JSON.readTree(exchange.getRequestBody());
        if (request == null || !request.isObject()) throw new InvalidRequestException("Request must be a JSON object");
        return request;
    }

    static String requiredText(JsonNode request, String name) {
        if (!request.path(name).isTextual() || request.path(name).asText().isBlank()) {
            throw new InvalidRequestException(name + " is required");
        }
        return request.path(name).asText();
    }

    static long requiredTimestamp(JsonNode request, String name) {
        if (!request.path(name).isIntegralNumber() || !request.path(name).canConvertToLong()) {
            throw new InvalidRequestException(name + " must be an epoch-second integer");
        }
        return request.path(name).longValue();
    }

    static byte[] encode(Object response) throws IOException {
        return JSON.writeValueAsBytes(response);
    }

    static void send(HttpExchange exchange, Object response) throws IOException {
        byte[] body = encode(response);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }
}
