package com.cascada.app.app.models.api;

import com.cascada.cache.domain.exceptions.DuplicateResultColumnException;
import com.cascada.cache.domain.exceptions.UnsupportedResultTypeException;
import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.cache.domain.exceptions.InvalidCachePrefixException;
import com.cascada.cache.domain.exceptions.InvalidWarmWindowException;
import com.cascada.cache.domain.exceptions.UncacheableQueryException;
import com.cascada.fabric.domain.exceptions.InvalidClusterSettingsException;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;

/** Shared failure classification for the HTTP and gRPC adapters. */
public record ApiFailure(String code, String message) {
    public static ApiFailure from(Throwable failure) {
        if (failure instanceof CompletionException && failure.getCause() != null) {
            return from(failure.getCause());
        }
        if (failure instanceof InvalidRequestException || failure instanceof InvalidClusterSettingsException
                || failure instanceof InvalidWarmWindowException) {
            return new ApiFailure("INVALID_REQUEST", failure.getMessage());
        }
        if (failure instanceof InvalidCachePrefixException invalid) {
            return new ApiFailure("INVALID_REQUEST",
                    "prefix must select Cascada bucket keys (" + invalid.requiredPrefix() + ")");
        }
        if (failure instanceof JsonProcessingException) {
            return new ApiFailure("INVALID_REQUEST", "Malformed JSON request");
        }
        if (failure instanceof DuplicateResultColumnException) {
            return new ApiFailure("UNSUPPORTED_QUERY", "Use a unique alias for each output column");
        }
        if (failure instanceof UnsupportedResultTypeException) {
            return new ApiFailure("UNSUPPORTED_QUERY", "The requested column type cannot be represented in a result frame");
        }
        if (failure instanceof UncacheableQueryException) {
            return new ApiFailure("UNSUPPORTED_QUERY", "Query cannot be translated by the configured catalog");
        }
        if (failure instanceof RejectedExecutionException) {
            return new ApiFailure("SERVICE_UNAVAILABLE", "Server is stopping");
        }
        if (failure instanceof CancellationException || failure instanceof InterruptedException) {
            return new ApiFailure("QUERY_CANCELLED", "Query was cancelled");
        }
        return new ApiFailure("INTERNAL_ERROR", "Operation failed");
    }
}
