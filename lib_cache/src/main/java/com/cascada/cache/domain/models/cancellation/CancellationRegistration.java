package com.cascada.cache.domain.models.cancellation;

public record CancellationRegistration(Runnable removeListener) implements AutoCloseable {
    @Override public void close() { removeListener.run(); }
}
