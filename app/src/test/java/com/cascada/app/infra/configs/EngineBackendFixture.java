package com.cascada.app.infra.configs;

import com.cascada.cache.domain.ports.out.CacheBackendPort;

/** Integration-test access to the running engine's backend for seeding and assertions. */
public final class EngineBackendFixture {
    private EngineBackendFixture() { }

    public static CacheBackendPort backendOf(CascadaEngineFactory factory) {
        return factory.cacheBackend();
    }
}
