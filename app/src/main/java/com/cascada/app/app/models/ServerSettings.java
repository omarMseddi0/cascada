package com.cascada.app.app.models;

import java.time.Duration;
import lombok.Builder;

@Builder
public record ServerSettings(int httpPort, int grpcPort, Duration shutdownTimeout) {
    public ServerSettings {
        if (httpPort < 0 || httpPort > 65535 || grpcPort < 0 || grpcPort > 65535
                || (httpPort != 0 && httpPort == grpcPort)
                || shutdownTimeout == null || shutdownTimeout.isZero() || shutdownTimeout.isNegative())
            throw new IllegalArgumentException("Invalid server ports or shutdown timeout");
    }
    public static ServerSettings defaults() { return ServerSettings.builder()
            .httpPort(8000)
            .grpcPort(9090)
            .shutdownTimeout(Duration.ofSeconds(30))
            .build(); }
}
