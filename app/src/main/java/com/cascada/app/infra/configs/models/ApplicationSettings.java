package com.cascada.app.infra.configs.models;

import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import lombok.Builder;

@Builder
public record ApplicationSettings(ServerSettings server, WarmingSettings warming, List<TableSettings> tables,
                                  CacheSafetySettings cacheSafety) {
    public ApplicationSettings {
        Objects.requireNonNull(server);
        Objects.requireNonNull(warming);
        Objects.requireNonNull(cacheSafety);
        tables = List.copyOf(tables);
        long names = tables.stream().map(table -> table.logicalName().toLowerCase(Locale.ROOT)).distinct().count();
        if (names != tables.size()) throw new IllegalArgumentException("Table names must be unique");
    }

    public ApplicationSettings(ServerSettings server, WarmingSettings warming, List<TableSettings> tables) {
        this(server, warming, tables, CacheSafetySettings.defaults());
    }

    public static ApplicationSettings defaults() {
        return ApplicationSettings.builder()
                .server(ServerSettings.defaults())
                .warming(WarmingSettings.defaults())
                .tables(List.of())
                .cacheSafety(CacheSafetySettings.defaults())
                .build();
    }
}
