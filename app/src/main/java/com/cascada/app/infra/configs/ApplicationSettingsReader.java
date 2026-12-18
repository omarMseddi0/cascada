package com.cascada.app.infra.configs;

import com.cascada.app.infra.configs.models.ApplicationSettings;
import com.cascada.app.infra.configs.models.CacheSafetySettings;
import com.cascada.app.app.models.ServerSettings;
import com.cascada.app.infra.configs.models.TableSettings;
import com.cascada.app.app.schedulers.models.WarmingSettings;
import com.cascada.app.infra.exceptions.ConfigurationException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public final class ApplicationSettingsReader {
    private static final ObjectMapper JSON = SettingValues.JSON;
    public ApplicationSettings read(Function<String, String> environment) {
        return read(environment, SettingValues.applicationConfiguration(environment));
    }

    ApplicationSettings read(Function<String, String> environment, JsonNode configuration) {
        ApplicationSettings defaults = ApplicationSettings.defaults();
        try {
            var server = SettingValues.section(configuration, "server");
            var warming = SettingValues.section(configuration, "warming");
            var cacheSafety = SettingValues.section(configuration, "cacheSafety");
            var ports = readServer(server, environment, defaults.server());
            var warm = readWarming(warming, defaults.warming());
            var safety = readCacheSafety(cacheSafety);
            return new ApplicationSettings(ports, warm, readTables(configuration), safety);
        } catch (IllegalArgumentException | java.time.DateTimeException failure) {
            throw new ConfigurationException("Invalid application configuration", failure);
        }
    }

    private static ServerSettings readServer(JsonNode server, Function<String, String> environment,
                                             ServerSettings defaults) {
        return new ServerSettings(
                port(environment, "CASCADA_HTTP_PORT", integer(server, "httpPort", defaults.httpPort())),
                port(environment, "CASCADA_GRPC_PORT", integer(server, "grpcPort", defaults.grpcPort())),
                Duration.parse(server.path("shutdownTimeout").asText("PT30S")));
    }

    private static WarmingSettings readWarming(JsonNode warming, WarmingSettings defaults) {
        return WarmingSettings.builder()
                .enabled(booleanValue(warming, "enabled", true))
                .interval(Duration.parse(warming.path("interval").asText("PT5M")))
                .lookback(Duration.parse(warming.path("lookback").asText("P7D")))
                .maximumPatterns(integer(warming, "maximumPatterns", defaults.maximumPatterns()))
                .validationSql(warming.path("validationSql").textValue())
                .popularityRetention(Duration.parse(warming.path("popularityRetention")
                        .asText(WarmingSettings.DEFAULT_POPULARITY_RETENTION.toString())))
                .build();
    }

    private static CacheSafetySettings readCacheSafety(JsonNode cacheSafety) {
        return CacheSafetySettings.builder()
                .highCardinalityColumns(columns(cacheSafety, "highCardinalityColumns"))
                .liquidClusteredFilterColumns(columns(cacheSafety, "liquidClusteredFilterColumns"))
                .minimumCacheableTimeRangeSeconds(optionalLong(cacheSafety, "minimumCacheableTimeRangeSeconds"))
                .maximumCachedRows(integer(cacheSafety, "maximumCachedRows",
                        CacheSafetySettings.DEFAULT_MAXIMUM_CACHED_ROWS))
                .build();
    }

    private static List<TableSettings> readTables(JsonNode configuration) {
        if (!configuration.has("tables")) {
            return List.of();
        }
        var type = JSON.getTypeFactory().constructCollectionType(List.class, TableSettings.class);
        return JSON.convertValue(configuration.get("tables"), type);
    }

    private static Set<String> columns(JsonNode section, String name) {
        JsonNode values = section.path(name);
        if (!values.isMissingNode() && !values.isArray()) {
            throw new IllegalArgumentException(name + " must be an array");
        }
        return StreamSupport.stream(values.spliterator(), false).map(JsonNode::asText).collect(Collectors.toSet());
    }
    private static Long optionalLong(JsonNode section, String name) {
        if (!section.has(name)) {
            return null;
        }
        if (!section.path(name).isIntegralNumber() || !section.path(name).canConvertToLong()) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
        return section.path(name).longValue();
    }
    private static boolean booleanValue(JsonNode section, String name, boolean fallback) {
        if (!section.has(name)) {
            return fallback;
        }
        if (!section.path(name).isBoolean()) {
            throw new IllegalArgumentException(name + " must be Boolean");
        }
        return section.path(name).booleanValue();
    }
    private static int integer(JsonNode section, String name, int fallback) {
        if (!section.has(name)) {
            return fallback;
        }
        if (!section.path(name).isIntegralNumber() || !section.path(name).canConvertToInt()) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
        return section.path(name).intValue();
    }
    /** Port 0 asks the OS for an ephemeral port (used by tests); anything else is a real TCP port. */
    private static int port(Function<String, String> environment, String name, int fallback) {
        return SettingValues.intValue(name, environment.apply(name), fallback, 0, 65_535);
    }
}
