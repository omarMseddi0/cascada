package com.cascada.spark.infra.environment;

import java.util.function.Function;

/** Reads process settings for the composition root. */
public enum SystemEnvironmentAdapter implements Function<String, String> {
    INSTANCE;

    @Override
    public String apply(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value;
    }
}
