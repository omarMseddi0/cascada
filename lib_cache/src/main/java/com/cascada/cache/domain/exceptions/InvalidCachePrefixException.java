package com.cascada.cache.domain.exceptions;

public final class InvalidCachePrefixException extends IllegalArgumentException {
    private final String requiredPrefix;

    public InvalidCachePrefixException(String requiredPrefix) {
        super("Cache prefix must start with " + requiredPrefix);
        this.requiredPrefix = requiredPrefix;
    }

    public String requiredPrefix() {
        return requiredPrefix;
    }
}
