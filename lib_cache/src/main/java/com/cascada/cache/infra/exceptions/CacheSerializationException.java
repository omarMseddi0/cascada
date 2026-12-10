package com.cascada.cache.infra.exceptions;

public class CacheSerializationException extends RuntimeException {
    public CacheSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
