package com.cascada.cache.domain.exceptions;

public class CacheSerializationException extends RuntimeException {
    public CacheSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
