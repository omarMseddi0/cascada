package com.cascada.cache.domain.exceptions;

public final class InvalidWarmWindowException extends IllegalArgumentException {
    public InvalidWarmWindowException(String message) {
        super(message);
    }
}
