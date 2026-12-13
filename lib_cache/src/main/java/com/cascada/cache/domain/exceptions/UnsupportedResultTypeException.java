package com.cascada.cache.domain.exceptions;

/** The query produced a column outside the public frame type system. */
public final class UnsupportedResultTypeException extends UnsupportedOperationException {
    public UnsupportedResultTypeException(String message) {
        super(message);
    }
}
