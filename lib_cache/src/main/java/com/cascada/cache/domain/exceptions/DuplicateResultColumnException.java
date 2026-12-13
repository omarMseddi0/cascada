package com.cascada.cache.domain.exceptions;

/** Two output labels would overwrite each other in the name-indexed frame. */
public final class DuplicateResultColumnException extends IllegalArgumentException {
    public DuplicateResultColumnException(String name) {
        super("duplicate column '" + name + "'");
    }
}
