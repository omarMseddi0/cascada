package com.cascada.fabric.domain.exceptions;

public final class InvalidClusterSettingsException extends RuntimeException {
    public InvalidClusterSettingsException(IllegalArgumentException cause) {
        super("Invalid cluster settings", cause);
    }
}
