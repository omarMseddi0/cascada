package com.cascada.app.infra.exceptions;

public final class ConfigurationException extends RuntimeException {
    public ConfigurationException(String message, Throwable cause) { super(message, cause); }
}
