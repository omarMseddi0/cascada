package com.cascada.cache.domain.models.cube;

/** Source and relation column types that matter to exact cube reuse. */
public enum CubeColumnType {
    BYTE, SHORT, INT, LONG, DOUBLE, STRING, BOOLEAN, OTHER;

    public boolean isIntegral() {
        return switch (this) {
            case BYTE, SHORT, INT, LONG -> true;
            default -> false;
        };
    }
}
