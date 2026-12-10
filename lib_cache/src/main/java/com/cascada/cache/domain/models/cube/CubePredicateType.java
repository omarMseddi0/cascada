package com.cascada.cache.domain.models.cube;

/** Type required for an exact cube filter to preserve the source SQL semantics. */
public enum CubePredicateType {
    ANY, INTEGRAL, STRING, BOOLEAN;

    public boolean accepts(CubeColumnType sourceType) {
        if (sourceType == null) return false;
        return switch (this) {
            case ANY -> true;
            case INTEGRAL -> sourceType.isIntegral();
            case STRING -> sourceType == CubeColumnType.STRING;
            case BOOLEAN -> sourceType == CubeColumnType.BOOLEAN;
        };
    }
}
