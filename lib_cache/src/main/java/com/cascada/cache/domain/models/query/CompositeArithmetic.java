package com.cascada.cache.domain.models.query;

import java.util.Set;

/** Integral widths lost when the columnar frame widens every integer to LONG. */
public record CompositeArithmetic(boolean ansi, Set<String> intColumns) {
    public CompositeArithmetic {
        intColumns = Set.copyOf(intColumns);
    }
}
