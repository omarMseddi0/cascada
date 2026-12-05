package com.cascada.cache.domain.models.query;

import java.util.Objects;

public record FormulaColumn(String name) implements CompositeFormula {
    public FormulaColumn { Objects.requireNonNull(name); }
}
