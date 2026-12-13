package com.cascada.cache.domain.ports.out;

import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.query.CompositeArithmetic;
import java.util.Optional;

/** Executes physical SQL and exposes the numeric semantics needed for cached expressions. */
public interface QueryExecutorPort {

    ResultFrame execute(String physicalSql);

    /** Analyze the partial projection without collecting rows or submitting a gap query. */
    default Optional<CompositeArithmetic> compositeArithmetic(String ingredientSql) {
        return Optional.empty();
    }
}
