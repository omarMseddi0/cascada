package com.cascada.cache.application.port.in;

import com.cascada.cache.application.model.query.QueryResult;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.domain.model.query.CanonicalQueryObject;
import java.util.Optional;
import java.util.function.BooleanSupplier;

/**
 * <b>Primary (driving) port</b> — "answer this query, using the cache when it is safe to".
 *
 * <p>This is the hexagon's left-hand edge for the read path: every driving adapter (a REST controller,
 * a JDBC endpoint, a CLI, a test) speaks to the application through this interface and nothing else.
 * That is what makes the goal "the application should be equally controllable by users, other
 * applications, or automated tests" true rather than aspirational — the end-to-end wiring test and a
 * future REST controller call the identical method.
 *
 * <p>Implemented by {@code application.service.ExecuteCachedQueryService}. Driving adapters must depend
 * on this port, never on the service class: that rule is what lets the service be split, renamed, or
 * wrapped (metering, tracing, an RL policy) without touching a single adapter.
 */
public interface ExecuteCachedQueryUseCase {

    /**
     * Answer a canonicalised query.
     *
     * @param canonicalObject the deterministic description of query intent
     * @return the result frame plus whether it was served through the cache path
     */
    QueryResult execute(CanonicalQueryObject canonicalObject);

    /** Evaluates the source type check only if the ordinary route has state it could reuse. */
    default QueryResult executeWithReuseCheck(CanonicalQueryObject query, BooleanSupplier permitsReuse) {
        throw new UnsupportedOperationException("source-checked cache reads are not implemented");
    }

    /** Read a complete same-query bucket hit without executing Spark or planning cross-shape reuse. */
    default Optional<QueryResult> tryReadComplete(CanonicalQueryObject canonicalObject) {
        return Optional.empty();
    }

    default Optional<QueryResult> tryReadComplete(CanonicalQueryObject query, BucketSourceBinding source) {
        return Optional.empty();
    }

    default QueryResult executeCertified(CanonicalQueryObject query, BucketSourceBinding source) {
        throw new UnsupportedOperationException("certified cache reads are not implemented");
    }

    default void observeDemand(CanonicalQueryObject query) {}

    default boolean permitsBucketReads(CanonicalQueryObject query) { return false; }

}
