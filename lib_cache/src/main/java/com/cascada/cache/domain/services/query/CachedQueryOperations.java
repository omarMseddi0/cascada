package com.cascada.cache.domain.services.query;

import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.QueryResult;
import com.cascada.cache.domain.ports.in.ExecuteCachedQueryUseCase;
import com.cascada.identity.domain.models.QueryHash;
import java.util.Optional;
import java.util.function.BooleanSupplier;

/** Internal operations used to coordinate source-checked and exact cube reads. */
public interface CachedQueryOperations extends ExecuteCachedQueryUseCase {
    QueryResult executeWithReuseCheck(CanonicalQueryObject query, BooleanSupplier permitsReuse);

    QueryResult executeCertified(CanonicalQueryObject query, BucketSourceBinding source);

    Optional<QueryResult> tryReadComplete(CanonicalQueryObject query, BucketSourceBinding source);

    QueryHash queryHash(CanonicalQueryObject query);

    void observeDemand(CanonicalQueryObject query);

    boolean permitsBucketReads(CanonicalQueryObject query);
}
