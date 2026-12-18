package com.cascada.cache.domain.services.hashing;

import com.cascada.cache.domain.models.hashing.HashComponents;
import com.cascada.cache.domain.models.merge.AggregateFunction;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.time.CacheTimeConstants;
import com.cascada.identity.domain.models.QueryHash;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Generates the time-independent logic hash of a query, ported from {@code generate_query_hash} in
 * {@code cache_hashing.py}.
 *
 * <p>Two correctness properties are preserved exactly:
 * <ul>
 *   <li><b>Fixed-step strategy</b> — for a time-series query the step folded into the hash is the
 *       universal fixed step (default 300s), never the user's requested step, so that a one-day and
 *       a seven-day version of the same query share buckets. Global aggregates use step 0.</li>
 *   <li><b>Stable clause identity</b> — group-by, aggregate, filter and source lists are sorted
 *       before hashing, while projection order is preserved because SQL result columns are
 *       ordinal. The canonical JSON sorts object keys.</li>
 * </ul>
 *
 * <p>The digest is MD5 over the UTF-8 canonical string. Its semantics version prevents entries
 * created under older projection-order rules from being reused after a cache identity change.
 */
public final class QueryHashGenerator {

    /** Stable layouts use a separate bucket_projection field to isolate earlier alias-bound payloads. */
    private static final int CANONICAL_SEMANTICS_VERSION = 4;

    /** Builds the logic hash for a canonical object using the platform default fixed step. */
    public QueryHash generateQueryHash(CanonicalQueryObject canonicalObject) {
        return generateQueryHash(canonicalObject, CacheTimeConstants.DEFAULT_CACHE_STEP_SECONDS);
    }

    public QueryHash generateQueryHash(CanonicalQueryObject canonicalObject, int fixedStepSeconds) {
        int step = canonicalObject.metadata().isTimeSeries() ? fixedStepSeconds : 0;
        String canonicalString = buildCanonicalString(canonicalObject, step);
        return new QueryHash(md5Hexadecimal(canonicalString));
    }

    /** Exposed for tests and diagnostics: the exact string that is hashed. */
    public String buildCanonicalString(CanonicalQueryObject canonicalObject, int step) {

        Map<String, Object> hashDna = new TreeMap<>();
        hashDna.put("canonical_semantics_version", CANONICAL_SEMANTICS_VERSION);
        if (canonicalObject.metadata().measureAggregates().containsValue(AggregateFunction.AVERAGE)) {
            hashDna.put("native_average", 1);
        }
        var layout = canonicalObject.bucketLayout();
        boolean stableLabels = !layout.projections().isEmpty();
        HashComponents components = stableLabels ? layout.identity() : canonicalObject.hashComponents();
        hashDna.put("group_by", sortedCopy(components.groupBy()));
        hashDna.put("aggregates", sortedCopy(components.aggregates()));
        hashDna.put("filters", sortedCopy(components.filters()));
        hashDna.put("step", step);
        hashDna.put("source_signature", sortedCopy(canonicalObject.sourceSignature()));
        if (stableLabels) {
            hashDna.put("bucket_projection", layout.projections());
        } else {
            hashDna.put("projection_signature", canonicalObject.projectionSignature());
        }

        Map<String, String> compositeAliases = canonicalObject.metadata().compositeAliases();
        if (!stableLabels && !compositeAliases.isEmpty()) {
            hashDna.put("composite_aliases", new TreeMap<>(compositeAliases));
        }

        // HAVING, JOIN ON conditions and DISTINCT change the answer, so they must change the key.
        List<String> logicSignature = canonicalObject.logicSignature();
        if (!logicSignature.isEmpty()) {
            hashDna.put("logic_signature", sortedCopy(logicSignature));
        }

        return CanonicalJsonWriter.write(hashDna);
    }

    private static List<String> sortedCopy(List<String> values) {
        return values.stream().sorted().toList();
    }

    private static String md5Hexadecimal(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            return HexFormat.of().formatHex(digest.digest(input.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("MD5 is a required JDK algorithm but was unavailable", impossible);
        }
    }
}
