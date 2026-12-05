package com.cascada.spark.infra.spark;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.spark.sql.catalyst.expressions.AttributeReference;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.GreaterThanOrEqual;
import org.apache.spark.sql.catalyst.expressions.LessThan;
import org.apache.spark.sql.catalyst.expressions.Literal;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.types.DataTypes;
import scala.collection.immutable.List$;
import scala.jdk.javaapi.CollectionConverters;

/** Delta data-skipping produces a conservative set of files for a bucket, including deletion vectors. */
final class DeltaBucketCertificates {
    private final Snapshot snapshot;
    private final Map<String, Map<CubeInterval, String>> fileCertificates = new ConcurrentHashMap<>();

    DeltaBucketCertificates(Snapshot snapshot) {
        this.snapshot = snapshot;
    }

    boolean describes(Snapshot observed) {
        return snapshot == observed;
    }

    String certificate(ExactCubeSource source, String timeColumn, CubeInterval interval) {
        QueryCancellation.requireCurrentActive();
        String files = fileCertificates.computeIfAbsent(timeColumn, ignored -> new ConcurrentHashMap<>())
                .computeIfAbsent(interval, range -> fingerprintFiles(timeColumn, range));
        return fingerprint(List.of(source.path(), source.tableId(), source.schema(), source.semantics(),
                source.accessScope(), timeColumn, Long.toString(interval.start()), Long.toString(interval.end()), files));
    }

    private String fingerprintFiles(String timeColumn, CubeInterval interval) {
        var field = snapshot.schema().apply(timeColumn);
        var column = new AttributeReference(field.name(), field.dataType(), field.nullable(), field.metadata(),
                NamedExpression.newExprId(), List$.MODULE$.empty());
        var filters = List.<Expression>of(
                new GreaterThanOrEqual(column, Literal.create(interval.start(), DataTypes.LongType)),
                new LessThan(column, Literal.create(interval.end(), DataTypes.LongType)));
        var files = snapshot.filesForScan(CollectionConverters.asScala(filters).toList(), false).files().iterator();
        var fileHashes = new ArrayList<String>();
        while (files.hasNext()) {
            QueryCancellation.requireCurrentActive();
            fileHashes.add(fingerprint(List.of(files.next().json())));
        }
        Collections.sort(fileHashes);
        fileHashes.add(snapshot.metadata().json());
        fileHashes.add(snapshot.protocol().json());
        return fingerprint(fileHashes);
    }

    private static String fingerprint(List<String> fields) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                digest.update(Integer.toString(field.length()).getBytes(StandardCharsets.UTF_8));
                digest.update((byte) ':');
                digest.update(field.getBytes(StandardCharsets.UTF_8));
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }
}
