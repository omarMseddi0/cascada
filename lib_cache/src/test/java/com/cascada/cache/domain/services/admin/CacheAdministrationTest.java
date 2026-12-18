package com.cascada.cache.domain.services.admin;

import com.cascada.cache.infra.cache.ValkeyCacheBackendAdapter;
import com.cascada.cache.infra.index.InMemoryCoverageIndexAdapter;
import com.cascada.cache.infra.serialization.PortableFrameSerializer;
import com.cascada.cache.domain.ports.out.CacheBackendPort;
import com.cascada.cache.domain.services.cube.CubeShapeCatalog;
import com.cascada.cache.domain.models.admin.CacheScope;
import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.frame.ResultFrameBuilder;
import com.cascada.cache.domain.models.key.CacheKeyConstants;
import com.cascada.cache.domain.models.admin.CacheSizeReport;
import com.cascada.cache.domain.models.cube.QueryShape;
import com.cascada.cache.domain.models.time.TimeRange;
import com.cascada.cache.fixture.ValkeyTestDatabase;
import com.cascada.identity.domain.models.QueryHash;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies global cache measurement, full flush, and surgical prefix flush behavior. */
@EnabledIfEnvironmentVariable(named = ValkeyTestDatabase.ENVIRONMENT_VARIABLE, matches = ".+")
final class CacheAdministrationTest {

    @RegisterExtension
    final ValkeyTestDatabase valkey = new ValkeyTestDatabase();

    @BeforeEach
    void connectValkey() {
        backend = valkey.cache(new PortableFrameSerializer());
        admin = new CacheAdministrationService(backend);
    }

    private CacheBackendPort backend;
    private CacheAdministrationService admin;

    private ResultFrame frame(int rows) {
        ResultFrameBuilder builder = ResultFrame.builder()
                .column("appName", ColumnType.STRING)
                .column("SUM(bytes)", ColumnType.DOUBLE);
        for (int i = 0; i < rows; i++) {
            builder.row(Map.of("appName", "app" + i, "SUM(bytes)", (double) i));
        }
        return builder.build();
    }

    private String bucketKey(String hash, long bucketStart) {
        return "QC:V4:B86400:" + hash + ":" + bucketStart;
    }

    @Test
    void emptyCacheReportsZeroMegabytesAndBuckets() {
        CacheSizeReport report = admin.measureCacheSize();
        assertThat(report.totalBytes()).isZero();
        assertThat(report.totalMegabytes()).isZero();
        assertThat(report.bucketCount()).isZero();
    }

    @Test
    void sizeReportMeasuresAllStoredBucketBlobsGlobally() {
        backend.store(bucketKey("abc123", 0), frame(100), Duration.ofDays(1));
        backend.store(bucketKey("abc123", 86_400), frame(100), Duration.ofDays(1));

        CacheSizeReport report = admin.measureCacheSize();

        assertThat(report.bucketCount()).isEqualTo(2);
        assertThat(report.totalBytes()).isGreaterThan(0);
        assertThat(report.totalMegabytes())
                .isEqualTo(Math.round(report.totalBytes() / (1024.0 * 1024.0) * 100.0) / 100.0);
    }

    @Test
    void globalMeasurementAndFlushIgnoreKeysOutsideTheBucketNamespace() {
        ValkeyCacheBackendAdapter sharedBackend =
                valkey.cache(new PortableFrameSerializer());
        CacheAdministrationService sharedAdmin = new CacheAdministrationService(sharedBackend);
        sharedBackend.store(bucketKey("hash", 0), frame(10), Duration.ofDays(1));
        String foreignKey = "application:settings:theme";
        sharedBackend.store(foreignKey, frame(1), Duration.ofDays(1));
        try {
            assertThat(sharedAdmin.measureCacheSize().bucketCount()).isEqualTo(1);
            assertThat(sharedAdmin.flushEverything()).isEqualTo(1);
            assertThat(sharedBackend.existsForKeys(List.of(foreignKey))).containsExactly(true);
            assertThat(sharedAdmin.measureCacheSize()).isEqualTo(CacheSizeReport.empty());
        } finally {
            sharedBackend.evict(foreignKey);
        }
    }

    @Test
    void flushEverythingClearsCoverageAndCubeState() {
        InMemoryCoverageIndexAdapter coverage = new InMemoryCoverageIndexAdapter();
        CubeShapeCatalog cube = new CubeShapeCatalog();
        CacheAdministrationService invalidatingAdmin = new CacheAdministrationService(backend, coverage, cube);
        QueryHash hash = QueryHash.of("0000000000000000000000000000000a");
        coverage.markCached(hash, 86_400, 0);
        cube.register(new TimeRange(0, 86_399),
                new QueryShape(java.util.Set.of(), java.util.Set.of(), java.util.Set.of("SUM(x)")),
                ResultFrame.builder().column("SUM(x)", ColumnType.DOUBLE).row(Map.of("SUM(x)", 1.0)).build());

        invalidatingAdmin.flushEverything();

        assertThat(coverage.load(hash, 86_400)).isEmpty();
        assertThat(cube.windowCount()).isZero();
    }

    @Test
    void flushKeyPrefixEvictsOnlyTheSelectedQueryFamily() {
        backend.store(bucketKey("hashA", 0), frame(10), Duration.ofDays(1));
        backend.store(bucketKey("hashA", 86_400), frame(10), Duration.ofDays(1));
        backend.store(bucketKey("hashB", 0), frame(10), Duration.ofDays(1));

        long purged = admin.flushKeyPrefix("QC:V4:B86400:hashA:");

        assertThat(purged).isEqualTo(2);
        assertThat(admin.measureCacheSize().bucketCount()).isEqualTo(1);
    }

    @Test
    void everythingScopeMatchesOnlyWellFormedCacheBucketKeys() {
        assertThat(CacheScope.everything().matches("QC:V4:B86400:hash:0")).isTrue();
        assertThat(CacheScope.everything().matches("QC:V4:B86400:hash:0:extra")).isFalse();
        assertThat(CacheScope.everything().matches("application:settings:theme")).isFalse();
        assertThat(CacheScope.forKeyPrefix("QC:V4:B86400:hash:").matches("QC:V4:B86400:hash:0")).isTrue();
        assertThat(CacheScope.forKeyPrefix("QC:V4:B86400:hash:").matches("QC:V4:B86400:other:0")).isFalse();
        assertThat(CacheKeyConstants.isBucketKey("QC:V4:badBucket:hash:0")).isFalse();
    }

    @Test
    void prefixScopesCannotDeleteOtherApplicationsOrTrackerKeys() {
        for (String unsafe : List.of("", "s", "Q", "QT:V1:", "session:")) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> CacheScope.forKeyPrefix(unsafe))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var scope = CacheScope.forKeyPrefix("QC:V4:");
        assertThat(scope.matches("session:user:42")).isFalse();
        assertThat(scope.matches("QT:V1:TOP")).isFalse();
        assertThat(scope.matches("QC:V4:application-settings")).isFalse();
        assertThat(scope.matches("QC:V4:B86400:hash:0")).isTrue();
    }
}
