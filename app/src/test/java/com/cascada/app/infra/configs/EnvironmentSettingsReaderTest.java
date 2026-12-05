package com.cascada.app.infra.configs;

import com.cascada.app.infra.configs.models.EngineSettings;
import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EnvironmentSettingsReaderTest {

    @Test
    void rejectsMistypedRunModes() {
        assertThatThrownBy(() -> read(Map.of("CASCADA_RUN_MODE", "clustr")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("CASCADA_RUN_MODE");
    }

    @Test
    void valkeyIsUsedWithBothSparkPlacements() {
        assertThat(read(Map.of()).useLocalSpark()).isTrue();
        assertThat(read(Map.of("CASCADA_RUN_MODE", "cluster", "CASCADA_CACHE_BACKEND", " Valkey "))
                .useLocalSpark()).isFalse();
    }

    @Test
    void rejectsRemovedOrUnknownStorageChoices() {
        for (String backend : new String[]{"memory", "disk"}) {
            assertThatThrownBy(() -> read(Map.of("CASCADA_CACHE_BACKEND", backend)))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("CASCADA_CACHE_BACKEND");
        }
    }

    @Test
    void validLongBucketWidthIsNotNarrowedToAnInt() {
        EngineSettings settings = read(Map.of("CASCADA_BUCKET_SECONDS", "4294967296"));

        assertThat(settings.cacheExecution().bucketSeconds()).isEqualTo(4_294_967_296L);
    }

    @Test
    void fixedStepRejectsLongValuesOutsideTheIntRangeInsteadOfWrapping() {
        assertThatThrownBy(() -> read(Map.of("CASCADA_FIXED_STEP_SECONDS", "4294967297")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CASCADA_FIXED_STEP_SECONDS");
    }

    @Test
    void warmingTopNRejectsLongValuesOutsideTheIntRangeInsteadOfWrapping() {
        assertThatThrownBy(() -> read(Map.of("CASCADA_WARMING_TOP_N", "4294967297")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CASCADA_WARMING_TOP_N");
    }

    @Test
    void mergeWorkerCountIsReadFromTheEnvironment() {
        EngineSettings settings = read(Map.of("CASCADA_MERGE_WORKERS", "8"));

        assertThat(settings.cacheExecution().mergeWorkerCount()).isEqualTo(8);
    }

    @Test
    void mergeWorkerCountDefaultsWhenUnset() {
        EngineSettings settings = read(Map.of());

        assertThat(settings.cacheExecution().mergeWorkerCount())
                .isEqualTo(CacheExecutionConfiguration.DEFAULT_MERGE_WORKER_COUNT);
    }

    @Test
    void mergeWorkerCountRejectsZero() {
        assertThatThrownBy(() -> read(Map.of("CASCADA_MERGE_WORKERS", "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CASCADA_MERGE_WORKERS");
    }

    private static EngineSettings read(Map<String, String> values) {
        return new EnvironmentSettingsReader(values::get).read();
    }
    @Test
    void usesTheDefaultAccessScopeOnlyWhenTheValueIsUnset() {
        var defaults = EnvironmentSettingsReader.exactCubeSettings(null, null);
        assertThat(defaults.enabled()).isFalse();
        assertThat(defaults.accessScope()).isEqualTo("registered-source/full-table/v1");
        var disabledScope = EnvironmentSettingsReader.exactCubeSettings("true", " ");
        assertThat(disabledScope.enabled()).isTrue();
        assertThat(disabledScope.accessScope()).isEqualTo(" ");
    }
}
