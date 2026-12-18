package com.cascada.fabric.domain.services;

import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.sparkconfig.domain.services.SparkConfigurationDeriver;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ClusterSettingsServiceTest {

    @Test
    void defaultsApplyWhenNoSettingsAreProvided() {
        ClusterValues values = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of());
        assertThat(values.identity().namespace()).isEqualTo("default");
        assertThat(values.capacity().executorHeapGigabytes()).isEqualTo(6L);
        assertThat(values.capacity().executorCoreLimit()).isEqualTo(4); // default 3 cores + 1
    }

    @Test
    void derivesDriverWorkloadNameFromReleaseAndSuffix() {
        ClusterValues values = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(
                "CASCADA_RELEASE_NAME", "rel",
                "CASCADA_COPY_SUFFIX", "c2",
                "CASCADA_NAMESPACE", "ns"));
        assertThat(values.identity().driverWorkloadName()).isEqualTo("rel-driver-c2");
    }

    @Test
    void limitCoresTracksExecutorCores() {
        assertThat(new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of("CASCADA_EXECUTOR_CORES", "7"))
                .capacity().executorCoreLimit()).isEqualTo(8);
    }

    @Test
    void rejectsMalformedAndOutOfRangeNumericSettings() {
        assertInvalid("CASCADA_EXECUTOR_CORES", "notanumber");
        assertInvalid("CASCADA_EXECUTOR_CORES", "2147483647");
        assertInvalid("CASCADA_REPLICAS", "0");
        assertInvalid("CASCADA_DRIVER_PORT", "65536");
        assertInvalid("CASCADA_BLOCKMGR_PORT", "abc");
        assertInvalid("CASCADA_MIN_EXECUTORS", "-1");
        assertInvalid("CASCADA_MAX_EXECUTORS", "2147483648");
        assertThatThrownBy(() -> new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(
                "CASCADA_MIN_EXECUTORS", "4", "CASCADA_MAX_EXECUTORS", "3")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CASCADA_MIN_EXECUTORS");
    }

    @Test
    void acceptsRepresentableExecutorAndReplicaCounts() {
        ClusterValues values = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(
                "CASCADA_EXECUTOR_CORES", "2147483646",
                "CASCADA_MAX_EXECUTORS", "2147483647",
                "CASCADA_REPLICAS", "1"));

        assertThat(values.capacity().executorCoreLimit()).isEqualTo(Integer.MAX_VALUE);
        assertThat(values.capacity().maximumExecutors()).isEqualTo(Integer.MAX_VALUE);
        assertThat(values.capacity().driverReplicas()).isEqualTo(1);
    }

    @Test
    void initialExecutorTargetAlwaysFitsTheDynamicAllocationBounds() {
        ClusterValues singleExecutor = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(
                "CASCADA_MIN_EXECUTORS", "0", "CASCADA_MAX_EXECUTORS", "1"));
        assertThat(singleExecutor.capacity().initialExecutors()).isEqualTo(1);

        ClusterValues raisedMinimum = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(
                "CASCADA_MIN_EXECUTORS", "4", "CASCADA_MAX_EXECUTORS", "8"));
        assertThat(raisedMinimum.capacity().initialExecutors()).isEqualTo(4);
    }

    private static void assertInvalid(String key, String value) {
        assertThatThrownBy(() -> new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of(key, value)))
                .as("invalid setting %s=%s", key, value)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(key);
    }

    @Test
    void blankSettingFallsBackToDefault() {
        ClusterValues values = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of("CASCADA_NAMESPACE", "  "));
        assertThat(values.identity().namespace()).isEqualTo("default");
    }
    @Test
    void rejectsAnOversizedHeapAndMultipleDriversBehindOneHeadlessService() {
        assertInvalid("CASCADA_EXECUTOR_MEMORY", "16g");
        assertInvalid("CASCADA_REPLICAS", "2");
        assertInvalid("CASCADA_GLUTEN_ENABLED", "yes");
    }

    @Test
    void rejectsConflictingSocketsAndMemoryOverflowBeforeDeployment() {
        assertInvalid("CASCADA_HTTP_PORT", "9090");
        assertInvalid("CASCADA_BLOCKMGR_PORT", "8002");
        assertInvalid("CASCADA_GRPC_PORT", "8001");
        assertInvalid("CASCADA_EXECUTOR_MEMORY", Long.MAX_VALUE + "g");
        assertInvalid("CASCADA_DRIVER_MEMORY", Long.MAX_VALUE + "g");
    }
}
