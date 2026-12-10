package com.cascada.fabric.domain.services;

import com.cascada.sparkconfig.domain.models.SparkReference;
import com.cascada.fabric.domain.ports.in.PrepareClusterSettingsUseCase;
import com.cascada.fabric.domain.ports.out.ExecutorMemorySizingPort;
import com.cascada.fabric.domain.models.ClusterCapacity;
import com.cascada.fabric.domain.models.ClusterIdentity;
import com.cascada.fabric.domain.models.ClusterPorts;
import com.cascada.fabric.domain.models.ClusterStorage;
import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.sparkconfig.domain.models.SparkMemorySplit;
import java.util.Map;
import java.util.Objects;

public final class ClusterSettingsService implements PrepareClusterSettingsUseCase {
    private static final int MAX_EXECUTOR_CORE_COUNT = Integer.MAX_VALUE - 1;
    private static final int MAX_EXECUTOR_COUNT = Integer.MAX_VALUE;
    private static final int MAX_REPLICA_COUNT = 1;
    private static final int MAX_PORT_NUMBER = 65_535;

    private final ExecutorMemorySizingPort memorySizing;

    public ClusterSettingsService(ExecutorMemorySizingPort memorySizing) {
        this.memorySizing = Objects.requireNonNull(memorySizing, "memorySizing");
    }

    @Override
    public ClusterValues prepareClusterSettings(Map<String, String> settings) {
        Objects.requireNonNull(settings, "settings");
        String releaseName = settingOrDefault(settings, "CASCADA_RELEASE_NAME", "cascada");
        String copySuffix = settingOrDefault(settings, "CASCADA_COPY_SUFFIX", "copy1");
        String namespace = settingOrDefault(settings, "CASCADA_NAMESPACE", "default");
        int executorCoreCount = readBoundedIntegerSetting(
                settings, "CASCADA_EXECUTOR_CORES", 3, 1, MAX_EXECUTOR_CORE_COUNT);
        int minimumExecutors = readBoundedIntegerSetting(
                settings, "CASCADA_MIN_EXECUTORS", 2, 0, MAX_EXECUTOR_COUNT);
        int maximumExecutors = readBoundedIntegerSetting(
                settings, "CASCADA_MAX_EXECUTORS", 3, 1, MAX_EXECUTOR_COUNT);
        if (minimumExecutors > maximumExecutors) {
            throw new IllegalArgumentException("CASCADA_MIN_EXECUTORS must be <= CASCADA_MAX_EXECUTORS");
        }
        int initialExecutors = SparkReference.initialExecutors(minimumExecutors, maximumExecutors);
        int replicas = readBoundedIntegerSetting(
                settings, "CASCADA_REPLICAS", 1, 1, MAX_REPLICA_COUNT);
        int driverPort = readBoundedIntegerSetting(
                settings, "CASCADA_DRIVER_PORT", SparkReference.DRIVER_PORT, 1, MAX_PORT_NUMBER);
        int blockManagerPort = readBoundedIntegerSetting(
                settings, "CASCADA_BLOCKMGR_PORT", SparkReference.BLOCK_MANAGER_PORT, 1, MAX_PORT_NUMBER);
        int httpPort = readBoundedIntegerSetting(settings, "CASCADA_HTTP_PORT", 8000, 1, MAX_PORT_NUMBER);
        int grpcPort = readBoundedIntegerSetting(settings, "CASCADA_GRPC_PORT", 9090, 1, MAX_PORT_NUMBER);

        boolean gluten = SparkReference.parseGlutenEnabled(settings.get("CASCADA_GLUTEN_ENABLED"), true);
        int executorRamGigabytes = readBoundedIntegerSetting(settings, "CASCADA_EXECUTOR_RAM_GB", 16,
                SparkReference.minimumExecutorRamGigabytes(gluten), Integer.MAX_VALUE);
        SparkMemorySplit memory = memorySizing.deriveMemorySplit(executorRamGigabytes, gluten);
        long executorHeap = readExecutorHeapSetting(settings, memory, executorRamGigabytes);
        String driverMemory = settingOrDefault(settings, "CASCADA_DRIVER_MEMORY", SparkReference.DRIVER_MEMORY);
        if (!driverMemory.matches("[1-9][0-9]*g")) {
            throw new IllegalArgumentException("CASCADA_DRIVER_MEMORY must use whole GiB, e.g. 2g");
        }
        long driverMemoryGigabytes = Long.parseLong(driverMemory.substring(0, driverMemory.length() - 1));
        var identity = new ClusterIdentity(releaseName, copySuffix, namespace,
                settingOrDefault(settings, "CASCADA_CONTAINER_IMAGE", SparkReference.CONTAINER_IMAGE),
                settingOrDefault(settings, "CASCADA_IMAGE_PULL_SECRET", "regsec"),
                settingOrDefault(settings, "CASCADA_PLACEMENT_LABEL", "cascada.io/placement"),
                settingOrDefault(settings, "CASCADA_PLACEMENT_VALUE", "spread"));
        var capacity = new ClusterCapacity(memory, executorHeap, executorCoreCount,
                SparkReference.executorLimitCores(executorCoreCount),
                Math.min(Integer.MAX_VALUE, 2L * executorCoreCount * maximumExecutors),
                minimumExecutors, maximumExecutors, initialExecutors, replicas, gluten, driverMemoryGigabytes,
                settingOrDefault(settings, "CASCADA_DRIVER_MAX_RESULT_SIZE", "6g"));
        var ports = new ClusterPorts(driverPort, blockManagerPort, httpPort, grpcPort);
        var storage = new ClusterStorage(settingOrDefault(settings, "CASCADA_TIME_COLUMN", "ts"),
                settingOrDefault(settings, "CASCADA_MAIN_TABLE_NAME", "main"),
                settingOrDefault(settings, "CASCADA_MAIN_TABLE_PATH", "/DATA_ROOT/main"),
                settingOrDefault(settings, "REDIS_URL", "redis://valkey:6379"),
                settingOrDefault(settings, "CASCADA_HDFS_DEFAULT_FS", "hdfs://namenode:9000"),
                settingOrDefault(settings, "CASCADA_DATA_HOST_PATH", "/mnt/data-prod"),
                settingOrDefault(settings, "CASCADA_DATA_MOUNT_PATH", "/DATA_ROOT"));
        return new ClusterValues(identity, capacity, ports, storage);
    }

    private static long readExecutorHeapSetting(Map<String, String> settings, SparkMemorySplit memory,
                                                   int executorRamGigabytes) {
        String executorHeap = settingOrDefault(settings, "CASCADA_EXECUTOR_MEMORY", memory.heapAsSparkMemoryString());
        if (!executorHeap.matches("[1-9][0-9]*g")) {
            throw new IllegalArgumentException("CASCADA_EXECUTOR_MEMORY must use whole GiB");
        }
        long heapGigabytes = Long.parseLong(executorHeap.substring(0, executorHeap.length() - 1));
        if (heapGigabytes + memory.offHeapGigabytes() + memory.overheadGigabytes() > executorRamGigabytes) {
            throw new IllegalArgumentException("CASCADA_EXECUTOR_MEMORY + native memory + overhead exceeds CASCADA_EXECUTOR_RAM_GB");
        }
        return heapGigabytes;
    }

    private static String settingOrDefault(Map<String, String> settings, String key, String fallback) {
        String value = settings.get(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int readBoundedIntegerSetting(Map<String, String> settings, String key, int fallback,
                                                 int minimumAllowed, int maximumAllowed) {
        String value = settingOrDefault(settings, key, Integer.toString(fallback));
        try {
            int parsed = Integer.parseInt(value.trim());
            if (parsed < minimumAllowed || parsed > maximumAllowed) {
                throw new IllegalArgumentException(key + " must be between " + minimumAllowed + " and "
                        + maximumAllowed
                        + ", but was: '" + value + "'");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be an integer, but was: '" + value + "'", e);
        }
    }
}
