package com.cascada.fabric.infra.manifest;

import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.sparkconfig.domain.models.SparkReference;
import java.util.LinkedHashMap;
import java.util.Map;

/** Maps the deployment plan to scalar placeholders owned by the Kubernetes manifests. */
final class ClusterManifestValues {
    private ClusterManifestValues() { }

    static Map<String, String> from(ClusterValues cluster) {
        var identity = cluster.identity();
        var capacity = cluster.capacity();
        var ports = cluster.ports();
        var storage = cluster.storage();
        String release = identity.releaseName();
        String suffix = identity.copySuffix();
        String driverService = release + "-spark-driver-" + suffix;
        var values = new LinkedHashMap<String, String>();
        values.put("executorOverhead", capacity.executorMemory().overheadGigabytes() + "g");
        values.put("executorOffHeap", capacity.executorMemory().offHeapGigabytes() + "g");
        values.put("glutenEnabled", Boolean.toString(capacity.glutenEnabled()));
        values.put("sparkPlugins", capacity.glutenEnabled() ? SparkReference.GLUTEN_PLUGIN : "");
        values.put("shuffleManager", capacity.glutenEnabled() ? SparkReference.COLUMNAR_SHUFFLE_MANAGER : SparkReference.SORT_SHUFFLE_MANAGER);
        values.put("releaseName", release);
        values.put("copySuffix", suffix);
        values.put("namespace", identity.namespace());
        values.put("containerImage", identity.containerImage());
        values.put("imagePullSecret", identity.imagePullSecret());
        values.put("serviceAccountName", release + "-spark-" + suffix);
        values.put("driverWorkloadName", identity.driverWorkloadName());
        values.put("driverServiceName", driverService);
        values.put("clusterRoleBindingName", release + "-cluster-edit-binding-" + suffix);
        values.put("roleName", release + "-namespace-role-" + suffix);
        values.put("roleBindingName", release + "-namespace-role-binding-" + suffix);
        values.put("coreSiteConfigMapName", release + "-hadoop-core-site-config-" + suffix);
        values.put("hdfsSiteConfigMapName", release + "-hadoop-hdfs-site-config-" + suffix);
        values.put("podTemplateConfigMapName", release + "-spark-executor-pod-template-config-" + suffix);
        values.put("sparkConfigMapName", release + "-spark-config-" + suffix);
        values.put("log4jConfigMapName", release + "-spark-log4j-config-" + suffix);
        values.put("podNamePrefix", release + "-exec-" + suffix);
        values.put("executorMemory", capacity.executorHeapGigabytes() + "g");
        values.put("executorCores", Integer.toString(capacity.executorCores()));
        values.put("shufflePartitions", Long.toString(capacity.shufflePartitions()));
        values.put("executorLimitCores", Integer.toString(capacity.executorCoreLimit()));
        values.put("driverMemory", capacity.driverMemoryGigabytes() + "g");
        values.put("driverMaxResultSize", capacity.driverMaxResultSize());
        values.put("driverPodMemory", (capacity.driverMemoryGigabytes() + 1) + "Gi");
        values.put("minExecutors", Integer.toString(capacity.minimumExecutors()));
        values.put("maxExecutors", Integer.toString(capacity.maximumExecutors()));
        values.put("initialExecutors", Integer.toString(capacity.initialExecutors()));
        values.put("replicas", Integer.toString(capacity.driverReplicas()));
        values.put("driverPort", Integer.toString(ports.driver()));
        values.put("blockManagerPort", Integer.toString(ports.blockManager()));
        values.put("httpPort", Integer.toString(ports.http()));
        values.put("grpcPort", Integer.toString(ports.grpc()));
        values.put("driverHost", driverService + "." + identity.namespace() + ".svc.cluster.local");
        values.put("placementLabel", identity.placementLabel());
        values.put("placementValue", identity.placementValue());
        values.put("timeColumn", storage.timeColumn());
        values.put("mainTableName", storage.mainTableName());
        values.put("mainTablePath", storage.mainTablePath());
        values.put("redisUrl", storage.valkeyUrl());
        values.put("hdfsDefaultFs", storage.hdfsDefaultFilesystem());
        values.put("dataHostPath", storage.dataHostPath());
        values.put("dataMountPath", storage.dataMountPath());
        return values;
    }
}
