package com.cascada.fabric.domain.models;

import java.util.regex.Pattern;

/** Prepared cluster settings used by deployment and driver lifecycle operations. */
public record ClusterValues(ClusterIdentity identity, ClusterCapacity capacity, ClusterPorts ports, ClusterStorage storage) {
    private static final Pattern SINGLE_LINE_SCALAR = Pattern.compile("[\\p{L}\\p{M}\\p{N}_./:@=+,%?~\\-]*");

    public ClusterValues {
        requireScalar("releaseName", identity.releaseName());
        requireScalar("copySuffix", identity.copySuffix());
        requireScalar("namespace", identity.namespace());
        requireScalar("containerImage", identity.containerImage());
        requireScalar("imagePullSecret", identity.imagePullSecret());
        requireScalar("driverMaxResultSize", capacity.driverMaxResultSize());
        requireScalar("placementLabel", identity.placementLabel());
        requireScalar("placementValue", identity.placementValue());
        requireScalar("timeColumn", storage.timeColumn());
        requireScalar("mainTableName", storage.mainTableName());
        requireScalar("mainTablePath", storage.mainTablePath());
        requireScalar("redisUrl", storage.valkeyUrl());
        requireScalar("hdfsDefaultFs", storage.hdfsDefaultFilesystem());
        requireScalar("dataHostPath", storage.dataHostPath());
        requireScalar("dataMountPath", storage.dataMountPath());
    }

    private static void requireScalar(String name, String value) {
        if (value == null || !SINGLE_LINE_SCALAR.matcher(value).matches()) {
            throw new IllegalArgumentException("Unsafe manifest placeholder: " + name
                    + "; use simple scalar values and percent-encode special URL characters");
        }
    }
}
