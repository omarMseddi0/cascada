package com.cascada.fabric.domain.models;

public record ClusterStorage(String timeColumn, String mainTableName, String mainTablePath, String valkeyUrl,
                             String hdfsDefaultFilesystem, String dataHostPath, String dataMountPath) { }
