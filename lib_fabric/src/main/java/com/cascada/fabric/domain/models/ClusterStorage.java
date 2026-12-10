package com.cascada.fabric.domain.models;

import lombok.Builder;

@Builder
public record ClusterStorage(String timeColumn, String mainTableName, String mainTablePath, String valkeyUrl,
                             String hdfsDefaultFilesystem, String dataHostPath, String dataMountPath) { }
