package com.cascada.fabric.domain.models;

import lombok.Builder;

@Builder
public record ClusterPorts(int driver, int blockManager, int http, int grpc) { }
