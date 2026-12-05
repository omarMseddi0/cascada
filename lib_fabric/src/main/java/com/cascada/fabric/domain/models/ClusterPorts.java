package com.cascada.fabric.domain.models;

public record ClusterPorts(int driver, int blockManager, int http, int grpc) { }
