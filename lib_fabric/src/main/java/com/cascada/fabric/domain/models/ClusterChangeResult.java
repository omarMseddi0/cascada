package com.cascada.fabric.domain.models;

import java.util.List;

/** A cluster lifecycle request's result: its status and, for a deploy, the applied resources. */
public record ClusterChangeResult(String status, List<String> resources) { }
