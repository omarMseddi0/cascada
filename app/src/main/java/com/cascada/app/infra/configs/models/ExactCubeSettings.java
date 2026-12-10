package com.cascada.app.infra.configs.models;

/** Deployment settings for exact composition and the access scope attached to cached buckets. */
public record ExactCubeSettings(boolean enabled, String accessScope) { }
