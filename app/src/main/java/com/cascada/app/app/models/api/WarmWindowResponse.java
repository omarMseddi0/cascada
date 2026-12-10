package com.cascada.app.app.models.api;

import lombok.Builder;

@Builder
public record WarmWindowResponse(int patternsWarmed, int bucketsWarmed, int bucketsSkipped) { }
