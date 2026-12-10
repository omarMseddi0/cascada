package com.cascada.cache.domain.models.cube;

import com.cascada.cache.domain.models.cube.CachedShapeEntry;
import java.util.BitSet;

public record IndexedShape(CachedShapeEntry entry, BitSet groupByBits, BitSet filterBits) {
}
