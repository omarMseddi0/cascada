package com.cascada.cache.infra.serialization;

import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.infra.exceptions.CacheSerializationException;

/** Converts cache frames to and from the payload persisted by the storage adapter. */
public interface CacheFrameCodec {
    byte[] serialize(ResultFrame frame);

    /** Decodes a payload or throws {@link CacheSerializationException} if it cannot be decoded. */
    ResultFrame deserialize(byte[] payload);
}
