package com.demo.flink;

import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Lit la valeur d'un message Kafka (JSON UTF-8) en RawEvent.
 * Contrat strict, comme dans UxFrictionJob : un message hors contrat fait échouer le job plutôt que de produire des valeurs inventées.
 */
public class RawEventSchema extends AbstractDeserializationSchema<RawEvent> {
    private static final long serialVersionUID = 1L;

    @Override
    public RawEvent deserialize(byte[] message) throws IOException {
        try {
            return EventJson.parse(new String(message, StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            throw new IOException("Message Kafka hors contrat : " + e.getMessage(), e);
        }
    }
}
