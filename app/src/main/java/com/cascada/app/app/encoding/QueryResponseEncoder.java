package com.cascada.app.app.encoding;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import com.cascada.cache.domain.models.frame.FrameColumnReader;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.io.SerializedString;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;

/** Encodes the final cache result, so exports preserve cache reconstruction and bypass semantics. */
public final class QueryResponseEncoder {
    private static final ObjectMapper JSON = new ObjectMapper();
    private QueryResponseEncoder() {}

    public static void json(ResultFrame frame, OutputStream output) throws IOException {
        FrameColumnReader[] readers = ResultCells.readers(frame);
        SerializedString[] names = frame.columnNames().stream().map(SerializedString::new)
                .toArray(SerializedString[]::new);
        try (JsonGenerator generator = JSON.getFactory().createGenerator(output)) {
            generator.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
            ResultCellVisitor<IOException> cells = new ResultCellVisitor<>() {
                public void nullValue() throws IOException { generator.writeNull(); }
                public void longValue(long value) throws IOException { generator.writeNumber(value); }
                public void doubleValue(double value) throws IOException { generator.writeNumber(value); }
                public void stringValue(String value) throws IOException { generator.writeString(value); }
                public void decimalValue(BigDecimal value) throws IOException { generator.writeNumber(value); }
            };
            generator.writeStartArray();
            for (int row = 0; row < frame.rowCount(); row++) {
                if ((row & 1023) == 0) {
                    QueryCancellation.requireCurrentActive();
                }
                generator.writeStartObject();
                for (int column = 0; column < readers.length; column++) {
                    generator.writeFieldName(names[column]);
                    ResultCells.visit(readers[column], row, cells);
                }
                generator.writeEndObject();
            }
            generator.writeEndArray();
        }
    }

    /** Caller deletes the temporary file after transport completes, including on cancellation. */
    public static Path parquet(ResultFrame frame) throws IOException {
        if (frame.columnNames().isEmpty()) {
            throw new IllegalArgumentException("Parquet requires a column schema");
        }
        Types.MessageTypeBuilder schema = Types.buildMessage();
        FrameColumnReader[] readers = ResultCells.readers(frame);
        int[] scales = new int[readers.length];
        for (int column = 0; column < readers.length; column++) {
            String name = frame.columnNames().get(column);
            FrameColumnReader reader = readers[column];
            switch (reader.type()) {
                case LONG -> schema.optional(PrimitiveType.PrimitiveTypeName.INT64).named(name);
                case DOUBLE -> schema.optional(PrimitiveType.PrimitiveTypeName.DOUBLE).named(name);
                case STRING -> schema.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                        .as(LogicalTypeAnnotation.stringType()).named(name);
                case DECIMAL -> {
                    int scale = 0;
                    int integerDigits = 0;
                    for (int row = 0; row < frame.rowCount(); row++) {
                        if ((row & 1023) == 0) {
                            QueryCancellation.requireCurrentActive();
                        }
                        if (!reader.isNullAt(row)) {
                            BigDecimal value = reader.decimalValue(row);
                            scale = Math.max(scale, value.scale());
                            integerDigits = Math.max(integerDigits, value.precision() - value.scale());
                        }
                    }
                    scales[column] = scale;
                    schema.optional(PrimitiveType.PrimitiveTypeName.BINARY)
                            .as(LogicalTypeAnnotation.decimalType(scale, Math.max(1, integerDigits + scale))).named(name);
                }
            }
        }
        MessageType type = schema.named("cascada_result");
        Path directory = Files.createTempDirectory("cascada-parquet-");
        Path file = directory.resolve("result.parquet");
        try {
            var support = new ParquetCellWriter(type, readers, scales);
            try (var writer = new ParquetRowWriterBuilder(new NioParquetFile(file), support)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED).build()) {
                for (int row = 0; row < frame.rowCount(); row++) {
                    if ((row & 1023) == 0) {
                        QueryCancellation.requireCurrentActive();
                    }
                    writer.write(row);
                }
            }
            return file;
        } catch (IOException | RuntimeException exportFailure) {
            try {
                deleteParquet(file);
            } catch (IOException cleanupFailure) {
                exportFailure.addSuppressed(cleanupFailure);
            }
            throw exportFailure;
        }
    }

    public static void deleteParquet(Path file) throws IOException {
        Files.deleteIfExists(file);
        Files.deleteIfExists(file.getParent());
    }
}
