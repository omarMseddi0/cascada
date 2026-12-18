package com.cascada.cache.domain.services;

import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.frame.ResultFrameBuilder;
import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.merge.AverageIngredients;
import com.cascada.cache.domain.services.merge.TypedFrameAccumulator;
import com.cascada.cache.domain.services.merge.TypedFrameAggregator;
import java.util.List;
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class IncrementalFrameMerge {
    private static final Logger LOGGER = Logger.getLogger(IncrementalFrameMerge.class.getName());
    private final FrameMergeService frameMergeService;
    private final CanonicalQueryObject query;
    private ResultFrame inputSchema;
    private ResultFrame firstEmptyFrame;
    private ResultFrame nativeResult;
    private TypedFrameAccumulator accumulator;
    private RuntimeException mergeFailure;
    private long inputRows;

    IncrementalFrameMerge(FrameMergeService frameMergeService, CanonicalQueryObject query) {
        this.frameMergeService = frameMergeService;
        this.query = query;
    }

    void addCached(ResultFrame frame, boolean completeBucket) {
        var restored = query.bucketLayout().restore(frame);
        var names = restored.columnNames();
        if (names.stream().noneMatch(AverageIngredients::isNativeColumn)) {
            add(restored);
            return;
        }
        if (completeBucket && !query.isTimeSeries() && !restored.hasLossyStrings()
                && query.metadata().compositeAliases().isEmpty() && !query.outputColumns().isEmpty()) {
            var columns = query.outputColumns().stream().map(label -> {
                String nativeName = AverageIngredients.nativeColumn(label);
                return names.contains(nativeName) ? nativeName : label;
            }).toList();
            nativeResult = restored.project(columns, query.outputColumns());
            return;
        }
        // Combining buckets still requires weighted SUM and COUNT, never an average of averages.
        var ingredients = names.stream().filter(name -> !AverageIngredients.isNativeColumn(name)).toList();
        add(restored.project(ingredients, ingredients));
    }

    /** Deferred merge errors preserve authoritative fallback after the original fetch/query phases. */
    public void add(ResultFrame frame) {
        if (mergeFailure != null) {
            return;
        }
        try {
            Objects.requireNonNull(frame, "frame");
            if (frame.hasLossyStrings()) {
                throw new IllegalArgumentException("cannot merge a frame with lossy string keys");
            }
            if (inputSchema == null) {
                ResultFrameBuilder descriptor = ResultFrame.builder();
                for (String column : frame.columnNames()) {
                    descriptor.column(column, frame.columnType(column));
                }
                inputSchema = descriptor.build();
                if (frame.isEmpty()) {
                    firstEmptyFrame = frame;
                }
            } else {
                TypedFrameAggregator.validateCompatibleSchemas(List.of(inputSchema, frame));
            }
            inputRows += frame.rowCount();
            if (frame.isEmpty()) {
                return;
            }
            if (accumulator == null) {
                accumulator = frameMergeService.createAccumulator(inputSchema, query);
            }
            accumulator.accept(frame);
        } catch (RuntimeException invalidMerge) {
            mergeFailure = invalidMerge;
        }
    }

    public ResultFrame finish() {
        if (nativeResult != null) {
            return frameMergeService.finishReconstructedFrame(nativeResult, query);
        }
        if (mergeFailure != null) {
            throw mergeFailure;
        }
        if (inputSchema == null) {
            return ResultFrame.empty();
        }
        if (accumulator == null) {
            ResultFrame emptyFrame = firstEmptyFrame == null ? inputSchema : firstEmptyFrame;
            return frameMergeService.finishMergedFrame(emptyFrame, query);
        }
        boolean monitor = LOGGER.isLoggable(Level.FINE);
        long started = monitor ? System.nanoTime() : 0L;
        ResultFrame answer = frameMergeService.finishAccumulatedFrame(accumulator, query);
        if (monitor) {
            LOGGER.fine("Incremental cache merge: input_rows=" + inputRows
                    + " output_rows=" + answer.rowCount() + " finish_ms=" + (System.nanoTime() - started) / 1_000_000.0);
        }
        return answer;
    }
}
