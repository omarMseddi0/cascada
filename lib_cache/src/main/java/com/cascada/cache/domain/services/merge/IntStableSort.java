package com.cascada.cache.domain.services.merge;

import com.cascada.cache.domain.models.cancellation.QueryCancellation;
import java.util.function.IntBinaryOperator;

/** Stable bottom-up merge sort of primitive row or group ids; no boxing, no per-element adapter. */
public final class IntStableSort {

    private IntStableSort() {
    }

    /** Sorts {@code ids} in place; equal elements keep their input order. */
    public static void sort(int[] ids, IntBinaryOperator comparator) {
        if (ids.length < 2) return;
        int[] source = ids, target = new int[ids.length];
        for (long width = 1; width < ids.length; width *= 2) {
            for (long start = 0; start < ids.length; start += width * 2) {
                int left = (int) start, middle = (int) Math.min(start + width, ids.length);
                int right = middle, end = (int) Math.min(start + width * 2, ids.length), out = left;
                while (left < middle && right < end) {
                    target[out++] = comparator.applyAsInt(source[left], source[right]) <= 0 ? source[left++] : source[right++];
                }
                while (left < middle) target[out++] = source[left++];
                while (right < end) target[out++] = source[right++];
            }
            int[] swap = source; source = target; target = swap;
        }
        if (source != ids) System.arraycopy(source, 0, ids, 0, ids.length);
    }

    /** Return SQL output row ids, keeping only the requested top rows when possible. */
    public static int[] select(int rowCount, int limit, boolean ordered, IntBinaryOperator comparator) {
        int[] selectedRows = new int[limit];
        if (limit > 0 && ordered && limit < rowCount) {
            // Keep a bounded heap with the worst selected row at the root.
            int heapSize = 0;
            for (int row = 0; row < rowCount; row++) {
                if ((row & 1023) == 0) QueryCancellation.requireCurrentActive();
                if (heapSize < limit) {
                    int slot = heapSize++;
                    while (slot > 0) {
                        int parent = (slot - 1) >>> 1;
                        if (comparator.applyAsInt(row, selectedRows[parent]) <= 0) {
                            break;
                        }
                        selectedRows[slot] = selectedRows[parent];
                        slot = parent;
                    }
                    selectedRows[slot] = row;
                } else if (comparator.applyAsInt(row, selectedRows[0]) < 0) {
                    int slot = 0;
                    while (slot < heapSize / 2) {
                        int child = slot * 2 + 1;
                        if (child + 1 < heapSize && comparator.applyAsInt(selectedRows[child + 1], selectedRows[child]) > 0) {
                            child++;
                        }
                        if (comparator.applyAsInt(row, selectedRows[child]) >= 0) {
                            break;
                        }
                        selectedRows[slot] = selectedRows[child];
                        slot = child;
                    }
                    selectedRows[slot] = row;
                }
            }
            sort(selectedRows, comparator);
        } else if (limit > 0) {
            for (int row = 0; row < limit; row++) {
                selectedRows[row] = row;
            }
            if (ordered) {
                sort(selectedRows, comparator);
            }
        }

        return selectedRows;
    }
}
