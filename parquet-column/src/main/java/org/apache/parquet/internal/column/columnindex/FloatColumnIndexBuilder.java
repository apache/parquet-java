/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.parquet.internal.column.columnindex;

import static java.nio.ByteOrder.LITTLE_ENDIAN;

import it.unimi.dsi.fastutil.floats.FloatArrayList;
import it.unimi.dsi.fastutil.floats.FloatList;
import java.nio.ByteBuffer;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.PrimitiveComparator;
import org.apache.parquet.schema.PrimitiveType;

class FloatColumnIndexBuilder extends ColumnIndexBuilder {
  private static class FloatColumnIndex extends ColumnIndexBase<Float> {
    private float[] minValues;
    private float[] maxValues;
    private final boolean isIeee754TotalOrder;

    private FloatColumnIndex(PrimitiveType type) {
      super(type);
      isIeee754TotalOrder = type.columnOrder().equals(ColumnOrder.ieee754TotalOrder());
    }

    @Override
    boolean mayHaveNaNPollutedMinMax() {
      return !isIeee754TotalOrder;
    }

    @Override
    boolean isNaNLiteral(Object value) {
      return Float.isNaN((float) value);
    }

    @Override
    boolean isMinNaN(int arrayIndex) {
      return Float.isNaN(minValues[arrayIndex]);
    }

    @Override
    boolean isMaxNaN(int arrayIndex) {
      return Float.isNaN(maxValues[arrayIndex]);
    }

    @Override
    boolean hasNaNs(int pageIndex) {
      return nanCounts == null || nanCounts[pageIndex] > 0;
    }

    @Override
    ByteBuffer getMinValueAsBytes(int pageIndex) {
      return convert(minValues[pageIndex]);
    }

    @Override
    ByteBuffer getMaxValueAsBytes(int pageIndex) {
      return convert(maxValues[pageIndex]);
    }

    @Override
    String getMinValueAsString(int pageIndex) {
      return stringifier.stringify(minValues[pageIndex]);
    }

    @Override
    String getMaxValueAsString(int pageIndex) {
      return stringifier.stringify(maxValues[pageIndex]);
    }

    // Older TYPE_ORDER bounds may report only one sign of zero. Widen them for
    // filtering without changing the stored values exposed by the index.
    private float minForFiltering(int arrayIndex) {
      float value = minValues[arrayIndex];
      return !isIeee754TotalOrder && value == 0.0f ? -0.0f : value;
    }

    private float maxForFiltering(int arrayIndex) {
      float value = maxValues[arrayIndex];
      return !isIeee754TotalOrder && value == 0.0f ? +0.0f : value;
    }

    @Override
    @SuppressWarnings("unchecked")
    <T extends Comparable<T>> Statistics<T> createStats(int arrayIndex) {
      return (Statistics<T>)
          new Statistics<>(minForFiltering(arrayIndex), maxForFiltering(arrayIndex), comparator);
    }

    @Override
    ValueComparator createValueComparator(Object value) {
      final float v = (float) value;
      return new ValueComparator() {
        @Override
        int compareValueToMin(int arrayIndex) {
          return comparator.compare(v, minForFiltering(arrayIndex));
        }

        @Override
        int compareValueToMax(int arrayIndex) {
          return comparator.compare(v, maxForFiltering(arrayIndex));
        }
      };
    }
  }

  private final FloatList minValues = new FloatArrayList();
  private final FloatList maxValues = new FloatArrayList();
  private boolean invalid;
  private final boolean isIeee754TotalOrder;

  FloatColumnIndexBuilder(PrimitiveType type) {
    this.isIeee754TotalOrder = type.columnOrder().equals(ColumnOrder.ieee754TotalOrder());
  }

  private static float convert(ByteBuffer buffer) {
    return buffer.order(LITTLE_ENDIAN).getFloat(0);
  }

  private static ByteBuffer convert(float value) {
    return ByteBuffer.allocate(Float.BYTES).order(LITTLE_ENDIAN).putFloat(0, value);
  }

  @Override
  void addMinMaxFromBytes(ByteBuffer min, ByteBuffer max) {
    minValues.add(convert(min));
    maxValues.add(convert(max));
  }

  @Override
  void addMinMax(Object min, Object max) {
    float fMin = (float) min;
    float fMax = (float) max;
    if (Float.isNaN(fMin) || Float.isNaN(fMax)) {
      if (!isIeee754TotalOrder) {
        invalid = true;
      }
    }

    // For TYPE_DEFINED_ORDER, sorting order is undefined for -0.0 so let min = -0.0 and max = +0.0
    // to ensure that no 0.0 values are skipped. For IEEE_754_TOTAL_ORDER, -0 < +0 is well-defined.
    if (!isIeee754TotalOrder) {
      if (Float.compare(fMin, +0.0f) == 0) {
        fMin = -0.0f;
      }
      if (Float.compare(fMax, -0.0f) == 0) {
        fMax = +0.0f;
      }
    }

    minValues.add(fMin);
    maxValues.add(fMax);
  }

  @Override
  void onNanEncountered() {
    if (!isIeee754TotalOrder) {
      invalid = true;
    }
  }

  @Override
  ColumnIndexBase<Float> createColumnIndex(PrimitiveType type) {
    if (invalid) {
      return null;
    }
    FloatColumnIndex columnIndex = new FloatColumnIndex(type);
    columnIndex.minValues = minValues.toFloatArray();
    columnIndex.maxValues = maxValues.toFloatArray();
    return columnIndex;
  }

  @Override
  void clearMinMax() {
    minValues.clear();
    maxValues.clear();
  }

  @Override
  int compareMinValues(PrimitiveComparator<Binary> comparator, int index1, int index2) {
    return comparator.compare(minValues.get(index1), minValues.get(index2));
  }

  @Override
  int compareMaxValues(PrimitiveComparator<Binary> comparator, int index1, int index2) {
    return comparator.compare(maxValues.get(index1), maxValues.get(index2));
  }

  @Override
  int sizeOf(Object value) {
    return Float.BYTES;
  }

  @Override
  public long getMinMaxSize() {
    return (long) minValues.size() * Float.BYTES + (long) maxValues.size() * Float.BYTES;
  }
}
