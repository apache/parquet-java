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

import it.unimi.dsi.fastutil.doubles.DoubleArrayList;
import it.unimi.dsi.fastutil.doubles.DoubleList;
import java.nio.ByteBuffer;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.PrimitiveComparator;
import org.apache.parquet.schema.PrimitiveType;

class DoubleColumnIndexBuilder extends ColumnIndexBuilder {
  private static class DoubleColumnIndex extends ColumnIndexBase<Double> {
    private double[] minValues;
    private double[] maxValues;
    private final boolean isIeee754TotalOrder;

    private DoubleColumnIndex(PrimitiveType type) {
      super(type);
      isIeee754TotalOrder = type.columnOrder().equals(ColumnOrder.ieee754TotalOrder());
    }

    @Override
    boolean mayHaveNaNPollutedMinMax() {
      return !isIeee754TotalOrder;
    }

    @Override
    boolean isNaNLiteral(Object value) {
      return Double.isNaN((double) value);
    }

    @Override
    boolean isMinNaN(int arrayIndex) {
      return Double.isNaN(minValues[arrayIndex]);
    }

    @Override
    boolean isMaxNaN(int arrayIndex) {
      return Double.isNaN(maxValues[arrayIndex]);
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
    private double minForFiltering(int arrayIndex) {
      double value = minValues[arrayIndex];
      return !isIeee754TotalOrder && value == 0.0 ? -0.0 : value;
    }

    private double maxForFiltering(int arrayIndex) {
      double value = maxValues[arrayIndex];
      return !isIeee754TotalOrder && value == 0.0 ? +0.0 : value;
    }

    @Override
    @SuppressWarnings("unchecked")
    <T extends Comparable<T>> Statistics<T> createStats(int arrayIndex) {
      return (Statistics<T>)
          new Statistics<>(minForFiltering(arrayIndex), maxForFiltering(arrayIndex), comparator);
    }

    @Override
    ValueComparator createValueComparator(Object value) {
      final double v = (double) value;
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

  private final DoubleList minValues = new DoubleArrayList();
  private final DoubleList maxValues = new DoubleArrayList();
  private boolean invalid;
  private final boolean isIeee754TotalOrder;

  DoubleColumnIndexBuilder(PrimitiveType type) {
    this.isIeee754TotalOrder = type.columnOrder().equals(ColumnOrder.ieee754TotalOrder());
  }

  private static double convert(ByteBuffer buffer) {
    return buffer.order(LITTLE_ENDIAN).getDouble(0);
  }

  private static ByteBuffer convert(double value) {
    return ByteBuffer.allocate(Double.BYTES).order(LITTLE_ENDIAN).putDouble(0, value);
  }

  @Override
  void addMinMaxFromBytes(ByteBuffer min, ByteBuffer max) {
    minValues.add(convert(min));
    maxValues.add(convert(max));
  }

  @Override
  void addMinMax(Object min, Object max) {
    double dMin = (double) min;
    double dMax = (double) max;
    if (Double.isNaN(dMin) || Double.isNaN(dMax)) {
      if (!isIeee754TotalOrder) {
        invalid = true;
      }
    }

    // For TYPE_DEFINED_ORDER, sorting order is undefined for -0.0 so let min = -0.0 and max = +0.0
    // to ensure that no 0.0 values are skipped. For IEEE_754_TOTAL_ORDER, -0 < +0 is well-defined.
    if (!isIeee754TotalOrder) {
      if (Double.compare(dMin, +0.0) == 0) {
        dMin = -0.0;
      }
      if (Double.compare(dMax, -0.0) == 0) {
        dMax = +0.0;
      }
    }

    minValues.add(dMin);
    maxValues.add(dMax);
  }

  @Override
  void onNanEncountered() {
    if (!isIeee754TotalOrder) {
      invalid = true;
    }
  }

  @Override
  ColumnIndexBase<Double> createColumnIndex(PrimitiveType type) {
    if (invalid) {
      return null;
    }
    DoubleColumnIndex columnIndex = new DoubleColumnIndex(type);
    columnIndex.minValues = minValues.toDoubleArray();
    columnIndex.maxValues = maxValues.toDoubleArray();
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
    return Double.BYTES;
  }

  @Override
  public long getMinMaxSize() {
    return (long) minValues.size() * Double.BYTES + (long) maxValues.size() * Double.BYTES;
  }
}
