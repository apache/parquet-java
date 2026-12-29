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
package org.apache.parquet.column.values.pfor;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;
import org.junit.jupiter.api.Test;

/** Tests for the PFOR planner's choice of frame, width and exceptions, with the delta mode off. */
public class PforPlannerTest {

  private static PforPlanner.VectorPlan plan(int... values) {
    return PforPlanner.chooseVectorPlanForInt(values, values.length, new int[values.length], false);
  }

  private static PforPlanner.VectorPlan plan(long... values) {
    return PforPlanner.chooseVectorPlanForLong(values, values.length, new long[values.length], false);
  }

  @Test
  public void testBitWidthForInt() {
    assertThat(PforPlanner.bitWidthForInt(0)).isEqualTo(0);
    assertThat(PforPlanner.bitWidthForInt(1)).isEqualTo(1);
    assertThat(PforPlanner.bitWidthForInt(2)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForInt(3)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForInt(4)).isEqualTo(3);
    assertThat(PforPlanner.bitWidthForInt(255)).isEqualTo(8);
    assertThat(PforPlanner.bitWidthForInt(256)).isEqualTo(9);
    assertThat(PforPlanner.bitWidthForInt(65535)).isEqualTo(16);
    assertThat(PforPlanner.bitWidthForInt(Integer.MAX_VALUE)).isEqualTo(31);
    // Unsigned: -1 == 0xFFFFFFFF -> 32 bits
    assertThat(PforPlanner.bitWidthForInt(-1)).isEqualTo(32);
  }

  @Test
  public void testBitWidthForLong() {
    assertThat(PforPlanner.bitWidthForLong(0L)).isEqualTo(0);
    assertThat(PforPlanner.bitWidthForLong(1L)).isEqualTo(1);
    assertThat(PforPlanner.bitWidthForLong(2L)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForLong(3L)).isEqualTo(2);
    assertThat(PforPlanner.bitWidthForLong(4L)).isEqualTo(3);
    assertThat(PforPlanner.bitWidthForLong(255L)).isEqualTo(8);
    assertThat(PforPlanner.bitWidthForLong(256L)).isEqualTo(9);
    assertThat(PforPlanner.bitWidthForLong(65535L)).isEqualTo(16);
    assertThat(PforPlanner.bitWidthForLong((long) Integer.MAX_VALUE)).isEqualTo(31);
    assertThat(PforPlanner.bitWidthForLong(Long.MAX_VALUE)).isEqualTo(63);
    // Unsigned: -1 == 0xFFFFFFFFFFFFFFFF -> 64 bits
    assertThat(PforPlanner.bitWidthForLong(-1L)).isEqualTo(64);
  }

  @Test
  public void singleElementPacksAtWidthZero() {
    PforPlanner.VectorPlan plan = plan(42);
    assertThat(plan.frameOfReference).isEqualTo(42);
    assertThat(plan.bitWidth).isEqualTo(0);
    assertThat(plan.numExceptions).isEqualTo(0);
  }

  @Test
  public void narrowRangePacksWithoutExceptions() {
    int[] values = new int[256];
    for (int i = 0; i < 256; i++) {
      values[i] = 1000 + i;
    }
    PforPlanner.VectorPlan plan = plan(values);
    assertThat(plan.frameOfReference).isEqualTo(1000);
    assertThat(plan.bitWidth).isEqualTo(8);
    assertThat(plan.numExceptions).isEqualTo(0);
  }

  // At width 8 the vector costs 1024 * 8 + 48 bits; packing the outlier needs 17 bits per value.
  @Test
  public void oneHighOutlierBecomesAnException() {
    int[] values = new int[1024];
    for (int i = 0; i < 1023; i++) {
      values[i] = i % 256;
    }
    values[1023] = 100000;
    PforPlanner.VectorPlan plan = plan(values);
    assertThat(plan.bitWidth).isEqualTo(8);
    assertThat(plan.numExceptions).isEqualTo(1);
  }

  @Test
  public void frameIsSubtractedBeforeTheWidthIsChosen() {
    int[] values = new int[100];
    for (int i = 0; i < 100; i++) {
      values[i] = Integer.MAX_VALUE - i;
    }
    PforPlanner.VectorPlan plan = plan(values);
    assertThat(plan.frameOfReference).isEqualTo(Integer.MAX_VALUE - 99);
    assertThat(plan.bitWidth).isEqualTo(7);
    assertThat(plan.numExceptions).isEqualTo(0);
  }

  // Half the values above 1000: packing them all at 11 bits beats storing 50 exceptions.
  @Test
  public void manyOutliersWidenTheWidthInstead() {
    int[] values = new int[100];
    for (int i = 0; i < 50; i++) {
      values[i] = i;
    }
    for (int i = 50; i < 100; i++) {
      values[i] = 1000 + i;
    }
    assertThat(plan(values).numExceptions).isEqualTo(0);
  }

  @Test
  public void widthNeverExceedsTheValueWidth() {
    assertThat(plan(0, -1).bitWidth).isLessThanOrEqualTo(32);
    assertThat(plan(Integer.MIN_VALUE, Integer.MAX_VALUE).bitWidth).isLessThanOrEqualTo(32);
    assertThat(plan(0L, -1L).bitWidth).isLessThanOrEqualTo(64);
    assertThat(plan(Long.MIN_VALUE, Long.MAX_VALUE).bitWidth).isLessThanOrEqualTo(64);
  }

  @Test
  public void longNarrowRangePacksWithoutExceptions() {
    long[] values = new long[256];
    for (int i = 0; i < 256; i++) {
      values[i] = 1_700_000_000_000L + i;
    }
    PforPlanner.VectorPlan plan = plan(values);
    assertThat(plan.frameOfReference).isEqualTo(1_700_000_000_000L);
    assertThat(plan.bitWidth).isEqualTo(8);
    assertThat(plan.numExceptions).isEqualTo(0);
  }

  @Test
  public void longHighOutlierBecomesAnException() {
    long[] values = new long[1024];
    for (int i = 0; i < 1023; i++) {
      values[i] = i % 256;
    }
    values[1023] = 10_000_000_000L;
    PforPlanner.VectorPlan plan = plan(values);
    assertThat(plan.bitWidth).isEqualTo(8);
    assertThat(plan.numExceptions).isEqualTo(1);
  }

  // A writer in packing mode 1 passes the 31 lane bases of an FL_ORDER vector as extra delta bits,
  // so the delta mode has to save more than they cost.
  @Test
  public void plannerChargesTheLaneBases() {
    int[] values = new int[1024];
    Random random = new Random(41);
    for (int i = 1; i < values.length; i++) {
      values[i] = values[i - 1] + random.nextInt(16) - 8;
    }
    int[] scratch = new int[values.length];
    PforPlanner.VectorPlan raw = PforPlanner.chooseVectorPlanForInt(values, values.length, scratch, false);
    PforPlanner.VectorPlan delta =
        PforPlanner.chooseVectorPlanForInt(values, values.length, scratch, true, true, 0);
    long saving = raw.costBits - delta.costBits;
    assertThat(saving).isPositive();

    long laneBaseBits = (long) PforFastLanes.STORED_LANE_BASES * Integer.SIZE;
    assertThat(PforPlanner.chooseVectorPlanForInt(values, values.length, scratch, true, true, laneBaseBits)
            .costBits)
        .isEqualTo(delta.costBits + laneBaseBits);
    assertThat(PforPlanner.chooseVectorPlanForInt(values, values.length, scratch, true, false, saving / 2).delta)
        .isTrue();
    assertThat(PforPlanner.chooseVectorPlanForInt(values, values.length, scratch, true, false, saving).delta)
        .isFalse();
  }
}
