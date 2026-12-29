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

import java.util.Locale;
import java.util.Objects;

/**
 * Immutable per-column PFOR encoding configuration.
 * <p>
 * Whether a column is PFOR encoded at all is not part of this configuration: a column is PFOR
 * encoded when it has a {@code PforConfig} and is not when it has none.
 */
public final class PforConfig {

  /** Delta mode for PFOR vectors. */
  public enum DeltaMode {
    /** Always store raw values without delta encoding. */
    DISABLED,
    /** Choose per vector between raw values and sequential differences (packing mode 0). */
    SEQUENTIAL,
    /**
     * Choose per vector between raw values and FastLanes FL_ORDER differences (packing mode 1;
     * INT32 only).
     */
    FASTLANES;

    /**
     * Parses a delta mode name case-insensitively.
     *
     * @param value mode name ({@code disabled}, {@code sequential}, or {@code fastlanes})
     * @return the matching {@link DeltaMode}
     * @throws IllegalArgumentException if {@code value} is null or not a recognized mode
     */
    public static DeltaMode fromString(String value) {
      if (value == null) {
        throw new IllegalArgumentException("PFOR delta mode cannot be null");
      }
      try {
        return DeltaMode.valueOf(value.trim().toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Unknown PFOR delta mode: " + value, e);
      }
    }
  }

  /** Default delta mode ({@link DeltaMode#SEQUENTIAL}). */
  public static final DeltaMode DEFAULT_DELTA_MODE = DeltaMode.SEQUENTIAL;

  /** Configuration using the default PFOR settings. */
  public static final PforConfig DEFAULT = new PforConfig(DEFAULT_DELTA_MODE);

  private final DeltaMode deltaMode;

  /**
   * @param deltaMode how PFOR vectors handle differences between consecutive values
   */
  public PforConfig(DeltaMode deltaMode) {
    this.deltaMode = Objects.requireNonNull(deltaMode, "PFOR delta mode cannot be null");
  }

  public DeltaMode getDeltaMode() {
    return deltaMode;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    return deltaMode == ((PforConfig) o).deltaMode;
  }

  @Override
  public int hashCode() {
    return deltaMode.hashCode();
  }

  @Override
  public String toString() {
    return "PforConfig{deltaMode=" + deltaMode + '}';
  }
}
