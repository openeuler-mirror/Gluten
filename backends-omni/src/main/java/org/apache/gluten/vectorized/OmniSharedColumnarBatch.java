/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.vectorized;

import nova.hetu.omniruntime.utils.VectorBatchSerDeUtil;
import nova.hetu.omniruntime.vector.Vec;
import nova.hetu.omniruntime.vector.VecBatch;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.sql.vectorized.ColumnVector;

import java.util.List;

/** A read-only mapped batch with one Java owner and an explicit native handoff. */
public final class OmniSharedColumnarBatch extends ColumnarBatch {
  private final VecBatch owner;
  private boolean closed;

  public OmniSharedColumnarBatch(VecBatch owner, List<DataType> types) {
    super(columns(owner, types), owner.getRowCount());
    this.owner = owner;
  }

  private static ColumnVector[] columns(VecBatch owner, List<DataType> types) {
    Vec[] vectors = owner.getVectors();
    if (vectors.length != types.size()) {
      throw new IllegalArgumentException("Shared batch schema width mismatch");
    }
    ColumnVector[] columns = new ColumnVector[vectors.length];
    long taskPool = OmniColumnVector.resolveColumnVectorPoolAddress();
    for (int i = 0; i < vectors.length; ++i) {
      OmniColumnVector column =
          new OmniColumnVector(
              owner.getRowCount(), types.get(i), false, taskPool);
      column.setVec(vectors[i]);
      columns[i] = column;
    }
    // These wrappers borrow the Java owner's Vec objects. Only owner.close()
    // releases them; invoking ColumnarBatch.close() as well would double free.
    return columns;
  }

  public synchronized long takeNativeBatch() {
    if (closed) {
      throw new IllegalStateException("Shared batch was closed or already transferred");
    }
    long address = VectorBatchSerDeUtil.createNativeView(owner);
    if (address == 0) {
      throw new IllegalStateException("Native shared view creation returned null");
    }
    try {
      close();
    } catch (RuntimeException | Error failure) {
      try {
        VectorBatchSerDeUtil.freeNativeView(address);
      } catch (RuntimeException | Error cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
    return address; // Native iterator now owns the shell and independent Vector views.
  }

  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    owner.close();
    closed = true;
  }
}
