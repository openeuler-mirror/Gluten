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

import org.apache.spark.sql.vectorized.ColumnarBatch;

import java.util.Iterator;

public class OmniColumnarBatchInIterator extends ColumnarBatchInIterator{
  private final Iterator<ColumnarBatch> delegated;

  public OmniColumnarBatchInIterator(String backendName, Iterator<ColumnarBatch> delegated) {
    super(backendName, delegated);
    this.delegated = delegated;
  }

  @Override
  // For being called by native code.
  public boolean hasNext() {
    return delegated.hasNext();
  }

  @Override
  // For being called by native code.
  public long next() {
    // Get ColumnarBatch and transfer to VecBatch, then pass to native.
    final ColumnarBatch next = delegated.next();
    if (next instanceof OmniSharedColumnarBatch) {
      final long address = ((OmniSharedColumnarBatch) next).takeNativeBatch();
      try {
        if (org.apache.gluten.backendsapi.omni.StringViewAudit$.MODULE$.enabled()) {
          org.apache.gluten.backendsapi.omni.StringViewAudit$.MODULE$.checkBatch(
              address, "jni/input/" + System.identityHashCode(this));
        }
        return address; // ownership transfers to native
      } catch (RuntimeException | Error error) {
        try {
          nova.hetu.omniruntime.utils.VectorBatchSerDeUtil.freeNativeView(address);
        } catch (RuntimeException | Error cleanup) {
          error.addSuppressed(cleanup);
        }
        throw error;
      }
    }
    final nova.hetu.omniruntime.vector.VecBatch batch =
        VectorTransferUtils.nativeColumnarBatch2VecBatch(next);
    try {
      if (org.apache.gluten.backendsapi.omni.StringViewAudit$.MODULE$.enabled()) {
        org.apache.gluten.backendsapi.omni.StringViewAudit$.MODULE$.checkBatch(
            batch.getNativeVectorBatch(), "jni/input/" + System.identityHashCode(this));
      }
      return batch.getNativeVectorBatch(); // ownership transfers to native
    } catch (RuntimeException error) {
      batch.close(); // detach the temporary container; input still owns its Vecs
      next.close();
      throw error;
    }
  }
}
