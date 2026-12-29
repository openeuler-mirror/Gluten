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
package org.apache.gluten.execution

import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, Expression}

/** Position-bound expressions distinguish joins over different probe columns of the same type. */
private[execution] object OmniSharedBroadcastKey {
  def signature(keys: scala.collection.Seq[Expression], output: Seq[Attribute]): String =
    keys.map { key =>
      val bound = BindReferences.bindReference(key, output).canonicalized
      val value = s"${bound.toString}:${key.dataType.json}:${key.nullable}"
      s"${value.length}:$value"
    }.mkString("|")
}
