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
package org.apache.gluten.expression

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSeq, Expression, GetStructField}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StructType}

private[gluten] object OmniStructFieldBinding {
  def resolveOrdinal(structField: GetStructField, input: AttributeSeq): Int = {
    var root: Expression = structField
    var path = List.empty[GetStructField]
    while (root.isInstanceOf[GetStructField]) {
      val field = root.asInstanceOf[GetStructField]
      path = field :: path
      root = field.child
    }

    root match {
      case attribute: AttributeReference =>
        // Spark binds attributes by exprId. Names can differ after alias/union rewrites,
        // and equal names can refer to different columns (for example, in a self join).
        val parentOrdinal = input.indexOf(attribute.exprId)
        if (parentOrdinal < 0) {
          throw new IllegalStateException(
            s"Couldn't find parent $attribute for $structField in " +
              input.attrs.mkString("[", ",", "]"))
        }
        var dataType: DataType = input.attrs(parentOrdinal).dataType
        var ordinal = -1
        val resolver = SQLConf.get.resolver
        path.foreach {
          field =>
            val fieldName = field.childSchema.fields(field.ordinal).name
            dataType match {
              case actual: StructType =>
                if (actual == field.childSchema) {
                  // Keep the resolved position, including when a struct has duplicate field names.
                  ordinal = field.ordinal
                } else {
                  // Schema pruning can change the field position at every nesting level.
                  val matches =
                    actual.fields.indices.filter(i => resolver(actual(i).name, fieldName))
                  if (matches.size != 1) {
                    throw new IllegalStateException(
                      s"Expected one field '$fieldName' for $structField in " +
                        s"${actual.catalogString}, found ${matches.size}")
                  }
                  ordinal = matches.head
                }
                dataType = actual(ordinal).dataType
              case other =>
                throw new IllegalStateException(
                  s"Cannot bind field '$fieldName' for $structField in ${other.catalogString}")
            }
        }
        ordinal
      // Preserve the existing binding for fields of array/map elements and computed structs.
      case _ => structField.ordinal
    }
  }
}
