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

import org.apache.gluten.extension.ValidationResult

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

case class FilterExecTransformer(condition: Expression, child: SparkPlan)
  extends FilterExecTransformerBase(condition, child) {

  // use condition as filters directly
  // consider push down filters to scan in rule
  override protected def getRemainingCondition: Expression = condition

  override protected def withNewChildInternal(newChild: SparkPlan): FilterExecTransformer =
    copy(child = newChild)

  // The native filter rebuilds the columns of the filtered batch. When an array column has
  // complex elements (array<array<..>> and similar), the NULL elements of the inner collection
  // are not preserved and come back as the element type default value. Fall back to Spark.
  override protected def doValidateInternal(): ValidationResult = {
    if (child.output.exists(attr => isNestedArrayType(attr.dataType))) {
      return ValidationResult.failed(
        "Omni filter does not keep the NULL elements of nested array types")
    }
    super.doValidateInternal()
  }

  private def isNestedArrayType(dataType: DataType): Boolean = dataType match {
    case ArrayType(elementType, _) =>
      elementType match {
        case _: ArrayType => true
        case other => isNestedArrayType(other)
      }
    case MapType(keyType, valueType, _) =>
      isNestedArrayType(keyType) || isNestedArrayType(valueType)
    case StructType(fields) => fields.exists(field => isNestedArrayType(field.dataType))
    case _ => false
  }
}
