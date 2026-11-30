/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.gluten.substrait.expression;

import io.substrait.proto.AggregateFunction;
import io.substrait.proto.Expression;
import io.substrait.proto.FunctionArgument;

import org.apache.gluten.substrait.type.TypeNode;

import java.util.List;

/**
 * Serializes the metadata for an exact percentile measure with a Spark BINARY intermediate buffer.
 *
 * @since 2026-11-27
 */
public final class OmniPercentileFunctionNode extends AggregateFunctionNode {
    private final TypeNode valueType;
    private final double[] percentages;
    private final boolean shouldReturnArray;
    private final boolean isReversed;

    public OmniPercentileFunctionNode(Long functionId, List<ExpressionNode> inputs, String phase,
            TypeNode output, TypeNode valueType, double[] percentages,
            boolean shouldReturnArray, boolean isReversed) {
        super(functionId, inputs, phase, output);
        this.valueType = valueType;
        this.percentages = percentages.clone();
        this.shouldReturnArray = shouldReturnArray;
        this.isReversed = isReversed;
    }

    @Override
    public AggregateFunction toProtobuf() {
        Expression.Literal.Builder percentile = Expression.Literal.newBuilder();
        if (shouldReturnArray) {
            Expression.Literal.List.Builder values = Expression.Literal.List.newBuilder();
            for (double p : percentages) {
                values.addValues(Expression.Literal.newBuilder().setFp64(p));
            }
            percentile.setList(values);
        } else {
            percentile.setFp64(percentages[0]);
        }
        return super.toProtobuf().toBuilder()
                .addArguments(FunctionArgument.newBuilder().setType(valueType.toProtobuf()))
                .addArguments(FunctionArgument.newBuilder().setValue(
                        Expression.newBuilder().setLiteral(percentile)))
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder().setLiteral(
                        Expression.Literal.newBuilder().setBoolean(isReversed))))
                .build();
    }
}
