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

import nova.hetu.omniruntime.utils.OmniRuntimeException;
import nova.hetu.omniruntime.vector.*;

import org.apache.gluten.backendsapi.BackendsApiManager;
import org.apache.gluten.expression.OmniExpressionAdaptor;
import org.apache.gluten.memory.OmniNativeMemoryManager$;
import org.apache.gluten.substrait.type.DecimalTypeNode;
import org.apache.gluten.substrait.type.ListNode;
import org.apache.gluten.substrait.type.MapNode;
import org.apache.gluten.substrait.type.StructNode;
import org.apache.gluten.substrait.type.TypeNode;
import org.apache.spark.sql.execution.vectorized.WritableColumnVector;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.ByteType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.NullType;
import org.apache.spark.sql.types.ShortType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampType;
import org.apache.spark.task.TaskResources;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** OmniColumnVector */
public class OmniColumnVector extends WritableColumnVector {
    private static final boolean BIG_ENDIAN_PLATFORM =
            ByteOrder.nativeOrder().equals(ByteOrder.BIG_ENDIAN);

    private static String resolveDuplicateFieldName(String fieldName, Set<String> usedFieldNames) {
        if (!usedFieldNames.contains(fieldName)) {
            usedFieldNames.add(fieldName);
            return fieldName;
        }
        int suffix = 1;
        String newFieldName;
        do {
            newFieldName = fieldName + "_" + suffix;
            suffix++;
        } while (usedFieldNames.contains(newFieldName));
        usedFieldNames.add(newFieldName);
        return newFieldName;
    }

    /**
     * Allocates columns to store elements of each field of the schema on heap. Capacity is the
     * initial capacity of the vector and it will grow as necessary. Capacity is in number of
     * elements, not number of bytes.
     */
    public static OmniColumnVector[] allocateColumns(
            int capacity, StructType schema, boolean initVec) {
        return allocateColumns(capacity, schema.fields(), initVec);
    }

    /**
     * Allocates columns to store elements of each field on heap. Capacity is the initial capacity of
     * the vector and it will grow as necessary. Capacity is in number of elements, not number of
     * bytes.
     */
    public static OmniColumnVector[] allocateColumns(
            int capacity, StructField[] fields, boolean initVec) {
        OmniColumnVector[] vectors = new OmniColumnVector[fields.length];
        long taskPoolAddress = resolveColumnVectorPoolAddress();
        try {
            for (int i = 0; i < fields.length; i++) {
                vectors[i] =
                        new OmniColumnVector(capacity, fields[i].dataType(), initVec, taskPoolAddress);
            }
            return vectors;
        } catch (Exception e) {
            if (initVec) {
                for (int i = 0; i < fields.length; i++) {
                    OmniColumnVector vec = vectors[i];
                    if (vec != null) {
                        vec.close();
                    }
                }
            }
            throw new RuntimeException("allocate columns failed. errmsg:" + e.getMessage());
        }
    }

    public static OmniColumnVector[] allocateColumns(int capacity, TypeNode[] typeNode, boolean initVec) {
        OmniColumnVector[] vectors = new OmniColumnVector[typeNode.length];
        long taskPoolAddress = resolveColumnVectorPoolAddress();
        try {
            for (int i = 0; i < typeNode.length; i++) {
                vectors[i] =
                        new OmniColumnVector(capacity, populateVec(typeNode[i]), initVec, taskPoolAddress);
            }
            return vectors;
        } catch (Exception e) {
            if (initVec) {
                for (int i = 0; i < typeNode.length; i++) {
                    OmniColumnVector vec = vectors[i];
                    if (vec != null) {
                        vec.close();
                    }
                }
            }
            throw new RuntimeException("allocate columns failed. errmsg:" + e.getMessage());
        }
    }

    public static DataType populateVec(TypeNode typeNode) {
        String simpleName = typeNode.getClass().getSimpleName();
        switch (simpleName) {
            case "NothingNode":
            case "BooleanTypeNode":
                return DataTypes.BooleanType;
            case "I16TypeNode":
                return DataTypes.ShortType;
            case "I8TypeNode":
                return DataTypes.ByteType;
            case "I32TypeNode":
                return DataTypes.IntegerType;
            case "DateTypeNode":
                return DataTypes.DateType;
            case "I64TypeNode":
                return DataTypes.LongType;
            case "VarCharTypeNode":
            case "StringTypeNode":
            case "OmniStringViewTypeNode":
            case "FixedCharTypeNode":
                return DataTypes.StringType;
            case "BinaryTypeNode":
                return DataTypes.BinaryType;
            case "DecimalTypeNode":
                DecimalTypeNode decimalTypeNode = (DecimalTypeNode) typeNode;
                return new DecimalType(decimalTypeNode.precision, decimalTypeNode.scale);
            case "FP64TypeNode":
                return DataTypes.DoubleType;
            case "FP32TypeNode":
                return DataTypes.FloatType;
            case "TimestampTypeNode":
                return DataTypes.TimestampType;
            case "ListNode":
                ListNode listNode = (ListNode) typeNode;
                return DataTypes.createArrayType(populateVec(listNode.getNestedType()));
            case "MapNode":
                MapNode mapNode = (MapNode) typeNode;
                return new MapType(populateVec(mapNode.getKeyType()), populateVec(mapNode.getValueType()), true);
            case "StructNode":
                StructNode structNode = (StructNode) typeNode;
                List<TypeNode> fieldTypeNodes = structNode.getFieldTypes();
                List<DataType> fieldDataTypes = new ArrayList<>();
                for (TypeNode fieldTypeNode : fieldTypeNodes) {
                    fieldDataTypes.add(populateVec(fieldTypeNode));
                }
                List<StructField> structFields = new ArrayList<>();
                Set<String> usedFieldNames = new HashSet<>();
                boolean isNullable = structNode.getNullable() != null ? structNode.getNullable() : true;
                for (int i = 0; i < fieldDataTypes.size(); i++) {
                    String fieldName;
                    if (structNode.getNames() != null && i < structNode.getNames().size()) {
                        fieldName = resolveDuplicateFieldName(structNode.getNames().get(i), usedFieldNames);
                    } else {
                        fieldName = "field_" + i;
                    }

                    StructField structField = DataTypes.createStructField(
                        fieldName,
                        fieldDataTypes.get(i),
                        isNullable
                    );
                    structFields.add(structField);
                }
                return DataTypes.createStructType(structFields);
            default:
                throw new RuntimeException("Not supported partition type: " + simpleName);
        }
    }

    // The data stored in these arrays need to maintain binary compatible. We can
    // directly pass this buffer to external components.
    // This is faster than a boolean array and we optimize this over memory
    // footprint.
    // Array for each type. Only 1 is populated for any type.
    private BooleanVec booleanDataVec;
    private ByteVec byteDataVec;
    private ShortVec shortDataVec;
    private IntVec intDataVec;
    private LongVec longDataVec;
    private DoubleVec doubleDataVec;
    private FloatVec floatDataVec;
    private Decimal128Vec decimal128DataVec;
    private VarcharVec charsTypeDataVec;
    private StringViewVec stringViewDataVec;
    private DictionaryVec dictionaryData;
    private ArrayVec arrayDataVec;
    private MapVec mapDataVec;
    private StructVec structVec;

    private ConstVec constVec;

    // init vec
    private boolean initVec;
    private int[] offsets;

    // Construction-time task pool. Only standalone/task-free vectors use a null pool.
    private long taskPoolAddress;

    /**
     * Creates a vector that is charged to the memory pool of the current task.
     *
     * @param capacity number of rows the vector can hold
     * @param type Spark data type of the column
     * @param isInitVec whether the native vector is allocated right away
     */
    public OmniColumnVector(int capacity, DataType type, boolean isInitVec) {
        this(capacity, type, isInitVec, resolveColumnVectorPoolAddress());
    }

    // Batch transfers share the already resolved task pool across all column wrappers.
    OmniColumnVector(int capacity, DataType type, boolean isInitVec, long taskPoolAddress) {
        super(capacity, type);
        this.initVec = isInitVec;
        bindConstructionTaskPoolAddress(taskPoolAddress);
        if (this.initVec) {
            reserveInternal(capacity);
        }
        reset();
    }

    /**
     * Resolves the memory pool that a vector created on this thread is charged to.
     *
     * @return address of the current task's Omni memory pool, 0 outside a Spark task
     */
    public static long resolveColumnVectorPoolAddress() {
        return resolveColumnVectorPoolAddress(
                TaskResources.inSparkTask(),
                () -> OmniNativeMemoryManager$.MODULE$
                        .contextInstance(BackendsApiManager.getBackendName())
                        .getPoolAddress());
    }

    /**
     * Resolves the pool address from the task state and a pool supplier.
     *
     * @param isInSparkTask whether the calling thread runs a Spark task
     * @param resolvePool supplies the pool address of the running task
     * @return the pool address, 0 outside a Spark task
     */
    static long resolveColumnVectorPoolAddress(boolean isInSparkTask, java.util.function.LongSupplier resolvePool) {
        if (!isInSparkTask) {
            return 0L;
        }
        final long pool = resolvePool.getAsLong();
        if (pool == 0L) {
            throw new IllegalStateException("Active Spark task has no Omni memory pool");
        }
        return pool;
    }

    private void bindConstructionTaskPoolAddress(long taskPoolAddress) {
        this.taskPoolAddress = taskPoolAddress;
        // Spark constructs child wrappers in super(), before the parent pool is assigned.
        // Those wrappers do not allocate yet; bind their pool before reserveInternal can run.
        if (childColumns != null) {
            for (int i = 0; i < childColumns.length; i++) {
                getOmniChild(i).bindConstructionTaskPoolAddress(taskPoolAddress);
            }
        }
    }

    private Vec getStringDataVec() {
        if (stringViewDataVec != null) {
            return stringViewDataVec;
        }
        return charsTypeDataVec;
    }

    private byte[] getStringBytes(int rowId) {
        if (stringViewDataVec != null) {
            return stringViewDataVec.get(rowId);
        }
        return charsTypeDataVec.get(rowId);
    }

    /**
     * get vec
     *
     * @return Vec
     */
    public Vec getVec() {
        if (constVec != null) {
            return constVec;
        }
        if (dictionaryData != null) {
            return dictionaryData;
        }

        if (type instanceof LongType || type instanceof TimestampType) {
            return longDataVec;
        } else if (type instanceof BooleanType || type instanceof NullType) {
            return booleanDataVec;
        } else if (type instanceof ShortType) {
            return shortDataVec;
        } else if (type instanceof IntegerType) {
            return intDataVec;
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                return longDataVec;
            } else {
                return decimal128DataVec;
            }
        } else if (type instanceof DoubleType) {
            return doubleDataVec;
        } else if (type instanceof FloatType) {
            return floatDataVec;
        } else if (type instanceof StringType) {
            return getStringDataVec();
        } else if (type instanceof BinaryType) {
            return charsTypeDataVec;
        } else if (type instanceof DateType) {
            return intDataVec;
        } else if (type instanceof ByteType) {
            return byteDataVec;
        } else if (type instanceof ArrayType) {
            return arrayDataVec;
        } else if (type instanceof MapType) {
            return mapDataVec;
        } else if (type instanceof StructType) {
            return structVec;
        } else {
            return null;
        }
    }

    /**
     * set Vec
     *
     * @param vec Vec
     */
    public void setVec(Vec vec) {
        if (vec instanceof ConstVec) {
            this.constVec = (ConstVec) vec;
            return;
        }
        if (vec instanceof DictionaryVec) {
            dictionaryData = (DictionaryVec) vec;
            return;
        }
        if (type instanceof ArrayType || type instanceof MapType || type instanceof StructType) {
            setComplexVec(vec);
            return;
        }
        setScalarVec(vec);
    }

    private void setScalarVec(Vec vec) {
        if (type instanceof LongType || type instanceof TimestampType) {
            this.longDataVec = requireVectorType(vec, LongVec.class, "LongType");
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                this.longDataVec = requireVectorType(vec, LongVec.class, "DecimalType");
            } else {
                this.decimal128DataVec = requireVectorType(vec, Decimal128Vec.class, "DecimalType");
            }
        } else if (type instanceof BooleanType || type instanceof NullType) {
            this.booleanDataVec = requireVectorType(vec, BooleanVec.class, "BooleanType");
        } else if (type instanceof ShortType) {
            this.shortDataVec = requireVectorType(vec, ShortVec.class, "ShortType");
        } else if (type instanceof IntegerType) {
            this.intDataVec = requireVectorType(vec, IntVec.class, "IntegerType");
        } else if (type instanceof DoubleType) {
            this.doubleDataVec = requireVectorType(vec, DoubleVec.class, "DoubleType");
        } else if (type instanceof FloatType) {
            this.floatDataVec = requireVectorType(vec, FloatVec.class, "FloatType");
        } else if (type instanceof StringType) {
            if (vec instanceof StringViewVec) {
                this.stringViewDataVec = (StringViewVec) vec;
            } else {
                this.charsTypeDataVec = requireVectorType(vec, VarcharVec.class, "StringType");
            }
        } else if (type instanceof BinaryType) {
            this.charsTypeDataVec = requireVectorType(vec, VarcharVec.class, "BinaryType");
        } else if (type instanceof DateType) {
            this.intDataVec = requireVectorType(vec, IntVec.class, "DateType");
        } else if (type instanceof ByteType) {
            this.byteDataVec = requireVectorType(vec, ByteVec.class, "ByteType");
        } else {
            return;
        }
    }

    private <T extends Vec> T requireVectorType(Vec vec, Class<T> expectedType, String typeName) {
        if (expectedType.isInstance(vec)) {
            return expectedType.cast(vec);
        }
        throw new IllegalArgumentException(
                "Expected " + expectedType.getSimpleName() + " for " + typeName + ", got "
                        + vec.getClass().getName());
    }

    private OmniColumnVector getOmniChild(int index) {
        WritableColumnVector child = getChild(index);
        if (child instanceof OmniColumnVector) {
            return (OmniColumnVector) child;
        }
        throw new IllegalStateException(
                "Expected OmniColumnVector child, got " + child.getClass().getName());
    }

    private void setComplexVec(Vec vec) {
        if (type instanceof ArrayType) {
            this.arrayDataVec = requireVectorType(vec, ArrayVec.class, "ArrayType");
            getOmniChild(0).setVec(arrayDataVec.getElementVec());
        } else if (type instanceof MapType) {
            this.mapDataVec = requireVectorType(vec, MapVec.class, "MapType");
            getOmniChild(0).setVec(mapDataVec.getKeyVec());
            getOmniChild(1).setVec(mapDataVec.getValueVec());
        } else if (type instanceof StructType) {
            this.structVec = requireVectorType(vec, StructVec.class, "StructType");
            for (int i = 0; i < ((StructType) type).fields().length; i++) {
                getOmniChild(i).setVec(structVec.getChild(i));
            }
        } else {
            return;
        }
    }

    @Override
    public void close() {
        childColumns = null;
        super.close();
        if (constVec != null) {
            constVec.close();
            constVec = null;
        }
        if (booleanDataVec != null) {
            booleanDataVec.close();
            booleanDataVec = null;
        }
        if (byteDataVec != null) {
            byteDataVec.close();
            byteDataVec = null;
        }
        if (shortDataVec != null) {
            shortDataVec.close();
            shortDataVec = null;
        }
        if (intDataVec != null) {
            intDataVec.close();
            intDataVec = null;
        }
        if (longDataVec != null) {
            longDataVec.close();
            longDataVec = null;
        }
        if (doubleDataVec != null) {
            doubleDataVec.close();
            doubleDataVec = null;
        }
        if (floatDataVec != null) {
            floatDataVec.close();
            floatDataVec = null;
        }
        if (decimal128DataVec != null) {
            decimal128DataVec.close();
            decimal128DataVec = null;
        }
        if (charsTypeDataVec != null) {
            charsTypeDataVec.close();
            charsTypeDataVec = null;
        }
        if (stringViewDataVec != null) {
            stringViewDataVec.close();
            stringViewDataVec = null;
        }
        if (dictionaryData != null) {
            dictionaryData.close();
            dictionaryData = null;
        }
        if (arrayDataVec != null) {
            arrayDataVec.close();
            arrayDataVec = null;
        }
        if (mapDataVec != null) {
            mapDataVec.close();
            mapDataVec = null;
        }
        if (structVec != null) {
            structVec.close();
            structVec = null;
        }
    }

    //
    // APIs dealing with nulls
    //

    @Override
    public boolean hasNull() {
        if (constVec != null) {
            return constVec.hasNull();
        }
        if (dictionaryData != null) {
            return dictionaryData.hasNull();
        }
        if (type instanceof BooleanType || type instanceof NullType) {
            return booleanDataVec.hasNull();
        } else if (type instanceof ByteType) {
            return byteDataVec.hasNull();
        } else if (type instanceof ShortType) {
            return shortDataVec.hasNull();
        } else if (type instanceof IntegerType) {
            return intDataVec.hasNull();
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                return longDataVec.hasNull();
            } else {
                return decimal128DataVec.hasNull();
            }
        } else if (type instanceof LongType
                || DecimalType.is64BitDecimalType(type)
                || type instanceof TimestampType) {
            return longDataVec.hasNull();
        } else if (type instanceof FloatType) {
            return floatDataVec.hasNull();
        } else if (type instanceof DoubleType) {
            return doubleDataVec.hasNull();
        } else if (type instanceof StringType) {
            return getStringDataVec().hasNull();
        } else if (type instanceof BinaryType) {
            return charsTypeDataVec.hasNull();
        } else if (type instanceof DateType) {
            return intDataVec.hasNull();
        } else if (type instanceof ArrayType) {
            return arrayDataVec.hasNull();
        } else if (type instanceof MapType) {
            return mapDataVec.hasNull();
        } else if (type instanceof StructType) {
            return structVec.hasNull();
        }
        throw new UnsupportedOperationException("hasNull is not supported for type:" + type);
    }

    @Override
    public int numNulls() {
        throw new UnsupportedOperationException("numNulls is not supported");
    }

    @Override
    public void putNotNull(int rowId) {}

    @Override
    public void putNull(int rowId) {
        if (dictionaryData != null) {
            dictionaryData.setNull(rowId);
            return;
        }
        if (type instanceof BooleanType || type instanceof NullType) {
            booleanDataVec.setNull(rowId);
        } else if (type instanceof ByteType) {
            byteDataVec.setNull(rowId);
        } else if (type instanceof ShortType) {
            shortDataVec.setNull(rowId);
        } else if (type instanceof IntegerType) {
            intDataVec.setNull(rowId);
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                longDataVec.setNull(rowId);
            } else {
                decimal128DataVec.setNull(rowId);
            }
        } else if (type instanceof LongType
                || DecimalType.is64BitDecimalType(type)
                || type instanceof TimestampType) {
            longDataVec.setNull(rowId);
        } else if (type instanceof FloatType) {
            floatDataVec.setNull(rowId);
        } else if (type instanceof DoubleType) {
            doubleDataVec.setNull(rowId);
        } else if (type instanceof StringType) {
            getStringDataVec().setNull(rowId);
        } else if (type instanceof BinaryType) {
            charsTypeDataVec.setNull(rowId);
        } else if (type instanceof DateType) {
            intDataVec.setNull(rowId);
        } else if (type instanceof ArrayType) {
            arrayDataVec.setNull(rowId);
        } else if (type instanceof MapType) {
            mapDataVec.setNull(rowId);
        } else if (type instanceof StructType) {
            structVec.setNull(rowId);
        }
    }

    @Override
    public void putNulls(int rowId, int count) {
        byte[] nullValue = new byte[count];
        Arrays.fill(nullValue, (byte) 1);
        if (dictionaryData != null) {
            dictionaryData.setNulls(rowId, nullValue, 0, count);
            return;
        }
        if (type instanceof BooleanType || type instanceof NullType) {
            booleanDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ByteType) {
            byteDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ShortType) {
            shortDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof IntegerType) {
            intDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                longDataVec.setNulls(rowId, nullValue, 0, count);
            } else {
                decimal128DataVec.setNulls(rowId, nullValue, 0, count);
            }
        } else if (type instanceof LongType
                || DecimalType.is64BitDecimalType(type)
                || type instanceof TimestampType) {
            longDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof FloatType) {
            floatDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof DoubleType) {
            doubleDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof StringType) {
            getStringDataVec().setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof BinaryType) {
            charsTypeDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof DateType) {
            intDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ArrayType) {
            arrayDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof MapType) {
            mapDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof StructType) {
            structVec.setNulls(rowId, nullValue, 0, count);
        }
    }

    public void putNulls(int rowId, byte[] nullValue, int count) {
        if (dictionaryData != null) {
            dictionaryData.setNulls(rowId, nullValue, 0, count);
            return;
        }
        if (type instanceof BooleanType || type instanceof NullType) {
            booleanDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ByteType) {
            charsTypeDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ShortType) {
            shortDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof IntegerType) {
            intDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                longDataVec.setNulls(rowId, nullValue, 0, count);
            } else {
                decimal128DataVec.setNulls(rowId, nullValue, 0, count);
            }
        } else if (type instanceof LongType || DecimalType.is64BitDecimalType(type) || type instanceof TimestampType) {
            longDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof FloatType) {
            return;
        } else if (type instanceof DoubleType) {
            doubleDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof StringType) {
            getStringDataVec().setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof BinaryType) {
            charsTypeDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof DateType) {
            intDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof ArrayType) {
            arrayDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof MapType) {
            mapDataVec.setNulls(rowId, nullValue, 0, count);
        } else if (type instanceof StructType) {
            structVec.setNulls(rowId, nullValue, 0, count);
        }
    }

    @Override
    public void putNotNulls(int rowId, int count) {}

    @Override
    public boolean isNullAt(int rowId) {
        if (constVec != null) {
            return constVec.isNull(rowId);
        }
        if (dictionaryData != null) {
            return dictionaryData.isNull(rowId);
        }
        if (type instanceof BooleanType || type instanceof NullType) {
            return booleanDataVec.isNull(rowId);
        } else if (type instanceof ByteType) {
            return byteDataVec.isNull(rowId);
        } else if (type instanceof ShortType) {
            return shortDataVec.isNull(rowId);
        } else if (type instanceof IntegerType) {
            return intDataVec.isNull(rowId);
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                return longDataVec.isNull(rowId);
            } else {
                return decimal128DataVec.isNull(rowId);
            }
        } else if (type instanceof LongType || DecimalType.is64BitDecimalType(type)
                || type instanceof TimestampType) {
            return longDataVec.isNull(rowId);
        } else if (type instanceof FloatType) {
            return floatDataVec.isNull(rowId);
        } else if (type instanceof DoubleType) {
            return doubleDataVec.isNull(rowId);
        } else if (type instanceof StringType) {
            return getStringDataVec().isNull(rowId);
        } else if (type instanceof BinaryType) {
            return charsTypeDataVec.isNull(rowId);
        } else if (type instanceof DateType) {
            return intDataVec.isNull(rowId);
        } else if (type instanceof ArrayType) {
            return arrayDataVec.isNull(rowId);
        } else if (type instanceof MapType) {
            return mapDataVec.isNull(rowId);
        } else if (type instanceof StructType) {
            return structVec.isNull(rowId);
        } else {
            throw new UnsupportedOperationException("isNullAt is not supported for type:" + type);
        }
    }

    //
    // APIs dealing with Booleans
    //

    @Override
    public void putBoolean(int rowId, boolean value) {
        booleanDataVec.set(rowId, value);
    }

    @Override
    public void putBooleans(int rowId, int count, boolean value) {
        for (int i = 0; i < count; ++i) {
            booleanDataVec.set(i + rowId, value);
        }
    }

    public void putBooleans(int rowId, byte src) {
        booleanDataVec.set(rowId, (src & 1) == 1);
        booleanDataVec.set(rowId + 1, (src >>> 1 & 1) == 1);
        booleanDataVec.set(rowId + 2, (src >>> 2 & 1) == 1);
        booleanDataVec.set(rowId + 3, (src >>> 3 & 1) == 1);
        booleanDataVec.set(rowId + 4, (src >>> 4 & 1) == 1);
        booleanDataVec.set(rowId + 5, (src >>> 5 & 1) == 1);
        booleanDataVec.set(rowId + 6, (src >>> 6 & 1) == 1);
        booleanDataVec.set(rowId + 7, (src >>> 7 & 1) == 1);
    }

    @Override
    public boolean getBoolean(int rowId) {
        if (constVec != null) {
            return constVec.getConstBoolean();
        }
        if (dictionaryData != null) {
            return dictionaryData.getBoolean(rowId);
        }
        return booleanDataVec.get(rowId);
    }

    @Override
    public boolean[] getBooleans(int rowId, int count) {
        assert (dictionary == null);
        boolean[] array = new boolean[count];
        for (int i = 0; i < count; ++i) {
            array[i] = booleanDataVec.get(rowId + i);
        }
        return array;
    }

    //

    //
    // APIs dealing with Bytes
    //

    @Override
    public void putByte(int rowId, byte value) {
        if (type instanceof ByteType) {
            byteDataVec.set(rowId, value);
        } else {
            charsTypeDataVec.set(rowId, new byte[] {value});
        }
    }

    @Override
    public void putBytes(int rowId, int count, byte value) {
        for (int i = 0; i < count; ++i) {
            if (type instanceof ByteType) {
                byteDataVec.set(rowId + i, value);
            } else {
                charsTypeDataVec.set(rowId, new byte[] {value});
            }
        }
    }

    @Override
    public void putBytes(int rowId, int count, byte[] src, int srcIndex) {
        if (type instanceof ByteType) {
            byteDataVec.put(src, rowId, srcIndex, count);
        } else {
            byte[] array = new byte[count];
            System.arraycopy(src, srcIndex, array, 0, count);
            charsTypeDataVec.set(rowId, array);
        }
    }

    /**
     * @param length length of string value
     * @param src src value
     * @param offset offset value
     * @return return count of elements
     */
    public final int appendString(int length, byte[] src, int offset) {
        reserve(elementsAppended + 1);
        int result = elementsAppended;
        putBytes(elementsAppended, length, src, offset);
        elementsAppended++;
        return result;
    }

    @Override
    public byte getByte(int rowId) {
        if (constVec != null) {
            return constVec.getConstByte();
        }
        if (dictionary != null) {
            return (byte) dictionary.decodeToInt(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getByte(rowId);
        } else if (type instanceof ByteType) {
            return byteDataVec.get(rowId);
        } else {
            return getStringBytes(rowId)[0];
        }
    }

    @Override
    public byte[] getBytes(int rowId, int count) {
        assert (dictionary == null);
        byte[] array = new byte[count];
        for (int i = 0; i < count; i++) {
            if (type instanceof StringType) {
                array[i] = ((VarcharVec) ((OmniColumnVector) getChild(0)).getVec()).get(rowId + i)[0];
            } else if (type instanceof ByteType) {
                array[i] = byteDataVec.get(rowId + i);
            } else {
                throw new UnsupportedOperationException("getBytes is not supported for type:" + type);
            }
        }
        return array;
    }

    @Override
    public UTF8String getUTF8String(int rowId) {
        if (constVec != null) {
            return UTF8String.fromBytes(constVec.getConstBytes());
        }
        if (dictionaryData != null) {
            return UTF8String.fromBytes(dictionaryData.getBytes(rowId));
        } else {
            return UTF8String.fromBytes(getStringBytes(rowId));
        }
    }

    @Override
    protected UTF8String getBytesAsUTF8String(int rowId, int count) {
        return UTF8String.fromBytes(getBytes(rowId, count), rowId, count);
    }

    public ByteBuffer getByteBuffer(int rowId, int count) {
        throw new UnsupportedOperationException("getByteBuffer is not supported");
    }

    @Override
    public byte[] getBinary(int rowId) {
        // binary and varchar are implemented the same way
        if (constVec != null) {
            return constVec.getConstBytes();
        }
        if (dictionaryData != null) {
            return dictionaryData.getBytes(rowId);
        } else {
            return getStringBytes(rowId);
        }
    }

    //
    // APIs dealing with Shorts
    //

    @Override
    public void putShort(int rowId, short value) {
        shortDataVec.set(rowId, value);
    }

    @Override
    public void putShorts(int rowId, int count, short value) {
        for (int i = 0; i < count; ++i) {
            shortDataVec.set(i + rowId, value);
        }
    }

    @Override
    public void putShorts(int rowId, int count, short[] src, int srcIndex) {
        shortDataVec.put(src, rowId, srcIndex, count);
    }

    @Override
    public void putShorts(int rowId, int count, byte[] src, int srcIndex) {
        throw new UnsupportedOperationException("putShorts is not supported");
    }

    @Override
    public short getShort(int rowId) {
        if (constVec != null) {
            return constVec.getConstShort();
        }
        if (dictionary != null) {
            return (short) dictionary.decodeToInt(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getShort(rowId);
        } else {
            return shortDataVec.get(rowId);
        }
    }

    @Override
    public short[] getShorts(int rowId, int count) {
        assert (dictionary == null);
        short[] array = new short[count];
        for (int i = 0; i < count; i++) {
            array[i] = shortDataVec.get(rowId + i);
        }
        return array;
    }

    //
    // APIs dealing with Ints
    //

    @Override
    public void putInt(int rowId, int value) {
        intDataVec.set(rowId, value);
    }

    @Override
    public void putInts(int rowId, int count, int value) {
        for (int i = 0; i < count; ++i) {
            intDataVec.set(rowId + i, value);
        }
    }

    @Override
    public void putInts(int rowId, int count, int[] src, int srcIndex) {
        intDataVec.put(src, rowId, srcIndex, count);
    }

    @Override
    public void putInts(int rowId, int count, byte[] src, int srcIndex) {
        throw new UnsupportedOperationException("putInts is not supported");
    }

    @Override
    public void putIntsLittleEndian(int rowId, int count, byte[] src, int srcIndex) {
        int srcOffset = srcIndex + Platform.BYTE_ARRAY_OFFSET;
        for (int i = 0; i < count; ++i, srcOffset += 4) {
            intDataVec.set(rowId + i, Platform.getInt(src, srcOffset));
            if (BIG_ENDIAN_PLATFORM) {
                intDataVec.set(rowId + i, Integer.reverseBytes(intDataVec.get(i + rowId)));
            }
        }
    }

    @Override
    public int getInt(int rowId) {
        if (constVec != null) {
            return constVec.getConstInt();
        }
        if (dictionary != null) {
            return dictionary.decodeToInt(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getInt(rowId);
        } else {
            return intDataVec.get(rowId);
        }
    }

    @Override
    public int[] getInts(int rowId, int count) {
        assert (dictionary == null);
        int[] array = new int[count];
        for (int i = 0; i < count; i++) {
            array[i] = intDataVec.get(rowId + i);
        }
        return array;
    }

    /**
     * Returns the dictionary Id for rowId. This should only be called when the ColumnVector is
     * dictionaryIds. We have this separate method for dictionaryIds as per SPARK-16928.
     */
    public int getDictId(int rowId) {
        assert (dictionary == null)
                : "A ColumnVector dictionary should not have a dictionary for itself.";
        return intDataVec.get(rowId);
    }

    //
    // APIs dealing with Longs
    //

    @Override
    public void putLong(int rowId, long value) {
        longDataVec.set(rowId, value);
    }

    @Override
    public void putLongs(int rowId, int count, long value) {
        for (int i = 0; i < count; ++i) {
            longDataVec.set(i + rowId, value);
        }
    }

    @Override
    public void putLongs(int rowId, int count, long[] src, int srcIndex) {
        longDataVec.put(src, rowId, srcIndex, count);
    }

    @Override
    public void putLongs(int rowId, int count, byte[] src, int srcIndex) {
        throw new UnsupportedOperationException("putLongs is not supported");
    }

    @Override
    public void putLongsLittleEndian(int rowId, int count, byte[] src, int srcIndex) {
        int srcOffset = srcIndex + Platform.BYTE_ARRAY_OFFSET;
        for (int i = 0; i < count; ++i, srcOffset += 8) {
            longDataVec.set(i + rowId, Platform.getLong(src, srcOffset));
            if (BIG_ENDIAN_PLATFORM) {
                longDataVec.set(i + rowId, Long.reverseBytes(longDataVec.get(i + rowId)));
            }
        }
    }

    @Override
    public long getLong(int rowId) {
        if (constVec != null) {
            return constVec.getConstLong();
        }
        if (dictionary != null) {
            return dictionary.decodeToLong(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getLong(rowId);
        } else {
            return longDataVec.get(rowId);
        }
    }

    @Override
    public long[] getLongs(int rowId, int count) {
        assert (dictionary == null);
        long[] array = new long[count];
        for (int i = 0; i < count; i++) {
            array[i] = longDataVec.get(rowId + i);
        }
        return array;
    }

    //
    // APIs dealing with floats, omni-vector not support float data type
    //

    @Override
    public void putFloat(int rowId, float value) {
        floatDataVec.set(rowId, value);
    }

    @Override
    public void putFloats(int rowId, int count, float value) {
        for (int i = 0; i < count; i++) {
            floatDataVec.set(rowId + i, value);
        }
    }

    @Override
    public void putFloats(int rowId, int count, float[] src, int srcIndex) {
        throw new UnsupportedOperationException("putFloats is not supported");
    }

    @Override
    public void putFloats(int rowId, int count, byte[] src, int srcIndex) {
        throw new UnsupportedOperationException("putFloats is not supported");
    }

    @Override
    public void putFloatsLittleEndian(int rowId, int count, byte[] src, int srcIndex) {
        if (!BIG_ENDIAN_PLATFORM) {
            putFloats(rowId, count, src, srcIndex);
        } else {
            ByteBuffer bb = ByteBuffer.wrap(src).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < count; ++i) {
                floatDataVec.set(i + rowId, bb.getFloat(srcIndex + (8 * i)));
            }
        }
    }

    @Override
    public float getFloat(int rowId) {
        if (constVec != null) {
            return constVec.getConstFloat();
        }
        if (dictionary != null) {
            return dictionary.decodeToFloat(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getFloat(rowId);
        } else {
            return floatDataVec.get(rowId);
        }
    }

    @Override
    public float[] getFloats(int rowId, int count) {
        float[] array = new float[count];
        for (int i = 0; i < count; i++) {
            array[i] = floatDataVec.get(rowId + i);
        }
        return array;
    }

    //
    // APIs dealing with doubles
    //

    @Override
    public void putDouble(int rowId, double value) {
        doubleDataVec.set(rowId, value);
    }

    @Override
    public void putDoubles(int rowId, int count, double value) {
        for (int i = 0; i < count; i++) {
            doubleDataVec.set(rowId + i, value);
        }
    }

    @Override
    public void putDoubles(int rowId, int count, double[] src, int srcIndex) {
        throw new UnsupportedOperationException("putDoubles is not supported");
    }

    @Override
    public void putDoubles(int rowId, int count, byte[] src, int srcIndex) {
        throw new UnsupportedOperationException("putDoubles is not supported");
    }

    @Override
    public void putDoublesLittleEndian(int rowId, int count, byte[] src, int srcIndex) {
        if (!BIG_ENDIAN_PLATFORM) {
            putDoubles(rowId, count, src, srcIndex);
        } else {
            ByteBuffer bb = ByteBuffer.wrap(src).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < count; ++i) {
                doubleDataVec.set(i + rowId, bb.getDouble(srcIndex + (8 * i)));
            }
        }
    }

    @Override
    public double getDouble(int rowId) {
        if (constVec != null) {
            return constVec.getConstDouble();
        }
        if (dictionary != null) {
            return dictionary.decodeToDouble(dictionaryIds.getDictId(rowId));
        } else if (dictionaryData != null) {
            return dictionaryData.getDouble(rowId);
        } else {
            return doubleDataVec.get(rowId);
        }
    }

    @Override
    public double[] getDoubles(int rowId, int count) {
        assert (dictionary == null);
        double[] array = new double[count];
        for (int i = 0; i < count; i++) {
            array[i] = doubleDataVec.get(rowId + i);
        }
        return array;
    }

    //
    // APIs dealing with Arrays
    //

    @Override
    public int getArrayLength(int rowId) {
        if (type instanceof ArrayType) {
            return (int)arrayDataVec.getSize(rowId);
        } else if (type instanceof MapType) {
            return (int)mapDataVec.getSize(rowId);
        } else {
            throw new UnsupportedOperationException("getArrayLength is not supported for other types");
        }
    }

    @Override
    public int getArrayOffset(int rowId) {
        if (type instanceof ArrayType) {
            return (int)arrayDataVec.getOffset(rowId);
        } else if (type instanceof MapType) {
            return (int)mapDataVec.getOffset(rowId);
        } else {
            throw new UnsupportedOperationException("getArrayOffset is not supported for other types");
        }
    }

    @Override
    public void putArray(int rowId, int offset, int length) {
        throw new UnsupportedOperationException("putArray is not supported");
    }

    //
    // APIs dealing with Byte Arrays
    //

    @Override
    public int putByteArray(int rowId, byte[] value, int offset, int length) {
        if (type instanceof StringType) {
            putBytes(rowId, length, value, offset);
            return length;
        } else if (type instanceof DecimalType && DecimalType.isByteArrayDecimalType(type)) {
            byte[] array = new byte[length];
            System.arraycopy(value, offset, array, 0, length);
            BigInteger bigInteger = new BigInteger(array);
            decimal128DataVec.setBigInteger(rowId, bigInteger);
            return length;
        } else {
            throw new UnsupportedOperationException("putByteArray is not supported for type" + type);
        }
    }

    /**
     * @param value BigDecimal
     * @return return count of elements
     */
    public final int appendDecimal(Decimal value) {
        reserve(elementsAppended + 1);
        int result = elementsAppended;
        if (value.precision() <= Decimal.MAX_LONG_DIGITS()) {
            longDataVec.set(elementsAppended, value.toUnscaledLong());
        } else {
            decimal128DataVec.setBigInteger(elementsAppended, value.toJavaBigDecimal().unscaledValue());
        }
        elementsAppended++;
        return result;
    }

    @Override
    public void putDecimal(int rowId, Decimal value, int precision) {
        if (precision <= Decimal.MAX_LONG_DIGITS()) {
            longDataVec.set(rowId, value.toUnscaledLong());
        } else {
            decimal128DataVec.setBigInteger(rowId, value.toJavaBigDecimal().unscaledValue());
        }
    }

    @Override
    public Decimal getDecimal(int rowId, int precision, int scale) {
        if (isNullAt(rowId)) return null;
        if (constVec != null) {
            if (precision <= Decimal.MAX_LONG_DIGITS()) {
                return Decimal.apply(constVec.getConstLong(), precision, scale);
            } else {
                BigInteger value = constVec.getConstDecimal128();
                return Decimal.apply(new BigDecimal(value, scale), precision, scale);
            }
        }
        if (precision <= Decimal.MAX_LONG_DIGITS()) {
            return Decimal.apply(getLong(rowId), precision, scale);
        } else {
            BigInteger value;
            if (dictionaryData != null) {
                value = Decimal128Vec.getDecimal(dictionaryData.getDecimal128(rowId));
            } else {
                value = decimal128DataVec.getBigInteger(rowId);
            }
            return Decimal.apply(new BigDecimal(value, scale), precision, scale);
        }
    }

    @Override
    public boolean isArray() {
        return type instanceof ArrayType;
    }

    // Spilt this function out since it is the slow path.
    @Override
    protected void reserveInternal(int newCapacity) {
        if (type instanceof BooleanType || type instanceof NullType) {
            booleanDataVec = new BooleanVec(newCapacity, taskPoolAddress);
        } else if (type instanceof ByteType) {
            byteDataVec = new ByteVec(newCapacity, taskPoolAddress);
        } else if (type instanceof ShortType) {
            shortDataVec = new ShortVec(newCapacity, taskPoolAddress);
        } else if (type instanceof IntegerType) {
            intDataVec = new IntVec(newCapacity, taskPoolAddress);
        } else if (type instanceof DecimalType) {
            if (DecimalType.is64BitDecimalType(type)) {
                longDataVec = new LongVec(newCapacity, taskPoolAddress);
            } else {
                decimal128DataVec = new Decimal128Vec(newCapacity, taskPoolAddress);
            }
        } else if (type instanceof LongType || type instanceof TimestampType) {
            longDataVec = new LongVec(newCapacity, taskPoolAddress);
        } else if (type instanceof FloatType) {
            floatDataVec = new FloatVec(newCapacity, taskPoolAddress);
        } else if (type instanceof DoubleType) {
            doubleDataVec = new DoubleVec(newCapacity, taskPoolAddress);
        } else if (type instanceof StringType) {
            // need to set with real column size, suppose char(200) utf8
            charsTypeDataVec = new VarcharVec(newCapacity, taskPoolAddress);
        } else if (type instanceof BinaryType) {
            // need to set with real column size, suppose char(200) utf8
            charsTypeDataVec = new VarcharVec(newCapacity, taskPoolAddress);
        } else if (type instanceof DateType) {
            intDataVec = new IntVec(newCapacity, taskPoolAddress);
        } else if (type instanceof ArrayType) {
            nova.hetu.omniruntime.type.ArrayDataType dataType = (nova.hetu.omniruntime.type.ArrayDataType) OmniExpressionAdaptor.sparkTypeToOmniTypeWithComplex(type, Metadata.empty());
            arrayDataVec = new ArrayVec(dataType, newCapacity, true, taskPoolAddress);
        } else if (type instanceof MapType){
            nova.hetu.omniruntime.type.MapDataType dataType = (nova.hetu.omniruntime.type.MapDataType) OmniExpressionAdaptor.sparkTypeToOmniTypeWithComplex(type, Metadata.empty());
            mapDataVec = new MapVec(dataType, newCapacity, true, taskPoolAddress);
        } else if (type instanceof StructType) {
            nova.hetu.omniruntime.type.StructDataType dataType = (nova.hetu.omniruntime.type.StructDataType) OmniExpressionAdaptor.sparkTypeToOmniTypeWithComplex(type, Metadata.empty());
            structVec = new StructVec(dataType, newCapacity, true, taskPoolAddress);
        } else {
            throw new UnsupportedOperationException("reserveInternal is not supported for type:" + type);
        }
        capacity = newCapacity;
    }

    @Override
    protected OmniColumnVector reserveNewColumn(int capacity, DataType type) {
        return new OmniColumnVector(capacity, type, false, taskPoolAddress);
    }

    public void setChild(WritableColumnVector child, int index) {
        this.childColumns[index] = child;
    }

    public boolean isConstant() {
        return isConstant;
    }

    public int getCapacity() {
        return capacity;
    }

    public void updateVec() {
        if (type instanceof MapType) {
            mapDataVec.AddKeys(((OmniColumnVector) (getChild(0))).getVec());
            mapDataVec.AddValues(((OmniColumnVector) (getChild(1))).getVec());
            if (offsets == null) {
                throw new OmniRuntimeException("MapVec need offsets!");
            }
            mapDataVec.AddOffsets(offsets);
        } else if (type instanceof ArrayType) {
            arrayDataVec.addElements(((OmniColumnVector) (getChild(0))).getVec());
            if (offsets == null) {
                throw new OmniRuntimeException("ArrayVec need offsets!");
            }
            arrayDataVec.addOffsets(offsets);
        } else if (type instanceof StructType) {
            for (int i = 0; i < ((StructType) type).fields().length; i++) {
                structVec.setChild(i, ((OmniColumnVector) (getChild(i))).getVec());
            }
        }
    }

    public void setOffsets(int[] offsets) {
        this.offsets = offsets;
    }
}
