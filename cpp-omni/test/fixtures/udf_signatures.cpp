/* Licensed under the Apache License, Version 2.0. */
#include "udf/Udf.h"
#include "udf/Udaf.h"

static const char *intArgs[] = {"int"};
static const char *binaryArgs[] = {"bigint", "binary"};
static const char *structArgs[] = {"int", "struct<field_0:int,field_1:int,field_2:int,field_3:int>"};
#ifdef INVALID_UDF_FIXTURE
static const char *invalidArgs[] = {"bigint", ""};
DEFINE_GET_NUM_UDF { return 2; }
DEFINE_GET_UDF_ENTRIES {
    udfEntries[0] = {"test.valid_before_failure", "int", 1, intArgs, false, false};
    udfEntries[1] = {"test.invalid_signature", "int", 2, invalidArgs, false, false};
}
#else
DEFINE_GET_NUM_UDF { return 4; }
DEFINE_GET_UDF_ENTRIES {
    udfEntries[0] = {"test.int", "int", 1, intArgs, false, false};
    udfEntries[1] = {"test.bigint_binary", "bigint", 2, binaryArgs, false, false};
    udfEntries[2] = {"test.struct_input", "int", 2, structArgs, false, false};
    udfEntries[3] = {"test.struct_output", "struct<a:int,b:binary>", 0, nullptr, false, false};
}
DEFINE_GET_NUM_UDAF { return 1; }
DEFINE_GET_UDAF_ENTRIES {
    udafEntries[0] = {"test.udaf", "bigint", 1, intArgs, "struct<count:bigint>", false, false};
}
#endif
DEFINE_REGISTER_UDF {}
