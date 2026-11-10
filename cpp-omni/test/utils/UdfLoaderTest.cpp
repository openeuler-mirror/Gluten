/* Licensed under the Apache License, Version 2.0. */
#include <gtest/gtest.h>
#include <atomic>
#include <thread>
#include "udf/UdfLoader.h"

TEST(UdfLoaderRegression, ConcurrentBasicAndStructRegistration)
{
    gluten::UdfLoader loader;
    loader.loadUdfLibraries(UDF_SIGNATURE_FIXTURE);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 16; ++i) {
        threads.emplace_back([&] {
            try {
                for (int n = 0; n < 100; ++n) {
                    if (loader.getRegisteredUdfNames().size() != 4) ++failures;
                    if (loader.getRegisteredUdfSignatures().size() != 5) ++failures;
                    if (loader.getRegisteredUdafNames().size() != 1) ++failures;
                }
            } catch (...) { ++failures; }
        });
    }
    for (auto &thread : threads) thread.join();
    EXPECT_EQ(failures.load(), 0);
    for (const auto &signature : loader.getRegisteredUdfSignatures()) {
        ::substrait::Type args;
        ASSERT_TRUE(args.ParseFromString(signature->argTypes));
        ASSERT_TRUE(args.has_struct_());
        if (signature->name == "test.struct_input") {
            ASSERT_EQ(args.struct_().types_size(), 2);
            EXPECT_EQ(args.struct_().types(1).struct_().types_size(), 4);
        }
    }
}

TEST(UdfLoaderRegression, FailedEntryDoesNotPublishPartialCache)
{
    gluten::UdfLoader loader;
    loader.loadUdfLibraries(INVALID_UDF_SIGNATURE_FIXTURE);
    for (int attempt = 0; attempt < 2; ++attempt) {
        try {
            loader.getRegisteredUdfSignatures();
            FAIL() << "Invalid signature accepted or partial cache published";
        } catch (const std::exception &e) {
            const std::string message(e.what());
            EXPECT_NE(message.find("test.invalid_signature"), std::string::npos);
            EXPECT_NE(message.find("arg[1]"), std::string::npos);
        }
    }
}
