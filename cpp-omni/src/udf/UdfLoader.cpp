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

#include <dlfcn.h>
#include <google/protobuf/arena.h>
#include <filesystem>
#include <limits>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <vector>

#include "Udf.h"
#include "Udaf.h"
#include "UdfLoader.h"
#include "type/data_type.h"

#define GLUTEN_EXPAND(x) x
#define GLUTEN_STRINGIFY(x) #x
#define GLUTEN_TOSTRING(x) GLUTEN_STRINGIFY(x)
#define GLUTEN_CONCAT(x, y) x##y

namespace {
void *loadSymFromLibrary(void *handle, const std::string &libPath, const std::string &func, bool throwIfNotFound = true)
{
    if (handle == nullptr) {
        throw std::runtime_error("Library handle is null for " + libPath + ": " + dlerror());
    }
    void *sym = dlsym(handle, func.c_str());
    if (!sym && throwIfNotFound) {
        throw std::runtime_error(func + " not found in " + libPath);
    }
    return sym;
}

std::vector<std::string> splitByDelim(const std::string &s, const char delimiter)
{
    if (s.empty()) {
        return {};
    }
    std::vector<std::string> result;
    size_t start = 0;
    size_t end = s.find(delimiter);

    while (end != std::string::npos) {
        result.push_back(std::string(s.substr(start, end - start)));
        start = end + 1;
        end = s.find(delimiter, start);
    }

    result.push_back(std::string(s.substr(start)));
    return result;
}

std::vector<std::string> splitPaths(const std::string &s, bool checkExists)
{
    if (s.empty()) {
        return {};
    }
    auto splits = splitByDelim(s, ',');
    std::vector<std::string> paths;
    for (auto i = 0; i < splits.size(); ++i) {
        if (!splits[i].empty()) {
            std::filesystem::path path(splits[i]);
            if (checkExists && !std::filesystem::exists(path)) {
                throw std::runtime_error("File path not exists: " + splits[i]);
            }
            if (path.is_relative()) {
                path = std::filesystem::current_path() / path;
            }
            paths.push_back(path.lexically_normal().generic_string());
        }
    }
    return paths;
}
} // namespace

namespace gluten {
void UdfLoader::loadUdfLibraries(const std::string &libPaths)
{
    std::lock_guard<std::recursive_mutex> lock(stateMutex_);
    const auto &paths = splitPaths(libPaths, /*checkExists=*/true);
    loadUdfLibrariesInternal(paths);
}

void UdfLoader::loadUdfLibrariesInternal(const std::vector<std::string> &libPaths)
{
    for (const auto &libPath : libPaths) {
        if (handles_.find(libPath) == handles_.end()) {
            dlerror();
            void *handle = dlopen(libPath.c_str(), RTLD_LAZY);
            if (handle == nullptr) {
                throw std::runtime_error("Failed to load udf library: " + libPath + ", error: " + dlerror());
            }
            handles_[libPath] = handle;
            signaturesLoaded_ = false;
            signatures_.clear();
            udfNames_.clear();
            udafNames_.clear();
        }
    }
}

std::string UdfLoader::toSubstraitTypeStr(const std::string &type)
{
    omniruntime::type::fbhive::HiveTypeParser parser;
    auto returnType = parser.parse(type);
    auto substraitType = convertor_.toSubstraitType(arena_, returnType);

    std::string output;
    substraitType.SerializeToString(&output);
    return output;
}

std::unordered_set<std::shared_ptr<UdfLoader::UdfSignature>> UdfLoader::getRegisteredUdfSignatures()
{
    std::lock_guard<std::recursive_mutex> lock(stateMutex_);
    if (signaturesLoaded_) {
        return signatures_;
    }
    // Publish only a complete snapshot. A failed entry must not leave a partial
    // cache that later lookups mistake for successful registration.
    std::unordered_set<std::shared_ptr<UdfSignature>> signatures;
    for (const auto &item : handles_) {
        const auto &libPath = item.first;
        const auto &handle = item.second;
        auto parseEntry = [&](const char *kind, int index, const char *name,
                              const char *returnType, int numArgs, const char **args,
                              const char *intermediate) {
            std::ostringstream raw;
            raw << "UDF metadata library=" << std::quoted(libPath) << " kind=" << kind
                << " entry=" << index << " name=" << std::quoted(name ? name : "<null>")
                << " return=" << std::quoted(returnType ? returnType : "<null>")
                << " numArgs=" << numArgs;
            if (numArgs >= 0 && args) {
                for (int arg = 0; arg < numArgs; ++arg) {
                    raw << " arg[" << arg << "]=" << std::quoted(args[arg] ? args[arg] : "<null>");
                }
            }
            if (intermediate) raw << " intermediate=" << std::quoted(intermediate);
            const std::string context = raw.str();
            // Emit the complete raw entry before invoking HiveTypeParser.
            std::clog << context << std::endl;
            auto checkedType = [&](const char *value, const std::string &field) {
                if (!value || value[0] == '\0') {
                    throw std::runtime_error(context + ": empty/null " + field);
                }
                try {
                    return toSubstraitTypeStr(std::string(value));
                } catch (const std::exception &e) {
                    throw std::runtime_error(context + ": failed " + field + ": " + e.what());
                }
            };
            if (!name || name[0] == '\0' || numArgs < 0 || (numArgs > 0 && !args)) {
                throw std::runtime_error(context + ": invalid name or argument array/count");
            }
            auto output = checkedType(returnType, "returnType");
            // Parse arguments separately so an exception names the exact argument.
            std::vector<omniruntime::type::DataTypePtr> types;
            for (int arg = 0; arg < numArgs; ++arg) {
                const std::string field = "arg[" + std::to_string(arg) + "]";
                if (!args[arg] || args[arg][0] == '\0') {
                    throw std::runtime_error(context + ": empty/null " + field);
                }
                try {
                    omniruntime::type::fbhive::HiveTypeParser parser;
                    types.push_back(parser.parse(std::string(args[arg])));
                } catch (const std::exception &e) {
                    throw std::runtime_error(context + ": failed " + field + ": " + e.what());
                }
            }
            auto row = std::make_shared<omniruntime::type::RowType>(types);
            auto proto = convertor_.toSubstraitType(arena_, row, /*preserveStructNames=*/intermediate == nullptr);
            std::string inputs;
            proto.SerializeToString(&inputs);
            std::string state;
            if (intermediate) state = checkedType(intermediate, "intermediateType");
            return std::make_shared<UdfSignature>(name, output, inputs, state, false, false);
        };
        auto countUdf = loadSymFromLibrary(handle, libPath, GLUTEN_TOSTRING(GLUTEN_GET_NUM_UDF), false);
        if (countUdf) {
            const int count = reinterpret_cast<int (*)()>(countUdf)();
            if (count < 0) throw std::runtime_error("Negative UDF count in " + libPath);
            std::vector<UdfEntry> entries(static_cast<size_t>(count));
            if (count > 0) {
                auto fill = loadSymFromLibrary(handle, libPath, GLUTEN_TOSTRING(GLUTEN_GET_UDF_ENTRIES));
                reinterpret_cast<void (*)(UdfEntry *)>(fill)(entries.data());
            }
            for (int i = 0; i < count; ++i) {
                const auto &e = entries[i];
                auto sig = parseEntry("UDF", i, e.name, e.dataType, e.numArgs, e.argTypes, nullptr);
                sig->variableArity = e.variableArity;
                sig->allowTypeConversion = e.allowTypeConversion;
                signatures.insert(sig);
            }
        }
        auto countUdaf = loadSymFromLibrary(handle, libPath, GLUTEN_TOSTRING(GLUTEN_GET_NUM_UDAF), false);
        if (countUdaf) {
            const int count = reinterpret_cast<int (*)()>(countUdaf)();
            if (count < 0) throw std::runtime_error("Negative UDAF count in " + libPath);
            std::vector<UdafEntry> entries(static_cast<size_t>(count));
            if (count > 0) {
                auto fill = loadSymFromLibrary(handle, libPath, GLUTEN_TOSTRING(GLUTEN_GET_UDAF_ENTRIES));
                reinterpret_cast<void (*)(UdafEntry *)>(fill)(entries.data());
            }
            for (int i = 0; i < count; ++i) {
                const auto &e = entries[i];
                auto sig = parseEntry("UDAF", i, e.name, e.dataType, e.numArgs, e.argTypes, e.intermediateType);
                if (sig->intermediateType.empty()) {
                    throw std::runtime_error("Missing UDAF intermediateType for " + std::string(e.name));
                }
                sig->variableArity = e.variableArity;
                sig->allowTypeConversion = e.allowTypeConversion;
                signatures.insert(sig);
            }
        }
    }
    signatures_.swap(signatures);
    signaturesLoaded_ = true;
    return signatures_;
}

std::unordered_set<std::string> UdfLoader::getRegisteredUdafNames()
{
    std::lock_guard<std::recursive_mutex> lock(stateMutex_);
    if (!udafNames_.empty()) {
        return udafNames_;
    }
    if (signatures_.empty()) {
        getRegisteredUdfSignatures();
    }
    for (const auto &sig : signatures_) {
        if (!sig->intermediateType.empty()) {
            udafNames_.insert(sig->name);
        }
    }
    return udafNames_;
}

std::unordered_set<std::string> UdfLoader::getRegisteredUdfNames()
{
    std::lock_guard<std::recursive_mutex> lock(stateMutex_);
    if (!udfNames_.empty()) {
        return udfNames_;
    }
    if (signatures_.empty()) {
        getRegisteredUdfSignatures();
    }
    for (const auto &sig : signatures_) {
        if (sig->intermediateType.empty()) {
            udfNames_.insert(sig->name);
        }
    }
    return udfNames_;
}

bool UdfLoader::isRegisteredUdf(const std::string &name)
{
    return getInstance()->getRegisteredUdfNames().count(name) > 0;
}

bool UdfLoader::isRegisteredUdaf(const std::string &name)
{
    return getInstance()->getRegisteredUdafNames().count(name) > 0;
}

std::string UdfLoader::getRegisteredUdafIntermediateType(const std::string &name)
{
    auto loader = getInstance();
    std::lock_guard<std::recursive_mutex> lock(loader->stateMutex_);
    if (!loader->signaturesLoaded_) {
        loader->getRegisteredUdfSignatures();
    }
    for (const auto &sig : loader->signatures_) {
        if (sig->name == name && !sig->intermediateType.empty()) {
            return sig->intermediateType;
        }
    }
    return "";
}

void UdfLoader::registerUdf()
{
    std::lock_guard<std::recursive_mutex> lock(stateMutex_);
    for (const auto &item : handles_) {
        void *sym = loadSymFromLibrary(item.second, item.first, GLUTEN_TOSTRING(GLUTEN_REGISTER_UDF), false);
        if (sym) {
            auto registerUdf = reinterpret_cast<void (*)()>(sym);
            registerUdf();
        }
    }
}

std::shared_ptr<UdfLoader> UdfLoader::getInstance()
{
    static auto instance = std::make_shared<UdfLoader>();
    return instance;
}
} // namespace gluten
