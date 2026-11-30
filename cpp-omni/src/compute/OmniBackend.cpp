//
// Created by root on 12/26/25.
//

#include "OmniBackend.h"
#include "udf/UdfLoader.h"
#include "config/OmniConfig.h"
#include <stdexcept>

namespace gluten {
std::unique_ptr<OmniBackend> OmniBackend::instance_ = nullptr;

void OmniBackend::create(const std::unordered_map<std::string, std::string> &conf)
{
    instance_ = std::unique_ptr<OmniBackend>(new OmniBackend(conf));
}

const std::string &OmniBackend::sparkUriExtraScopeChars()
{
    if (!instance_ || !instance_->sparkUriExtraScopeChars_) {
        throw std::runtime_error("Spark parse_url requires JVM URI scope rules from the matching Gluten bundle");
    }
    return *instance_->sparkUriExtraScopeChars_;
}

void OmniBackend::init(const std::unordered_map<std::string, std::string> &conf)
{
    backendConf_ = std::make_shared<omniruntime::config::ConfigBase>(
        std::unordered_map<std::string, std::string>(conf));
    sparkUriExtraScopeChars_ = backendConf_->Get<std::string>("omni.internal.spark.uri.extraScopeChars");
    initUdf();
}

void OmniBackend::initUdf() const
{
    auto got = backendConf_->Get<std::string>(omniruntime::kOmniUdfLibraryPaths, "");
    if (!got.empty()) {
        auto udfLoader = UdfLoader::getInstance();
        udfLoader->loadUdfLibraries(got);
        udfLoader->registerUdf();
    }
}
}
