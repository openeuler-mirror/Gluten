#!/bin/bash
# This script is used to compile the omnioperator from the source code, but it is not the full source code of omnioperator.
set -ex
SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SOURCE_ROOT=$(cd "${SCRIPT_ROOT}/../.." && pwd)

# 环境变量校验函数
check_required_env() {
    source "${SCRIPT_ROOT}/init_env.sh"
    print_config
    require_config OmniOperatorJIT_Version jdk_version OMNI_COMPILER_THREAD_COUNT OmniOperator_branch OmniOperator_url SPARK_Version
}

# 校验入参
check_args() {
    local arg="$1"
    case "${arg}" in
        compile | package) ;;
        *)
            echo "ERROR: unsupported parameter '${arg}'" >&2
            echo "Valid parameter: compile / package" >&2
            echo "Use -h for help" >&2
            exit 1
            ;;
    esac
}

function jdk17_install(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk-17.0.18
}

function jdk8_set(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
    export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
    export PATH=$JRE_HOME/bin:$PATH
    export CLASSPATH=${JRE_HOME}/lib:$CLASSPATH
}

if [ "${jdk_version}" = "17" ];then
    jdk17_install
else
    jdk8_set
    export jdk_version="8"
fi
export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=/home/jenkins/agent/build_cache/.maven_cache"
export PROTOBUF_HOME=/opt/buildtools/Protobuf-3.21.9
export CMAKE_ROOT=/opt/buildtools/cmake-3.28.2-linux-aarch64/share
export PATH=${MAVEN_HOME}/bin:$HOME/.local/bin:${PROTOBUF_HOME}/bin:${JAVA_HOME}/bin:$PATH
export CLASSPATH=${JAVA_HOME}/lib:$CLASSPATH
export CMAKE_PREFIX_PATH=$PROTOBUF_HOME
export Protobuf_ROOT=$PROTOBUF_HOME
export Protobuf_PROTOC_EXECUTABLE=$PROTOBUF_HOME/bin/protoc
export LD_LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:$PROTOBUF_HOME/lib:/usr/local/lib:/usr/local/lib64:$LD_LIBRARY_PATH
export LIBRARY_PATH=/opt/buildtools/libboundscheck/lib:$PROTOBUF_HOME/lib:/usr/local/lib:/usr/local/lib64:$LIBRARY_PATH
export C_INCLUDE_PATH=/opt/buildtools/libboundscheck/include:/opt/buildtools/rapidjson/include:/opt/buildtools:$PROTOBUF_HOME/include:$JAVA_HOME/include:/include:/usr/local/include:$C_INCLUDE_PATH
export CPLUS_INCLUDE_PATH=/opt/buildtools/libboundscheck/include:/opt/buildtools/rapidjson/include:/opt/buildtools:$PROTOBUF_HOME/include:$JAVA_HOME/include:/usr/local/include:$CPLUS_INCLUDE_PATH
[ -n "${module}" ] || { echo "ERROR: module 为空，请由 CI 显式传入 module（如 openEuler22.03_JDK8）" >&2; exit 1; }
export OMNI_HOME="${SOURCE_ROOT}"
mkdir -p "${OMNI_HOME}/lib"
agentpath="${WORKSPACE}/output/${module}"
if [ -d "${agentpath}" ];then rm -rf ${agentpath}; fi
mkdir -p ${agentpath}
mkdir -p ${WORKSPACE}/tmppackage/${module}/

function install_OmniOperator(){
    mkdir -p ${WORKSPACE}/3rdparty/omnioperator_binary
    pushd ${WORKSPACE}/3rdparty && git clone -b ${OmniOperator_branch} ${OmniOperator_url} OmniOperatorJIT && popd
    pushd ${WORKSPACE}/3rdparty/omnioperator_binary
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniOperator/${OmniOperator_branch}/${module}/latest/BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip
    unzip -o BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip
    tar -xf ${module}/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64-*.tar.gz
    mvn install:install-file -DgroupId=com.huawei.boostkit -Dclassifier=aarch64 -DartifactId=boostkit-omniop-udf -Dversion=${OmniOperatorJIT_Version} \
        -Dfile=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/boostkit-omniop-udf-${OmniOperatorJIT_Version}-aarch64.jar -Dpackaging=jar
    mvn install:install-file -DgroupId=com.huawei.boostkit -Dclassifier=aarch64 -DartifactId=boostkit-omniop-bindings -Dversion=${OmniOperatorJIT_Version} \
        -Dfile=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/boostkit-omniop-bindings-${OmniOperatorJIT_Version}-aarch64.jar -Dpackaging=jar
    export LD_LIBRARY_PATH=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64:$LD_LIBRARY_PATH
    export LIBRARY_PATH=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64:$LIBRARY_PATH
    export C_INCLUDE_PATH=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/include:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/3rdparty/omnioperator_binary/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/include:$CPLUS_INCLUDE_PATH
    cp -rvf ${WORKSPACE}/3rdparty/omnioperator_binary/BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip ${WORKSPACE}/tmppackage/${module}/
    popd
}

function install_native_reader(){
    echo "native-reader 部署"
    mkdir -p ${WORKSPACE}/gluten/3rdparty/ && pushd ${WORKSPACE}/gluten/3rdparty/
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/omniop_native_reader/br_feature_omnioperator_spark_2026_330/${module}/latest/boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar
    mvn install:install-file -DgroupId=com.huawei.boostkit -DartifactId=boostkit-omniop-native-reader -Dversion=${SPARK_Version}-${OmniOperatorJIT_Version} -Dpackaging=jar \
        -Dfile=${WORKSPACE}/gluten/3rdparty/boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar
    popd
    cp ${WORKSPACE}/gluten/3rdparty/boostkit-omniop-native-reader-*-${OmniOperatorJIT_Version}.jar ${WORKSPACE}/tmppackage/${module}/
}

function install_arrow(){
    mkdir -p /home/jenkins/agent/build_cache/.maven_cache/org/apache/
    pushd /home/jenkins/agent/build_cache/.maven_cache/org/apache/
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/artifact/Gluten/Compile_Rely/arrow-15.0.0.zip
    unzip -o arrow-15.0.0.zip && popd
}

function Gluten_compile(){
    install_OmniOperator
    install_arrow
    install_native_reader
    pushd ${WORKSPACE}/gluten
    chmod -R +x cpp-omni/build.sh && bash cpp-omni/build.sh
    mvn clean package -Pbackends-omni -Pspark-3.4 -Phudi -Ppaimon -Pdelta -DskipTests -Piceberg -Pceleborn -Dspotless.check.skip=true -Dscalastyle.skip=true -Dcheckstyle.skip=true
    popd
}

function BoostKit_gluten_Version_info(){
    touch version.txt
    echo "Product Name: Kunpeng BoostKit" >> version.txt
    echo "Product Version: ${Product_Version}" >> version.txt
    echo "Component Name: BoostKit-gluten" >> version.txt
    echo "Component Version: ${OmniOperatorJIT_Version}" >> version.txt
}

function Dependency_library_dopackage(){
    mkdir -p ${WORKSPACE}/rely_libs/${module}/Dependency_library_Gluten/
    pushd ${WORKSPACE}/rely_libs/${module}/Dependency_library_Gluten/
    cp -vf /usr/local/lib/libLLVM-15.so ./
    cp -vf /usr/local/lib/libjemalloc.so.2 ./
    cp -vf /usr/local/lib64/libarrow_dataset.so.1100.0.0 ./libarrow_dataset.so.1100
    cp -vf /usr/local/lib64/libarrow.so.1100.0.0 ./libarrow.so.1100
    cp -vf /usr/local/lib64/libarrow_substrait.so.1100.0.0 ./libarrow_substrait.so.1100
    cp -vf /usr/local/lib64/libparquet.so.1100.0.0 ./libparquet.so.1100
    cp -vf /usr/local/lib64/libsnappy.so.1.1.10 ./libsnappy.so.1
    cp -vf /usr/local/lib/liblz4.so.1.10.0 ./liblz4.so.1
    cp -vf /opt/buildtools/Protobuf-3.21.9/lib/libprotobuf.so.32.0.9 ./libprotobuf.so.32
    cp -vf /usr/local/lib/libz.so.1.3.1 ./libz.so.1
    cp -vf /usr/local/lib/liborc.so ./
    cp -vf /usr/local/lib/libhdfs.so.0.0.0 ./
    cp -vf /usr/local/lib/libzstd.so.1.5.6 ./libzstd.so.1
    cp -vf /usr/local/lib64/libre2.so.11.0.0 ./libre2.so.11
    cp -vf /usr/local/lib64/libfmt.so.10.1.0 ./libfmt.so.10
    popd
    pushd ${WORKSPACE}/rely_libs/ && zip -r Dependency_library_Gluten.zip ${module} && cp Dependency_library_Gluten.zip ${agentpath}/ && popd
}
function do_package(){
    pushd ${WORKSPACE}/
    mkdir -p ${WORKSPACE}/tmppackage/${module}/
    cp ${WORKSPACE}/gluten/cpp-omni/build/releases/libspark_columnar_plugin.so ${WORKSPACE}/tmppackage/${module}/
    cp ${WORKSPACE}/gluten/package/target/gluten-omni-bundle-spark*.jar ${WORKSPACE}/tmppackage/${module}/
    cp /opt/buildtools/libboundscheck/lib/*.so ${WORKSPACE}/tmppackage/${module}/
    pushd ${WORKSPACE}/tmppackage && BoostKit_gluten_Version_info && zip -r BoostKit-omniruntime-gluten-${OmniOperatorJIT_Version}.zip ./* && popd
    cp ${WORKSPACE}/tmppackage/BoostKit-omniruntime-gluten-${OmniOperatorJIT_Version}.zip ${agentpath}/
    Dependency_library_dopackage
    # ---- 完整性签名 ----
    pushd ${agentpath}/
    sha256sum BoostKit-omniruntime-gluten-${OmniOperatorJIT_Version}.zip > BoostKit-omniruntime-gluten-${OmniOperatorJIT_Version}.zip.sha256sum
    sha256sum Dependency_library_Gluten.zip > Dependency_library_Gluten.zip.sha256sum
    python3 "${SCRIPT_ROOT}/collect_software_info.py" ${WORKSPACE} BoostKit-omniruntime-gluten-${OmniOperatorJIT_Version}.zip
    python3 "${SCRIPT_ROOT}/collect_software_info.py" ${WORKSPACE} Dependency_library_Gluten.zip
    popd
}

function Gluten_build(){
    parameter="$1"
    case ${parameter} in
        "compile")
            Gluten_compile
            ;;
        "package")
            Gluten_compile
            do_package
            ;;
        *)
            echo "ERROR: unsupported parameter '${parameter:-<empty>}'" >&2
            echo "Valid parameter: compile / package" >&2
            exit 1
            ;;
    esac
}

# 主入口
main(){
    local action="$1"
    check_args "${action}"
    check_required_env
    set_ccache
    ccache -z || true
    Gluten_build "${action}"
    ccache -s || true
}

main "$@"
