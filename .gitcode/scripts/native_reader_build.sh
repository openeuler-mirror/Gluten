#!/bin/bash

set -ex

export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
export PROTOBUF_HOME=/opt/buildtools/Protobuf-3.21.9
export CMAKE_ROOT=/opt/buildtools/cmake-3.28.2-linux-aarch64/share
export PATH=/opt/buildtools/cmake-3.28.2-linux-aarch64/bin:${PROTOBUF_HOME}/bin:${MAVEN_HOME}/bin:${JAVA_HOME}/bin:$JRE_HOME/bin:$PATH
export CLASSPATH=${JAVA_HOME}/lib:${JRE_HOME}/lib:$CLASSPATH
export Protobuf_ROOT=$PROTOBUF_HOME
export Protobuf_PROTOC_EXECUTABLE=$PROTOBUF_HOME/bin/protoc
export CMAKE_PREFIX_PATH=$PROTOBUF_HOME
export LD_LIBRARY_PATH=${PROTOBUF_HOME}/lib:/opt/buildtools/libboundscheck/lib:/usr/local/lib:/usr/local/lib64:$LD_LIBRARY_PATH
export LIBRARY_PATH=${PROTOBUF_HOME}/lib:/opt/buildtools/libboundscheck/lib:/usr/local/lib:/usr/local/lib64:$LIBRARY_PATH
export C_INCLUDE_PATH=${PROTOBUF_HOME}/include/:/usr/local/include/orc/:/opt/buildtools:$C_INCLUDE_PATH
export CPLUS_INCLUDE_PATH=${PROTOBUF_HOME}/include/:/usr/local/include/orc/:/opt/buildtools:$CPLUS_INCLUDE_PATH
export MAVEN_REPO_LOCAL=/home/jenkins/agent/build_cache/.maven_cache
export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=${MAVEN_REPO_LOCAL}"

SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SOURCE_ROOT=$(cd "${SCRIPT_ROOT}/../.." && pwd)

# 环境变量校验函数
check_required_env() {
    source "${SCRIPT_ROOT}/init_env.sh"
    print_config
    require_config OmniOperatorJIT_Version SPARK_Version
}

check_required_env
echo "${OmniOperatorJIT_Version}"
echo "$module"

agentpath="${WORKSPACE}/output/${module}"
if [ -d "${agentpath}" ];then rm -rf ${agentpath}; fi
mkdir -p ${agentpath}/

function operator_deploy(){
    echo "OmniOperator 部署"
    mkdir -p ${WORKSPACE}/native_reader/3rdparty && pushd ${WORKSPACE}/native_reader/3rdparty
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/OmniOperator/${OmniOperator_branch}/${module}/latest/BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip
    unzip -o BoostKit-omniruntime-omnioperator-${OmniOperatorJIT_Version}.zip && tar -xf ${module}/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64-${os_version}.tar.gz && popd
    mvn install:install-file -DgroupId=com.huawei.boostkit -Dclassifier=aarch64 -DartifactId=boostkit-omniop-udf -Dversion=${OmniOperatorJIT_Version} \
        -Dfile=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/boostkit-omniop-udf-${OmniOperatorJIT_Version}-aarch64.jar -Dpackaging=jar
    mvn install:install-file -DgroupId=com.huawei.boostkit -Dclassifier=aarch64 -DartifactId=boostkit-omniop-bindings -Dversion=${OmniOperatorJIT_Version} \
        -Dfile=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/boostkit-omniop-bindings-${OmniOperatorJIT_Version}-aarch64.jar -Dpackaging=jar
    export LD_LIBRARY_PATH=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64:$LD_LIBRARY_PATH
    export LIBRARY_PATH=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64:$LIBRARY_PATH
    export C_INCLUDE_PATH=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/include:$C_INCLUDE_PATH
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/native_reader/3rdparty/boostkit-omniop-operator-${OmniOperatorJIT_Version}-aarch64/include:$CPLUS_INCLUDE_PATH
}

function compile_native_reader(){
    pushd ${WORKSPACE}/boostkit-bigdata/omnioperator/omniop-native-reader/java/
    mvn -Dscalastyle.skip -Pspark-${SPARK_Version:0:3} -Dcheckstyle.skip -Dmaven.gitcommitid.skip -Ddep.os.arch=-aarch64 -DskipTests clean install && popd
}

function do_package(){
    pushd ${agentpath}
    cp ${MAVEN_REPO_LOCAL}/com/huawei/boostkit/boostkit-omniop-native-reader/${SPARK_Version}-${OmniOperatorJIT_Version}/boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar ./
    python3 "${SCRIPT_ROOT}/collect_software_info.py" "${WORKSPACE}" boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar
    sha256sum boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar > boostkit-omniop-native-reader-${SPARK_Version}-${OmniOperatorJIT_Version}.jar.sha256sum
    popd
}

operator_deploy
compile_native_reader
do_package