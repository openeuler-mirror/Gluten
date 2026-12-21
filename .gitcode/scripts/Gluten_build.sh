#!/bin/bash
# This script is used to compile the omnioperator from the source code, but it is not the full source code of omnioperator.
set -ex
SCRIPT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
SOURCE_ROOT=$(cd "${SCRIPT_ROOT}/../.." && pwd)

# 环境变量校验函数
check_required_env() {
    source "${SCRIPT_ROOT}/init_env.sh"
    print_config
    require_config Product_Version velox_Version velox_url velox_branch
}

# 校验入参
check_args() {
    local arg="$1"
    case "${arg}" in
        compile | package) ;;
        *)
            echo "ERROR: unsupported parameter '${arg}'" >&2
            echo "Valid parameter: compile / package" >&2
            exit 1
            ;;
    esac
}

readonly GCC_TOOLSET_LIB=/opt/openEuler/gcc-toolset-12/root/usr/lib64
function setup_toolset_lib() {
  [[ -d ${GCC_TOOLSET_LIB} ]] || return 0
  export LD_LIBRARY_PATH="${GCC_TOOLSET_LIB}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
}
setup_toolset_lib

function jdk17_install(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk-17.0.18
}

function jdk8_set(){
    export JAVA_HOME=/opt/buildtools/bisheng-jdk1.8.0_342
    export JRE_HOME=/opt/buildtools/bisheng-jdk1.8.0_342/jre
    export PATH=$JRE_HOME/bin:$PATH
    export CLASSPATH=${JRE_HOME}/lib:$CLASSPATH
}

function set_env(){
    if [ "${jdk_version}" = "17" ];then
        jdk17_install
    else
        jdk8_set
    fi
    export MAVEN_OPTS="${MAVEN_OPTS:-} -Dmaven.repo.local=/home/jenkins/agent/build_cache/.maven_cache"
    export MAVEN_HOME=/opt/buildtools/apache-maven-3.9.9
    export LLVM_HOME=/opt/buildtools/LLVM-15.0.4 
    export PATH=/opt/buildtools/cmake-3.28.2-linux-aarch64/bin:${MAVEN_HOME}/bin:${JAVA_HOME}/bin:$PATH
    export CLASSPATH=${JAVA_HOME}/lib:$CLASSPATH
    if [ -z "${os_version:-}" ]; then
        os_version=$(grep PRETTY_NAME /etc/os-release | cut -d= -f2 | sed -E 's/"([A-Za-z0-9]+) ([0-9]+\.[0-9]+).*/\1\2/')
    fi
    if [ -z "${module:-}" ]; then
        export module="${os_version}_JDK${jdk_version}"
    fi
    agentpath="${WORKSPACE}/output/${module}"
    if [ -d "${agentpath}" ];then rm -rf "${agentpath}"; fi
    mkdir -p "${agentpath}"
}

function install_velox(){
    [ -d "${WORKSPACE}/velox/.git" ] || git clone -b ${velox_branch} ${velox_url} ${WORKSPACE}/velox
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/velox/${velox_branch}/${os_version}/latest/boostkit-omniruntime-velox_${velox_Version}.zip -O ${WORKSPACE}/velox/boostkit-omniruntime-velox_${velox_Version}.zip
    pushd ${WORKSPACE}/velox/ && unzip -o boostkit-omniruntime-velox_${velox_Version}.zip && popd
    export VELOX_HOME="${WORKSPACE}/velox"
    export CPLUS_INCLUDE_PATH=${WORKSPACE}/velox/_build/release/_deps/xsimd-src/include/:${CPLUS_INCLUDE_PATH}
    export C_INCLUDE_PATH=${WORKSPACE}/velox/_build/release/_deps/xsimd-src/include/:${C_INCLUDE_PATH}
}

function arrow(){
    mkdir -p /home/jenkins/agent/build_cache/.maven_cache/org/apache/
    pushd /home/jenkins/agent/build_cache/.maven_cache/org/apache/
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/artifact/Gluten/Compile_Rely/arrow-15.0.0.zip
    unzip -o arrow-15.0.0.zip && popd
}

function BoostKit_gluten_Version_info(){
    touch version.txt
    echo "Product Name: Kunpeng BoostKit" >> version.txt
    echo "Product Version: ${Product_Version}" >> version.txt
    echo "Component Name: BoostKit-gluten" >> version.txt
    echo "Component Version: gluten_1.3.0" >> version.txt
} 

function Gluten_compile(){
    set_env
    install_velox
    arrow
    pushd ${SOURCE_ROOT}
    bash dev/buildbundle-from-installed-velox.sh --velox_home="${VELOX_HOME}" --spark_version=3.5 
    popd
    cp ${SOURCE_ROOT}/package/target/gluten-velox-bundle-spark3.5_2.12-*_aarch_64-1.3.0.jar "${agentpath}"/
}

function do_package(){
    pushd "${agentpath}"/ && BoostKit_gluten_Version_info && zip -r BoostKit-omniruntime-gluten-velox.zip ./* 
    wget -q https://boostkit-bigdata-public.obs.cn-north-4.myhuaweicloud.com/buildcache/velox/${velox_branch}/${os_version}/latest/Dependency_library_velox.zip
    python3 ${SCRIPT_ROOT}/collect_software_info.py ${WORKSPACE} Dependency_library_velox.zip
    python3 ${SCRIPT_ROOT}/collect_software_info.py ${WORKSPACE} BoostKit-omniruntime-gluten-velox.zip
    sha256sum Dependency_library_velox.zip >Dependency_library_velox.zip.sha256sum
    sha256sum BoostKit-omniruntime-gluten-velox.zip >BoostKit-omniruntime-gluten-velox.zip.sha256sum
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
            usage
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
