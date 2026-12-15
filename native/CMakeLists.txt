cmake_minimum_required(VERSION 3.15)
cmake_policy(SET CMP0091 NEW)
cmake_policy(SET CMP0042 NEW)

project(timestar_compression)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# [H10 fix] Safe baseline arch for distribution; use x86-64-v2 (SSE4.2) not -march=native
# [M14 fix] Add LTO for cross-TU inlining of FFOR/ALP templates
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-O3)
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$" AND NOT CMAKE_OSX_ARCHITECTURES MATCHES "arm64")
        include(CheckCXXCompilerFlag)
        check_cxx_compiler_flag(-march=x86-64-v2 HAS_X86_64_V2)
        if(HAS_X86_64_V2)
            add_compile_options(-march=x86-64-v2)
        else()
            add_compile_options(-msse4.2 -mpopcnt)
        endif()
    endif()
    # LTO for cross-TU inlining on Release builds (only when toolchain supports IPO)
    option(ENABLE_LTO "Enable Link-Time Optimization" ON)
    if(ENABLE_LTO)
        include(CheckIPOSupported)
        check_ipo_supported(RESULT HAS_IPO OUTPUT IPO_ERR)
        if(HAS_IPO)
            set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE ON)
        endif()
    endif()
elseif(MSVC)
    add_compile_options(/O2)
endif()

include_directories(${CMAKE_JS_INC})
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

# Homebrew paths for macOS
if(APPLE)
    list(APPEND CMAKE_PREFIX_PATH "/opt/homebrew" "/usr/local")
endif()

# Find zstd (use IMPORTED_TARGET with pkg-config so macOS Homebrew / custom -L dirs link cleanly)
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(ZSTD QUIET IMPORTED_TARGET libzstd)
endif()
if(ZSTD_FOUND AND TARGET PkgConfig::ZSTD)
    set(ZSTD_LINK_TARGET PkgConfig::ZSTD)
    message(STATUS "Found zstd via pkg-config: ${ZSTD_VERSION}")
else()
    find_library(ZSTD_LIBRARIES NAMES zstd)
    find_path(ZSTD_INCLUDE_DIRS NAMES zstd.h)
    if(NOT ZSTD_LIBRARIES OR NOT ZSTD_INCLUDE_DIRS)
        message(FATAL_ERROR "zstd library and headers not found - install libzstd-dev (apt) or zstd (brew)")
    endif()
    set(ZSTD_LINK_TARGET ${ZSTD_LIBRARIES})
    message(STATUS "Found zstd: ${ZSTD_LIBRARIES} (headers: ${ZSTD_INCLUDE_DIRS})")
endif()

set(SOURCES
    src/addon.cpp
    src/ffor_encoder.cpp
    src/alp_encoder.cpp
    src/bool_rle_encoder.cpp
    src/string_encoder.cpp
)

add_library(${PROJECT_NAME} SHARED ${SOURCES} ${CMAKE_JS_SRC})

set_target_properties(${PROJECT_NAME} PROPERTIES PREFIX "" SUFFIX ".node")

target_include_directories(${PROJECT_NAME} PRIVATE
    ${CMAKE_JS_INC}
    ${ZSTD_INCLUDE_DIRS}
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(${PROJECT_NAME} ${CMAKE_JS_LIB} ${ZSTD_LINK_TARGET})

# node-addon-api headers
execute_process(
    COMMAND node -p "require('node-addon-api').include"
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    OUTPUT_VARIABLE NODE_ADDON_API_DIR
    RESULT_VARIABLE NODE_ADDON_API_RES
    OUTPUT_STRIP_TRAILING_WHITESPACE
)
if(NOT NODE_ADDON_API_RES EQUAL 0 OR NOT NODE_ADDON_API_DIR)
    message(FATAL_ERROR "Failed to locate node-addon-api include directory")
endif()
string(REPLACE "\"" "" NODE_ADDON_API_DIR "${NODE_ADDON_API_DIR}")
target_include_directories(${PROJECT_NAME} PRIVATE ${NODE_ADDON_API_DIR})

# [M15 fix] Do NOT disable C++ exceptions — our code throws std::runtime_error
# and node-addon-api will convert them to JS exceptions automatically.
target_compile_definitions(${PROJECT_NAME} PRIVATE NAPI_VERSION=8)
