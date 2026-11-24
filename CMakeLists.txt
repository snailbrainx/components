# Copyright (C) 2026 The Xaya developers
# Distributed under the MIT software license, see the accompanying
# file COPYING or http://www.opensource.org/licenses/mit-license.php.

cmake_minimum_required (VERSION 3.16)

# This directory is intended to be usable both as part of a parent project
# (via add_subdirectory) and as a standalone development checkout.
if (CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project (xaya-components LANGUAGES CXX)

  set (CMAKE_CXX_STANDARD 17)
  set (CMAKE_CXX_STANDARD_REQUIRED ON)
  set (CMAKE_CXX_EXTENSIONS OFF)

  add_compile_options (-Wall -Werror -pedantic)
  add_compile_definitions (GLOG_NO_ABBREVIATED_SEVERITIES)

  enable_testing ()
endif ()

option (XAYACOMPONENTS_BUILD_TESTS "Build tests for xaya-components" ON)

find_package (PkgConfig REQUIRED)

# Avoid clashing with imported targets that a parent project may already
# have defined.
if (TARGET PkgConfig::XAYAGAME)
  set (XAYACOMPONENTS_XAYAGAME PkgConfig::XAYAGAME)
else ()
  pkg_check_modules (XAYACOMPONENTS_XAYAGAME REQUIRED IMPORTED_TARGET
                      libxayagame)
  set (XAYACOMPONENTS_XAYAGAME PkgConfig::XAYACOMPONENTS_XAYAGAME)
endif ()

if (TARGET PkgConfig::MYPP)
  set (XAYACOMPONENTS_MYPP PkgConfig::MYPP)
else ()
  pkg_check_modules (XAYACOMPONENTS_MYPP REQUIRED IMPORTED_TARGET mypp)
  set (XAYACOMPONENTS_MYPP PkgConfig::XAYACOMPONENTS_MYPP)
endif ()

add_library (xayacomponents STATIC
  archival.cpp
)
target_include_directories (xayacomponents PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/..>
)
target_compile_features (xayacomponents PUBLIC cxx_std_17)
target_compile_options (xayacomponents PRIVATE -Wall -Werror -pedantic)
target_link_libraries (xayacomponents
  PUBLIC
    ${XAYACOMPONENTS_XAYAGAME}
    ${XAYACOMPONENTS_MYPP}
)

if (XAYACOMPONENTS_BUILD_TESTS)
  if (TARGET PkgConfig::GTEST)
    set (XAYACOMPONENTS_GTEST PkgConfig::GTEST)
  else ()
    pkg_check_modules (XAYACOMPONENTS_GTEST REQUIRED IMPORTED_TARGET
                        gmock gtest_main)
    set (XAYACOMPONENTS_GTEST PkgConfig::XAYACOMPONENTS_GTEST)
  endif ()

  add_executable (xayacomponents_tests
    archival_tests.cpp
  )
  target_compile_features (xayacomponents_tests PRIVATE cxx_std_17)
  target_compile_options (xayacomponents_tests PRIVATE
    -Wall -Werror -pedantic)
  target_link_libraries (xayacomponents_tests
    xayacomponents
    ${XAYACOMPONENTS_GTEST}
  )

  add_test (NAME xayacomponents_tests COMMAND xayacomponents_tests)
  set_tests_properties (xayacomponents_tests PROPERTIES
    RESOURCE_LOCK mysql)
endif ()
