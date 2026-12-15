cmake_minimum_required(VERSION 3.25)

set(VCPKG_OVERLAY_TRIPLETS "${CMAKE_CURRENT_SOURCE_DIR}/triplets" CACHE STRING "")

option(NATS_ASIO_BUILD_TESTS "Build tests" ON)
option(NATS_ASIO_BUILD_SAMPLES "Build sample programs" ON)
option(NATS_ASIO_INSTALL "Generate install target" ON)

# vcpkg resolves manifest features during project(), so select optional
# dependencies before the toolchain performs manifest installation.
if(NATS_ASIO_BUILD_SAMPLES)
    list(APPEND VCPKG_MANIFEST_FEATURES samples)
endif()
if(NATS_ASIO_BUILD_TESTS)
    list(APPEND VCPKG_MANIFEST_FEATURES tests)
endif()
list(REMOVE_DUPLICATES VCPKG_MANIFEST_FEATURES)

project(nats_asio
    VERSION 0.1.0
    DESCRIPTION "Header-only C++ NATS client using standalone Asio"
    LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_program(CLANG_FORMAT_EXE NAMES "clang-format")

if(CLANG_FORMAT_EXE)
    # Restrict the dev-only format target to sources owned by this project.
    file(GLOB_RECURSE ALL_SOURCE_FILES
        LIST_DIRECTORIES false
        CONFIGURE_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/include/*.hpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/samples/*.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/samples/*.hpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp"
    )

    add_custom_target(format
        COMMAND ${CLANG_FORMAT_EXE} -i -style=file ${ALL_SOURCE_FILES}
        COMMENT "Formatting project files with clang-format..."
    )
else()
    message(WARNING "clang-format not found; 'format' target will not be available.")
endif()

find_package(fmt CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(simdjson CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)
find_package(asio CONFIG REQUIRED)
find_package(magic_enum CONFIG REQUIRED)
find_package(zstd CONFIG REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(libzip CONFIG REQUIRED)
find_path(CONCURRENTQUEUE_INCLUDE_DIR NAMES concurrentqueue/moodycamel/concurrentqueue.h REQUIRED)
find_path(GTL_INCLUDE_DIR NAMES gtl/lru_cache.hpp REQUIRED)
find_path(STRINGZILLA_INCLUDE_DIR NAMES stringzilla/stringzilla.hpp REQUIRED)

add_library(nats_asio INTERFACE)
add_library(nats_asio::nats_asio ALIAS nats_asio)

set(NATS_ASIO_HEADERS
    include/nats_asio/interface.hpp
    include/nats_asio/nats_asio.hpp
    include/nats_asio/compression.hpp
    include/nats_asio/decompression_reader.hpp
    include/nats_asio/http_reader.hpp
    include/nats_asio/input_reader.hpp
    include/nats_asio/multi_file_reader.hpp
    include/nats_asio/zip_extractor.hpp
)

target_sources(nats_asio INTERFACE
    FILE_SET HEADERS
    BASE_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/include
    FILES ${NATS_ASIO_HEADERS}
)

target_include_directories(nats_asio 
    INTERFACE
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${CONCURRENTQUEUE_INCLUDE_DIR}>
        $<BUILD_INTERFACE:${GTL_INCLUDE_DIR}>
        $<BUILD_INTERFACE:${STRINGZILLA_INCLUDE_DIR}>
        $<INSTALL_INTERFACE:include>
)

target_link_libraries(nats_asio
    INTERFACE
        fmt::fmt
        nlohmann_json::nlohmann_json
        simdjson::simdjson
        spdlog::spdlog
        asio::asio
        magic_enum::magic_enum
        zstd::libzstd
        OpenSSL::SSL
        ZLIB::ZLIB
        libzip::zip
)

target_compile_features(nats_asio INTERFACE cxx_std_23)

# Samples
if(NATS_ASIO_BUILD_SAMPLES)
    # mimalloc's lazy per-thread heap initialization has known, longstanding
    # data races under ThreadSanitizer that are internal to mimalloc itself
    # (see https://github.com/microsoft/mimalloc/issues/130 and #1230) -
    # reproduces with nothing but a handful of bare std::thread each doing
    # one allocation, unrelated to any code in this repo. Not something we
    # can fix here, and it drowns out any real race in nats_tool's own code
    # since TSan halts on the first one it sees, so CI turns this off for
    # the thread-sanitizer job specifically (ASan/UBSan don't hit it).
    option(NATS_ASIO_USE_MIMALLOC "Use mimalloc as nats_tool's global allocator" ON)

    find_package(cxxopts CONFIG REQUIRED)
    find_package(simdjson CONFIG REQUIRED)
    if(NATS_ASIO_USE_MIMALLOC)
        find_package(mimalloc CONFIG REQUIRED)
    endif()

    # zerialize is only used by nats_tool for binary format conversion.
    #
    # Using mrayva/zerialize (fork of colinator/zerialize) rather than
    # upstream: fixes a real exception-safety leak in json::RootSerializer,
    # which used to leak a yyjson_mut_doc on every failed deserialization
    # when translating any binary format to JSON (msgpack/cbor/flexbuffers/
    # zera -> json, i.e. nats_tool's grub/js_grub/js_fetch --format path
    # hitting malformed input) - see mrayva/zerialize@031ad92. Since then,
    # further UBSan/ASan findings (null-pointer memcpy/memcmp on empty
    # buffers in zera, OOB reads in the msgpack/CBOR parsers and Flex
    # string/key writer) were found and fixed upstream in the same fork -
    # see mrayva/zerialize@6bc63f4. Bumped again to acf46e4: json.hpp's
    # double_() handed non-finite doubles straight to yyjson_mut_real()
    # with no isfinite/isnan check, and yyjson_mut_write() (finish())
    # refuses to serialize *any* document containing a non-finite double
    # at all with no write flag passed, throwing std::runtime_error for
    # the whole document rather than just the one bad value. That broke
    # deserialize_to_json for every --format whenever the payload
    # contained Infinity/-Infinity/NaN, since all of them funnel through
    # zerialize::translate<JSON>() -- found via an actual end-to-end test
    # (Postgres row w/ Infinity floats -> pg_zerialize -> pgnats -> NATS ->
    # nats_tool), not proactively. Fixed upstream to write those as
    # "NaN"/"Infinity"/"-Infinity" strings, the same convention
    # pg_zerialize's own decoders already used. v1.2.0 (13f6383) also
    # added BSON and Ion backends, and bumped flatbuffers/msgpack-c pins.
    # All seven backends zerialize offers - msgpack/cbor/flexbuffers/zera/
    # bson/ion/beve - are wired in as --format choices; BEVE needs its own
    # explanation:
    # zerialize gates it behind ZERIALIZE_ENABLE_BEVE (default OFF) because
    # enabling it links glaze, which requires C++23 and would otherwise
    # force that standard on every consumer of the zerialize target
    # whether they use BEVE or not. This project bumped its own baseline
    # from C++20 to C++23 project-wide to take BEVE on deliberately (see
    # CMAKE_CXX_STANDARD/target_compile_features(nats_asio ...) above) -
    # verified with a from-scratch build + full test suite + a live
    # NATS pub/grub round trip before committing to the bump, since it
    # affects the whole ASIO-coroutine codebase, not just this glue code.
    #
    # e67ed82 fixes zerialize::translate() being O(n^2) in container size for
    # maps/arrays (operator[] re-scans its container from the start on every
    # call, for every protocol) - translate<JSON>() is exactly what
    # zerialize_json.hpp's deserialize_to_json() calls on every --format
    # --json message, across all 7 wire formats.
    #
    # fd4710e adds zerialize::expand_columnar()/collapse_columnar() - row
    # <-> columnar (SoA) shape conversion, format-agnostic like translate<>().
    # deserialize_to_json()'s new expand_columnar_records parameter
    # (nats_tool's --expand_columnar flag, grub/js_grub/js_fetch --json)
    # calls expand_columnar<JSON>() instead of translate<JSON>() when set, to
    # turn a columnar-shaped record - every top-level field an equal-length
    # array, e.g. pg_zerialize's rows_to_<fmt>_columnar() output - back into
    # a JSON array of per-row objects.
    #
    # b99bc1e: readers hardened against malformed input (nesting limit,
    # bounds/overflow fixes in every protocol, found by fuzzing), faster
    # msgpack/BEVE paths and columnar fixes, and zerialize's own pins bumped
    # (glaze v9.1.0, jsoncons v1.10.0, flatbuffers v26.12.11, yyjson 0.13.0,
    # msgpack-c c-7.0.2).
    set(ZERIALIZE_ENABLE_BEVE ON CACHE BOOL "Enable BEVE (via glaze) for nats_tool's --format" FORCE)
    # nats_tool uses none of zerialize's tensor backends; without these each fresh configure
    # downloads xtl, xsimd, xtensor and Eigen for nothing.
    set(ZERIALIZE_ENABLE_XTENSOR OFF CACHE BOOL "nats_tool does not use zerialize's xtensor backend" FORCE)
    set(ZERIALIZE_ENABLE_EIGEN OFF CACHE BOOL "nats_tool does not use zerialize's Eigen backend" FORCE)
    include(FetchContent)
    set(JSONCONS_BUILD_TESTS OFF CACHE BOOL "Disable jsoncons tests when vendored" FORCE)
    FetchContent_Declare(
        zerialize
        GIT_REPOSITORY https://github.com/mrayva/zerialize.git
        GIT_TAG        b99bc1e9dc0f8bbcf5a0d5881492c50a10ebd31a
    )
    FetchContent_MakeAvailable(zerialize)

    # Arrow is NOT a zerialize protocol (see pg_arrow's own README for why:
    # its physical layout - validity bitmaps, typed column buffers,
    # FlatBuffers-encoded IPC framing - doesn't fit zerialize's per-value
    # Writer interface), so --format arrow's decode path (arrow_json.hpp)
    # links the real libarrow C++ library directly instead of going through
    # zerialize at all. Optional/gated the same way ZERIALIZE_ENABLE_BEVE
    # is: not every machine building nats_tool will have libarrow-dev
    # installed (apt.arrow.apache.org; this project uses the system
    # package, like pg_arrow does, not a vendored copy - Arrow is too large
    # to vendor the way the smaller header-only zerialize deps are).
    # Defaults ON since it's confirmed available in this dev environment;
    # flip to OFF with -DNATS_ASIO_ENABLE_ARROW=OFF where it isn't.
    # Decode-only, matching pg_arrow's own columnar-batch-only design -
    # there's no "pub --format arrow" encode path, since rows_to_arrow()
    # is a SQL-side batch construct nats_tool's line/json/csv input model
    # has no natural equivalent of.
    option(NATS_ASIO_ENABLE_ARROW "Enable --format arrow decode support in nats_tool (requires libarrow-dev)" ON)
    if(NATS_ASIO_ENABLE_ARROW)
        # See cmake/unofficial-utf8procConfig.cmake's own comment: Arrow's
        # ArrowConfig.cmake transitively needs a package named
        # "unofficial-utf8proc" under vcpkg's toolchain, and the actual
        # vcpkg utf8proc port's modern target collides with Arrow's own
        # compatibility shim for it - this shim resolves that against the
        # system libutf8proc-dev package instead (confirmed via an actual
        # failed configure first, not guessed preemptively).
        list(APPEND CMAKE_PREFIX_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
        find_package(Arrow CONFIG REQUIRED)
    endif()

    add_executable(nats_tool samples/nats_tool.cpp)
    target_link_libraries(nats_tool
        PRIVATE
            nats_asio::nats_asio
            cxxopts::cxxopts
            simdjson::simdjson
            zerialize
            nlohmann_json::nlohmann_json
            $<IF:$<TARGET_EXISTS:zstd::libzstd_shared>,zstd::libzstd_shared,zstd::libzstd_static>
    )
    target_compile_definitions(nats_tool PRIVATE FLATBUFFERS_LOCALE_INDEPENDENT=0)
    if(NATS_ASIO_USE_MIMALLOC)
        target_link_libraries(nats_tool PRIVATE mimalloc)
        target_compile_definitions(nats_tool PRIVATE NATS_TOOL_USE_MIMALLOC)
    endif()
    if(NATS_ASIO_ENABLE_ARROW)
        target_link_libraries(nats_tool PRIVATE Arrow::arrow_shared)
        target_compile_definitions(nats_tool PRIVATE NATS_TOOL_HAS_ARROW)
        # libarrow.so pulls in the system libprotobuf.so.32, which itself
        # has undefined refs to CXXABI_1.3.15 symbols that DO exist in the
        # system libstdc++.so.6 (verified via objdump -T) but only get
        # resolved at runtime by the dynamic loader. Binutils ld 2.45+
        # checks transitively-loaded shared libs' undefined symbols at
        # link time by default and fails here even though the runtime
        # load is fine - this restores the traditional (and correct for
        # this case) behavior of deferring that resolution to runtime.
        target_link_options(nats_tool PRIVATE "-Wl,--allow-shlib-undefined")
    endif()

    set_target_properties(nats_tool PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
    )
endif()

# Tests
if(NATS_ASIO_BUILD_TESTS)
    enable_testing()
    find_package(GTest CONFIG REQUIRED)
    
    add_executable(parser_test
        tests/check1.cpp
        tests/check2.cpp
        tests/connection_regression.cpp
        tests/tls_regression.cpp
    )
    target_include_directories(parser_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/samples
        ${CMAKE_CURRENT_SOURCE_DIR}/samples/include
    )
    target_link_libraries(parser_test
        PRIVATE
            nats_asio::nats_asio
            GTest::gtest_main
            GTest::gmock_main
    )
    
    # message_output.hpp pulls in zerialize_json.hpp (and so zerialize),
    # which is only fetched/available when samples are built - keep its
    # tests in a separate TU added conditionally, rather than requiring
    # zerialize for the BUILD_SAMPLES=OFF/BUILD_TESTS=ON combination.
    if(TARGET nats_tool)
        target_sources(parser_test PRIVATE tests/message_output_test.cpp)
        target_link_libraries(parser_test PRIVATE zerialize nlohmann_json::nlohmann_json)
        target_compile_definitions(parser_test PRIVATE FLATBUFFERS_LOCALE_INDEPENDENT=0)
        # NATS_ASIO_ENABLE_ARROW is only set at all when the samples block
        # above ran (this whole if(TARGET nats_tool) block already implies
        # that), so this mirrors nats_tool's own conditional Arrow linkage
        # for message_output_test.cpp's --format arrow tests.
        if(NATS_ASIO_ENABLE_ARROW)
            target_link_libraries(parser_test PRIVATE Arrow::arrow_shared)
            target_compile_definitions(parser_test PRIVATE NATS_TOOL_HAS_ARROW)
            target_link_options(parser_test PRIVATE "-Wl,--allow-shlib-undefined")
        endif()
    endif()

    # string_utils.hpp pulls in inja (template rendering), which - like
    # zerialize above - is only available when samples are built (vcpkg.json's
    # "samples" feature). Same treatment: its own TU, added conditionally.
    if(TARGET nats_tool)
        target_sources(parser_test PRIVATE tests/string_utils_test.cpp)
    endif()

    set_target_properties(parser_test PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/tests
    )

    add_test(NAME parser_test COMMAND parser_test)

    add_executable(public_headers_test tests/public_headers.cpp)
    target_link_libraries(public_headers_test PRIVATE nats_asio::nats_asio)
    set_target_properties(public_headers_test PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/tests
    )
    add_test(NAME public_headers_test COMMAND public_headers_test)

    # Cluster failover and TLS against nats-server processes the test starts, kills and
    # restarts itself. Needs NATS_SERVER_BIN=<nats-server binary>; skips without it.
    add_executable(server_topology_test tests/server_topology_test.cpp)
    target_link_libraries(server_topology_test PRIVATE nats_asio::nats_asio GTest::gtest_main)
    set_target_properties(server_topology_test PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/tests
    )
    add_test(NAME server_topology_test COMMAND server_topology_test)
    set_tests_properties(server_topology_test PROPERTIES
        LABELS "integration"
        TIMEOUT 300
    )

    # Regression tests that need a real nats-server rather than the fake
    # protocol server the tests above use (JetStream ack/nak timing isn't
    # worth faking). Skips (not fails) when no server is reachable.
    add_executable(live_server_regression tests/live_server_regression.cpp)
    target_include_directories(live_server_regression PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/samples/include)
    target_link_libraries(live_server_regression PRIVATE nats_asio::nats_asio)
    set_target_properties(live_server_regression PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/tests
    )
    add_test(NAME live_server_regression COMMAND live_server_regression)
    # Above the sum of run_case's per-case limits (nine 20 s cases plus one 240 s case), so a
    # slow sanitizer run fails with the case's own "hit the limit" line, not a ctest kill.
    set_tests_properties(live_server_regression PROPERTIES
        LABELS "integration"
        SKIP_RETURN_CODE 125
        TIMEOUT 600
    )

    if(TARGET nats_tool)
        add_test(
            NAME nats_tool_cli_validation
            COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/tests/nats_tool_cli_validation.sh
                    $<TARGET_FILE:nats_tool>
        )

        # Drives nats_tool's 16 CLI modes against a real nats-server (JetStream/KV
        # behavior isn't worth faking). Skips (not fails) when no server is
        # reachable, so it doesn't break `ctest` for anyone without one running.
        add_test(
            NAME nats_tool_integration
            COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/tests/nats_tool_integration.sh
                    $<TARGET_FILE:nats_tool>
        )
        set_tests_properties(nats_tool_integration PROPERTIES
            LABELS "integration"
            SKIP_RETURN_CODE 125
            TIMEOUT 300
        )
    endif()
endif()

# Installation (same as before)
if(NATS_ASIO_INSTALL)
    include(GNUInstallDirs)
    include(CMakePackageConfigHelpers)
    
    install(TARGETS nats_asio
        EXPORT nats_asio-targets
        FILE_SET HEADERS
        INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    )
    
    install(EXPORT nats_asio-targets
        FILE nats_asio-targets.cmake
        NAMESPACE nats_asio::
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/nats_asio
    )
    
    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/nats_asio-config-version.cmake"
        VERSION ${PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
    )
    
    configure_package_config_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/nats_asio-config.cmake.in"
        "${CMAKE_CURRENT_BINARY_DIR}/nats_asio-config.cmake"
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/nats_asio
    )
    
    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/nats_asio-config.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/nats_asio-config-version.cmake"
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/nats_asio
    )
endif()

if(NATS_ASIO_BUILD_TESTS AND NATS_ASIO_INSTALL)
    set(NATS_ASIO_CONSUMER_DEPENDENCY_PREFIX "")
    if(DEFINED VCPKG_INSTALLED_DIR AND DEFINED VCPKG_TARGET_TRIPLET)
        set(NATS_ASIO_CONSUMER_DEPENDENCY_PREFIX
            "${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}")
    endif()
    add_test(
        NAME installed_package_consumer
        COMMAND ${CMAKE_COMMAND}
            -DPROJECT_BUILD_DIR=${CMAKE_BINARY_DIR}
            -DCONSUMER_SOURCE_DIR=${CMAKE_CURRENT_SOURCE_DIR}/tests/install_consumer
            -DTEST_ROOT=${CMAKE_BINARY_DIR}/installed-package-test
            -DDEPENDENCY_PREFIX=${NATS_ASIO_CONSUMER_DEPENDENCY_PREFIX}
            -DINSTALL_CMAKE_DIR=${CMAKE_INSTALL_LIBDIR}/cmake/nats_asio
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_installed_consumer.cmake
    )
endif()
