add_executable(
    paimon_cpp_pk_upsert_bench
    src/pk_upsert_benchmark.cpp
)

target_compile_features(paimon_cpp_pk_upsert_bench PRIVATE cxx_std_17)

set(PAIMON_CPP_DEPS_ROOT ${CMAKE_BINARY_DIR}/external/paimon-cpp)

target_include_directories(
    paimon_cpp_pk_upsert_bench
    PRIVATE
    ${CMAKE_SOURCE_DIR}/external/paimon-cpp/include
    ${CMAKE_SOURCE_DIR}/external/paimon-cpp/src
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/include
)
target_link_libraries(
    paimon_cpp_pk_upsert_bench
    PRIVATE
    paimon_shared
    paimon_avro_file_format_shared
    paimon_parquet_file_format_shared
    paimon_local_file_system_shared
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/lib/libparquet.a
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/lib/libarrow_dataset.a
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/lib/libarrow_acero.a
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/lib/libarrow.a
    ${PAIMON_CPP_DEPS_ROOT}/arrow_ep-install/lib/libarrow_bundled_dependencies.a
    ${PAIMON_CPP_DEPS_ROOT}/zstd_ep-install/lib/libzstd.a
    ${PAIMON_CPP_DEPS_ROOT}/snappy_ep-install/lib/libsnappy.a
    ${PAIMON_CPP_DEPS_ROOT}/lz4_ep-install/lib/liblz4.a
    ${PAIMON_CPP_DEPS_ROOT}/zlib_ep-install/lib/libz.a
)

target_link_options(paimon_cpp_pk_upsert_bench PRIVATE -Wl,--no-as-needed)
