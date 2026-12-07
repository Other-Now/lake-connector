cmake_minimum_required(VERSION 3.20)
project(lake_connector CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
add_compile_options(-Wall -Wextra -Wno-unused-parameter -Wno-missing-field-initializers)

# Arrow + Parquet C++ come from the pyarrow wheel (headers and shared libraries ship inside it), so no
# system Arrow install is needed:  -DPYARROW_DIR=$(python -c "import pyarrow;print(pyarrow.__path__[0])")
if(NOT PYARROW_DIR)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  execute_process(COMMAND ${Python3_EXECUTABLE} -c "import pyarrow;print(pyarrow.__path__[0])"
                  OUTPUT_VARIABLE PYARROW_DIR OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
endif()
file(GLOB ARROW_SO "${PYARROW_DIR}/libarrow.so.[0-9]*")
file(GLOB PARQUET_SO "${PYARROW_DIR}/libparquet.so.[0-9]*")
if(NOT ARROW_SO OR NOT PARQUET_SO)
  message(FATAL_ERROR "libarrow/libparquet not found in ${PYARROW_DIR}")
endif()
message(STATUS "Arrow from pyarrow: ${ARROW_SO}")

find_package(ZLIB REQUIRED)
find_package(Threads REQUIRED)

add_library(lake STATIC
  src/avro.cpp src/lake.cpp src/http.cpp src/iceberg.cpp src/iceberg_write.cpp src/delta.cpp src/parquet_io.cpp)
target_include_directories(lake PUBLIC src third_party)
target_include_directories(lake SYSTEM PUBLIC ${PYARROW_DIR}/include)
target_link_libraries(lake PUBLIC ${PARQUET_SO} ${ARROW_SO} ZLIB::ZLIB Threads::Threads)
# pyarrow is built with the new libstdc++ ABI; make sure we match it.
target_compile_definitions(lake PUBLIC _GLIBCXX_USE_CXX11_ABI=1)
set(CMAKE_BUILD_RPATH ${PYARROW_DIR})

add_executable(lakecat tools/lakecat.cpp)
target_link_libraries(lakecat lake)

# nano-rdbms's engine (vendored in engine/, see engine/README.md) + the external-table glue
file(GLOB ENGINE_SRC engine/*.cpp)
add_library(engine STATIC ${ENGINE_SRC})
target_include_directories(engine PUBLIC engine)
target_link_libraries(engine PUBLIC lake)

add_executable(lakesql tools/lakesql.cpp)
target_link_libraries(lakesql engine)

add_executable(lake_tests tests/test_main.cpp)
target_link_libraries(lake_tests lake)

enable_testing()
add_test(NAME unit COMMAND lake_tests)
