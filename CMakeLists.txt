cmake_minimum_required(VERSION 4.0)
project(chat_server_cpp)

set(CMAKE_CXX_STANDARD 20)

find_package(nlohmann_json CONFIG REQUIRED)

add_executable(chat_server_cpp main.cpp)

target_link_libraries(chat_server_cpp PRIVATE nlohmann_json::nlohmann_json)
target_link_libraries(chat_server_cpp PRIVATE ws2_32)

