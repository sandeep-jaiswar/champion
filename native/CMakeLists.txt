cmake_minimum_required(VERSION 3.24)
project(ChampionTradingLab LANGUAGES CXX)

enable_testing()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(FETCHCONTENT_QUIET FALSE)

include(FetchContent)

FetchContent_Declare(glfw GIT_REPOSITORY https://github.com/glfw/glfw.git GIT_TAG 3.4)
FetchContent_Declare(imgui GIT_REPOSITORY https://github.com/ocornut/imgui.git GIT_TAG v1.91.9b)
FetchContent_Declare(implot GIT_REPOSITORY https://github.com/epezent/implot.git GIT_TAG v0.17)
FetchContent_Declare(json GIT_REPOSITORY https://github.com/nlohmann/json.git GIT_TAG v3.11.3)
FetchContent_Declare(stb URL https://github.com/nothings/stb/archive/refs/heads/master.zip)
FetchContent_MakeAvailable(glfw imgui implot json stb)

add_library(imgui STATIC
    ${imgui_SOURCE_DIR}/imgui.cpp
    ${imgui_SOURCE_DIR}/imgui_draw.cpp
    ${imgui_SOURCE_DIR}/imgui_tables.cpp
    ${imgui_SOURCE_DIR}/imgui_widgets.cpp
    ${imgui_SOURCE_DIR}/backends/imgui_impl_glfw.cpp
    ${imgui_SOURCE_DIR}/backends/imgui_impl_opengl3.cpp
)
target_include_directories(imgui PUBLIC ${imgui_SOURCE_DIR} ${imgui_SOURCE_DIR}/backends)
target_link_libraries(imgui PUBLIC glfw OpenGL32)

add_library(implot STATIC
    ${implot_SOURCE_DIR}/implot.cpp
    ${implot_SOURCE_DIR}/implot_items.cpp
)
target_include_directories(implot PUBLIC ${implot_SOURCE_DIR} ${imgui_SOURCE_DIR})
target_link_libraries(implot PUBLIC imgui)

add_executable(champion_trading_lab WIN32
    src/main.cpp
    src/backtest_engine.cpp
)
target_include_directories(champion_trading_lab PRIVATE ${imgui_SOURCE_DIR} ${implot_SOURCE_DIR} ${json_SOURCE_DIR}/single_include ${stb_SOURCE_DIR})
target_link_libraries(champion_trading_lab PRIVATE implot imgui glfw OpenGL32 Winhttp)

add_executable(backtest_engine_test
    tests/backtest_engine_test.cpp
    src/backtest_engine.cpp
)
target_include_directories(backtest_engine_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_compile_options(backtest_engine_test PRIVATE /W4 /permissive- /utf-8 /EHsc)
add_test(NAME backtest_engine_test COMMAND backtest_engine_test)

if(MSVC)
    target_compile_options(champion_trading_lab PRIVATE /W4 /permissive- /utf-8 /EHsc)
else()
    target_compile_options(champion_trading_lab PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_custom_command(TARGET champion_trading_lab POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_directory
        ${CMAKE_CURRENT_SOURCE_DIR}/assets
        $<TARGET_FILE_DIR:champion_trading_lab>/assets
)
