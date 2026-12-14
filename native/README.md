# Champion Trading Lab — native Windows app

Native read-only trading workspace built with C++20, Dear ImGui, ImPlot, GLFW,
OpenGL, and ClickHouse HTTP queries. There is no login, broker, or mutation
workflow.

## Build

Requires CMake 3.24+ and a Visual Studio C++ toolchain:

```powershell
cmake -S native -B native/build -G "Visual Studio 17 2022" -A x64
cmake --build native/build --config Release
native/build/Release/champion_trading_lab.exe
```

Dependencies are fetched by CMake. The default ClickHouse endpoint is
`http://127.0.0.1:8123/`; override it with `CHAMPION_CLICKHOUSE_URL`.

Phase 1 includes real-data loading, operational states, workspace navigation,
watchlist selection, ImPlot OHLC/volume rendering, and an icon. Later phases
will add background query cancellation, full crosshair/zoom controls, strategy
visuals, and research tables.
