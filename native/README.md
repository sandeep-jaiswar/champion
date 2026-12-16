# Champion Trading Lab — native Windows app

Native read-only trading workspace built with C++20, Dear ImGui, ImPlot, GLFW,
OpenGL, and ClickHouse HTTP queries. There is no login, broker, or mutation
workflow.

## Build

Requires CMake 3.24+, the Visual Studio C++ workload, and the Windows 10/11
SDK. From an ordinary PowerShell session, initialize the MSVC environment
before configuring or building so `windows.h` and the SDK libraries are on the
compiler search path:

```powershell
$vcvars = 'C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat'
cmd /S /C "call `"$vcvars`" && cmake -S native -B native/build -G Ninja"
cmd /S /C "call `"$vcvars`" && cmake --build native/build --config Release"
native/build/champion_trading_lab.exe
```

Alternatively, run the commands from the **x64 Native Tools Command Prompt for
VS 2022**. If Visual Studio is installed under a different edition or path,
update `$vcvars` accordingly.

Dependencies are fetched by CMake. The app honors `CHAMPION_CLICKHOUSE_URL`.
If it is unset, it discovers the current Ubuntu WSL2 address and uses port
8123, falling back to `http://127.0.0.1:8123/` for a native/local ClickHouse.

Phase 1 includes real-data loading, operational states, workspace navigation,
watchlist selection, ImPlot OHLC/volume rendering, and an icon. Later phases
will add background query cancellation, full crosshair/zoom controls, strategy
visuals, and research tables.
