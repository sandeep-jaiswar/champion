#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <winhttp.h>

#undef min
#undef max

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <GLFW/glfw3.h>
#include <imgui.h>
#include <backends/imgui_impl_glfw.h>
#include <backends/imgui_impl_opengl3.h>
#include <implot.h>
#include <nlohmann/json.hpp>

#define STB_IMAGE_IMPLEMENTATION
#include <stb_image.h>

using json = nlohmann::json;

namespace {

struct Bar {
    std::string date;
    double open{};
    double high{};
    double low{};
    double close{};
    double volume{};
};

struct Trade {
    std::string entry_date;
    std::string exit_date;
    double entry_price{};
    double exit_price{};
    double return_pct{};
};

struct ResearchEvent {
    std::string date;
    std::string type;
    std::string detail;
};

enum class DataState { Loading, Ready, NoData, Error, Maintenance };
enum class Screen { Overview, Chart, Backtest, Trades, Research, Diagnostics };

struct QueryResult {
    bool ok{false};
    std::string error;
    std::vector<Bar> bars;
    std::vector<ResearchEvent> events;
};

struct AppState {
    Screen screen{Screen::Overview};
    DataState data_state{DataState::Loading};
    std::string symbol{"RELIANCE"};
    std::string error_message;
    std::vector<Bar> bars;
    std::vector<ResearchEvent> events;
    std::future<QueryResult> pending;
    std::uint64_t request_id{0};
    int fast{9};
    int slow{21};
    std::string last_query_error;
};

bool maintenance_enabled() {
    if (const char* value = std::getenv("CHAMPION_MAINTENANCE")) {
        return std::string_view(value) == "1" || std::string_view(value) == "true";
    }
    return false;
}

std::string sql_identifier(const char* name, const char* fallback) {
    const std::string value = std::getenv(name) ? std::getenv(name) : fallback;
    if (value.empty() || !std::all_of(value.begin(), value.end(), [](unsigned char c) { return std::isalnum(c) || c == '_'; })) return fallback;
    return value;
}

std::string sql_literal(std::string value) {
    std::string escaped;
    escaped.reserve(value.size() + 4);
    for (const char c : value) {
        if (c == '\'') escaped += "''";
        else escaped += c;
    }
    return escaped;
}

std::vector<Trade> crossover_trades(const std::vector<Bar>& bars, int fast_window, int slow_window) {
    std::vector<Trade> trades;
    if (bars.size() < 2 || fast_window >= slow_window) return trades;
    bool in_position = false;
    Trade open;
    for (std::size_t i = 1; i < bars.size(); ++i) {
        const auto average = [&](std::size_t window, std::size_t index) {
            const std::size_t begin = index >= window ? index - window + 1 : 0;
            double total = 0.0;
            for (std::size_t j = begin; j <= index; ++j) total += bars[j].close;
            return total / static_cast<double>(index - begin + 1);
        };
        const double fast_previous = average(static_cast<std::size_t>(fast_window), i - 1);
        const double slow_previous = average(static_cast<std::size_t>(slow_window), i - 1);
        const double fast_current = average(static_cast<std::size_t>(fast_window), i);
        const double slow_current = average(static_cast<std::size_t>(slow_window), i);
        if (!in_position && fast_previous <= slow_previous && fast_current > slow_current) {
            open = {bars[i].date, {}, bars[i].close, 0.0, 0.0};
            in_position = true;
        } else if (in_position && fast_previous >= slow_previous && fast_current < slow_current) {
            open.exit_date = bars[i].date;
            open.exit_price = bars[i].close;
            open.return_pct = open.exit_price / open.entry_price - 1.0;
            trades.push_back(open);
            in_position = false;
        }
    }
    if (in_position) {
        open.exit_date = bars.back().date;
        open.exit_price = bars.back().close;
        open.return_pct = open.exit_price / open.entry_price - 1.0;
        trades.push_back(open);
    }
    return trades;
}

std::string endpoint() {
    if (const char* value = std::getenv("CHAMPION_CLICKHOUSE_URL")) return value;
    return "http://127.0.0.1:8123/";
}

std::wstring wide(std::string_view value) {
    if (value.empty()) return {};
    const int size = MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), nullptr, 0);
    std::wstring result(size, L'\0');
    MultiByteToWideChar(CP_UTF8, 0, value.data(), static_cast<int>(value.size()), result.data(), size);
    return result;
}

std::string clickhouse_query(const std::string& query) {
    const auto url = wide(endpoint());
    URL_COMPONENTS parts{};
    parts.dwStructSize = sizeof(parts);
    wchar_t host[256]{};
    wchar_t path[2048]{};
    parts.lpszHostName = host;
    parts.dwHostNameLength = 256;
    parts.lpszUrlPath = path;
    parts.dwUrlPathLength = 2048;
    if (!WinHttpCrackUrl(url.c_str(), 0, 0, &parts)) throw std::runtime_error("Invalid ClickHouse URL");

    HINTERNET session = WinHttpOpen(L"ChampionTradingLab/1.0", WINHTTP_ACCESS_TYPE_NO_PROXY, nullptr, nullptr, 0);
    if (!session) throw std::runtime_error("WinHTTP session failed");
    HINTERNET connection = WinHttpConnect(session, host, parts.nPort, 0);
    HINTERNET request = connection ? WinHttpOpenRequest(connection, L"POST", path, nullptr, nullptr, nullptr, parts.nScheme == INTERNET_SCHEME_HTTPS ? WINHTTP_FLAG_SECURE : 0) : nullptr;
    const std::wstring content_type = L"Content-Type: text/plain; charset=utf-8\r\n";
    BOOL sent = request && WinHttpSendRequest(request, content_type.c_str(), static_cast<DWORD>(-1), const_cast<char*>(query.data()), static_cast<DWORD>(query.size()), static_cast<DWORD>(query.size()), 0);
    if (sent) sent = WinHttpReceiveResponse(request, nullptr);
    if (!sent) {
        if (request) WinHttpCloseHandle(request);
        if (connection) WinHttpCloseHandle(connection);
        WinHttpCloseHandle(session);
        throw std::runtime_error("ClickHouse request failed");
    }
    std::string body;
    DWORD available = 0;
    do {
        if (!WinHttpQueryDataAvailable(request, &available) || available == 0) break;
        std::string chunk(available, '\0');
        DWORD read = 0;
        if (!WinHttpReadData(request, chunk.data(), available, &read)) break;
        body.append(chunk.data(), read);
    } while (available > 0);
    WinHttpCloseHandle(request);
    WinHttpCloseHandle(connection);
    WinHttpCloseHandle(session);
    return body;
}

QueryResult load_bars(std::string symbol) {
    QueryResult result;
    try {
        std::ostringstream sql;
        sql << "SELECT TradDt, OpnPric, HghPric, LwPric, ClsPric, TtlTradgVol "
               "FROM " << sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion") << ".normalized_equity_ohlc FINAL WHERE TckrSymb = '"
            << sql_literal(symbol) << "' AND SctySrs IN ('EQ','BE') AND TradDt >= today() - INTERVAL 365 DAY "
               "ORDER BY TradDt ASC FORMAT JSONEachRow";
        const auto body = clickhouse_query(sql.str());
        std::istringstream lines(body);
        for (std::string line; std::getline(lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            const Bar bar{row.value("TradDt", ""), row.value("OpnPric", 0.0), row.value("HghPric", 0.0), row.value("LwPric", 0.0), row.value("ClsPric", 0.0), row.value("TtlTradgVol", 0.0)};
            if (bar.date.empty() || !std::isfinite(bar.open) || !std::isfinite(bar.high) || !std::isfinite(bar.low) || !std::isfinite(bar.close) || !std::isfinite(bar.volume) || bar.open <= 0.0 || bar.high <= 0.0 || bar.low <= 0.0 || bar.close <= 0.0 || bar.high < bar.low || bar.volume < 0.0) continue;
            result.bars.push_back(bar);
        }
        const auto database = sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion");
        const auto safe_symbol = sql_literal(symbol);
        const auto corporate_sql = "SELECT ex_date, action_type, purpose FROM " + database + ".corporate_actions FINAL WHERE symbol = '" + safe_symbol + "' ORDER BY ex_date DESC LIMIT 100 FORMAT JSONEachRow";
        std::istringstream corporate_lines(clickhouse_query(corporate_sql));
        for (std::string line; std::getline(corporate_lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            result.events.push_back({row.value("ex_date", ""), row.value("action_type", "CORPORATE ACTION"), row.value("purpose", "")});
        }
        const auto deals_sql = "SELECT deal_date, deal_type, client_name, quantity, avg_price FROM " + database + ".bulk_block_deals FINAL WHERE symbol = '" + safe_symbol + "' ORDER BY deal_date DESC LIMIT 100 FORMAT JSONEachRow";
        std::istringstream deal_lines(clickhouse_query(deals_sql));
        for (std::string line; std::getline(deal_lines, line);) {
            if (line.empty()) continue;
            const auto row = json::parse(line);
            const auto client = row.value("client_name", "");
            const auto quantity = row.value("quantity", 0LL);
            const auto price = row.value("avg_price", 0.0);
            result.events.push_back({row.value("deal_date", ""), row.value("deal_type", "DEAL"), client + "  qty " + std::to_string(quantity) + "  avg " + std::to_string(price)});
        }
        result.ok = true;
    } catch (const std::exception& error) {
        result.error = error.what();
    }
    return result;
}

void request_symbol(AppState& state, std::string symbol) {
    if (symbol.empty()) return;
    state.symbol = std::move(symbol);
    if (maintenance_enabled()) {
        state.data_state = DataState::Maintenance;
        state.bars.clear();
        return;
    }
    state.data_state = DataState::Loading;
    state.error_message.clear();
    ++state.request_id;
    state.pending = std::async(std::launch::async, [symbol = state.symbol] { return load_bars(symbol); });
}

void poll_request(AppState& state) {
    if (!state.pending.valid() || state.data_state != DataState::Loading) return;
    if (state.pending.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) return;
    auto result = state.pending.get();
    if (!result.ok) {
        state.data_state = DataState::Error;
        state.error_message = result.error;
    } else if (result.bars.empty()) {
        state.data_state = DataState::NoData;
        state.bars.clear();
    } else {
        state.data_state = DataState::Ready;
        state.bars = std::move(result.bars);
        state.events = std::move(result.events);
    }
}

const char* state_name(DataState state) {
    switch (state) {
        case DataState::Loading: return "LOADING";
        case DataState::Ready: return "DB LINKED";
        case DataState::NoData: return "NO DATA";
        case DataState::Error: return "ERROR";
        case DataState::Maintenance: return "MAINTENANCE";
    }
    return "UNKNOWN";
}

void draw_ohlc(const std::vector<Bar>& bars, int fast_window, int slow_window) {
    if (bars.empty() || !ImPlot::BeginPlot("##ohlc", ImVec2(-1, 470))) return;
    ImPlot::SetupAxes("Date", "Price", ImPlotAxisFlags_NoHighlight, ImPlotAxisFlags_AutoFit);
    const double width = 0.65;
    std::vector<double> x(bars.size());
    std::vector<double> fast(bars.size());
    std::vector<double> slow(bars.size());
    for (std::size_t i = 0; i < bars.size(); ++i) {
        x[i] = static_cast<double>(i);
        const auto average = [&](std::size_t window) {
            const std::size_t begin = i >= window ? i - window + 1 : 0;
            double total = 0.0;
            for (std::size_t j = begin; j <= i; ++j) total += bars[j].close;
            return total / static_cast<double>(i - begin + 1);
        };
        fast[i] = average(static_cast<std::size_t>(fast_window));
        slow[i] = average(static_cast<std::size_t>(slow_window));
    }
    for (std::size_t i = 0; i < bars.size(); ++i) {
        const auto& bar = bars[i];
        const ImVec2 high = ImPlot::PlotToPixels(static_cast<double>(i), bar.high);
        const ImVec2 low = ImPlot::PlotToPixels(static_cast<double>(i), bar.low);
        const ImVec2 open = ImPlot::PlotToPixels(static_cast<double>(i) - width, bar.open);
        const ImVec2 close = ImPlot::PlotToPixels(static_cast<double>(i) + width, bar.close);
        const ImU32 tint = bar.close >= bar.open ? IM_COL32(40, 210, 160, 255) : IM_COL32(240, 80, 105, 255);
        auto* draw = ImPlot::GetPlotDrawList();
        draw->AddLine(high, low, tint, 1.0f);
        draw->AddRectFilled(ImVec2(std::min(open.x, close.x), std::min(open.y, close.y)), ImVec2(std::max(open.x, close.x), std::max(open.y, close.y)), tint);
    }
    ImPlot::PlotLine("Fast MA", x.data(), fast.data(), static_cast<int>(fast.size()));
    ImPlot::PlotLine("Slow MA", x.data(), slow.data(), static_cast<int>(slow.size()));
    if (ImPlot::IsPlotHovered()) {
        const double cursor = ImPlot::GetPlotMousePos().x;
        const auto index = static_cast<std::size_t>(std::clamp(cursor, 0.0, static_cast<double>(bars.size() - 1)));
        ImPlot::PlotInfLines("##crosshair", &cursor, 1);
        ImGui::BeginTooltip();
        ImGui::Text("%s", bars[index].date.c_str());
        ImGui::Text("O %.2f  H %.2f  L %.2f  C %.2f", bars[index].open, bars[index].high, bars[index].low, bars[index].close);
        ImGui::Text("Volume %.0f", bars[index].volume);
        ImGui::EndTooltip();
    }
    ImPlot::EndPlot();
    if (ImPlot::BeginPlot("##volume", ImVec2(-1, 150))) {
        ImPlot::SetupAxes("Date", "Volume", ImPlotAxisFlags_NoHighlight, ImPlotAxisFlags_AutoFit);
        std::vector<double> volume(bars.size());
        for (std::size_t i = 0; i < bars.size(); ++i) volume[i] = bars[i].volume;
        ImPlot::PlotBars("Volume", x.data(), volume.data(), static_cast<int>(volume.size()), 0.7);
        ImPlot::EndPlot();
    }
}

void draw_status(AppState& state) {
    const char* title = state.data_state == DataState::Loading ? "LOADING DATA" : state.data_state == DataState::NoData ? "NO DATA FOUND" : state.data_state == DataState::Maintenance ? "MAINTENANCE" : "DATA CONNECTION ERROR";
    const ImVec4 tint = state.data_state == DataState::NoData ? ImVec4(1.0f, 0.72f, 0.2f, 1.0f) : ImVec4(1.0f, 0.35f, 0.45f, 1.0f);
    ImGui::SetCursorPos(ImVec2(ImGui::GetContentRegionAvail().x * 0.08f, 120));
    ImGui::BeginChild("##state", ImVec2(-1, 230), false);
    ImGui::TextColored(tint, "%s", title);
    ImGui::Spacing();
    ImGui::TextWrapped("%s", state.data_state == DataState::Loading ? "Querying ClickHouse..." : state.data_state == DataState::NoData ? "No real OHLC rows exist for this symbol and date range." : state.data_state == DataState::Maintenance ? "The workspace is disabled by the maintenance flag." : state.error_message.c_str());
    ImGui::Spacing();
    if (state.data_state != DataState::Loading && state.data_state != DataState::Maintenance && ImGui::Button("Retry")) request_symbol(state, state.symbol);
    ImGui::EndChild();
}

void draw_screen(AppState& state) {
    if (state.data_state != DataState::Ready) {
        draw_status(state);
        return;
    }
    ImGui::Text("%s  |  %zu real bars", state.symbol.c_str(), state.bars.size());
    if (state.screen == Screen::Chart || state.screen == Screen::Overview || state.screen == Screen::Backtest) draw_ohlc(state.bars, state.fast, state.slow);
    if (state.screen == Screen::Backtest) {
        ImGui::SeparatorText("BACKTEST PARAMETERS");
        ImGui::SliderInt("Fast MA", &state.fast, 3, 30);
        ImGui::SliderInt("Slow MA", &state.slow, state.fast + 1, 80);
        const auto trades = crossover_trades(state.bars, state.fast, state.slow);
        double compounded = 1.0;
        for (const auto& trade : trades) compounded *= 1.0 + trade.return_pct;
        ImGui::Text("Trades %zu | Net return %.2f%% | All values use queried bars", trades.size(), (compounded - 1.0) * 100.0);
        if (ImPlot::BeginPlot("##equity", ImVec2(-1, 220))) {
            std::vector<double> x, equity;
            double value = 1.0;
            for (std::size_t i = 0; i < state.bars.size(); ++i) {
                x.push_back(static_cast<double>(i));
                if (i > 0 && state.bars[i].close > state.bars[i - 1].close) value *= 1.0 + (state.bars[i].close / state.bars[i - 1].close - 1.0);
                equity.push_back(value);
            }
            ImPlot::PlotLine("Equity", x.data(), equity.data(), static_cast<int>(equity.size()));
            ImPlot::EndPlot();
        }
    }
    if (state.screen == Screen::Trades) {
        ImGui::SeparatorText("TRADE SIGNALS");
        const auto trades = crossover_trades(state.bars, state.fast, state.slow);
        if (ImGui::BeginTable("##trades", 5, ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg)) {
            for (const char* header : {"Entry", "Exit", "Entry price", "Exit price", "Return"}) { ImGui::TableNextColumn(); ImGui::TextUnformatted(header); }
            for (const auto& trade : trades) {
                ImGui::TableNextRow();
                ImGui::TableNextColumn(); ImGui::TextUnformatted(trade.entry_date.c_str());
                ImGui::TableNextColumn(); ImGui::TextUnformatted(trade.exit_date.c_str());
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.entry_price);
                ImGui::TableNextColumn(); ImGui::Text("%.2f", trade.exit_price);
                ImGui::TableNextColumn(); ImGui::Text("%+.2f%%", trade.return_pct * 100.0);
            }
            ImGui::EndTable();
        }
    }
    if (state.screen == Screen::Research) {
        ImGui::SeparatorText("RESEARCH");
        ImGui::Text("Date range: %s -> %s", state.bars.front().date.c_str(), state.bars.back().date.c_str());
        ImGui::Text("High %.2f | Low %.2f | Latest %.2f", std::max_element(state.bars.begin(), state.bars.end(), [](auto& a, auto& b) { return a.high < b.high; })->high, std::min_element(state.bars.begin(), state.bars.end(), [](auto& a, auto& b) { return a.low < b.low; })->low, state.bars.back().close);
        ImGui::SeparatorText("CORPORATE ACTIONS AND DEALS");
        if (state.events.empty()) {
            ImGui::TextDisabled("No research events found for this symbol.");
        } else if (ImGui::BeginTable("##research_events", 3, ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_ScrollY, ImVec2(0, 260))) {
            for (const char* header : {"Date", "Type", "Detail"}) { ImGui::TableNextColumn(); ImGui::TextUnformatted(header); }
            for (const auto& event : state.events) {
                ImGui::TableNextRow();
                ImGui::TableNextColumn(); ImGui::TextUnformatted(event.date.c_str());
                ImGui::TableNextColumn(); ImGui::TextUnformatted(event.type.c_str());
                ImGui::TableNextColumn(); ImGui::TextWrapped("%s", event.detail.c_str());
            }
            ImGui::EndTable();
        }
    }
    if (state.screen == Screen::Diagnostics) {
        ImGui::SeparatorText("READ-ONLY DATA DIAGNOSTICS");
        ImGui::Text("Endpoint: %s", endpoint().c_str());
        ImGui::Text("Database: %s", sql_identifier("CHAMPION_CLICKHOUSE_DATABASE", "champion").c_str());
        ImGui::Text("Table: normalized_equity_ohlc FINAL");
        ImGui::Text("Rows loaded: %zu", state.bars.size());
        ImGui::Text("Latest bar: %s", state.bars.back().date.c_str());
        ImGui::TextColored(ImVec4(0.2f, 0.85f, 0.6f, 1.0f), "Database operations: SELECT only");
    }
}

void set_window_icon(GLFWwindow* window) {
    const char* candidates[] = {"assets/champion-trading-lab.png", "native/build/assets/champion-trading-lab.png"};
    int width = 0, height = 0, channels = 0;
    unsigned char* pixels = nullptr;
    for (const char* candidate : candidates) {
        pixels = stbi_load(candidate, &width, &height, &channels, 4);
        if (pixels) break;
    }
    if (!pixels) return;
    GLFWimage icon{width, height, pixels};
    glfwSetWindowIcon(window, 1, &icon);
    stbi_image_free(pixels);
}

} // namespace

int WINAPI WinMain(HINSTANCE, HINSTANCE, LPSTR, int) {
    if (!glfwInit()) return 1;
    glfwWindowHint(GLFW_CONTEXT_VERSION_MAJOR, 3);
    glfwWindowHint(GLFW_CONTEXT_VERSION_MINOR, 3);
    GLFWwindow* window = glfwCreateWindow(1440, 900, "Champion Trading Lab", nullptr, nullptr);
    if (!window) { glfwTerminate(); return 1; }
    set_window_icon(window);
    glfwMakeContextCurrent(window);
    glfwSwapInterval(1);
    IMGUI_CHECKVERSION();
    ImGui::CreateContext();
    ImPlot::CreateContext();
    ImGui::StyleColorsDark();
    ImGui_ImplGlfw_InitForOpenGL(window, true);
    ImGui_ImplOpenGL3_Init("#version 130");

    AppState state;
    request_symbol(state, state.symbol);
    const char* labels[] = {"Overview", "Chart", "Backtest", "Trades", "Research", "Diagnostics"};
    while (!glfwWindowShouldClose(window)) {
        glfwPollEvents();
        poll_request(state);
        ImGui_ImplOpenGL3_NewFrame();
        ImGui_ImplGlfw_NewFrame();
        ImGui::NewFrame();
        ImGui::SetNextWindowPos(ImVec2(0, 0));
        ImGui::SetNextWindowSize(ImVec2(1280, 760), ImGuiCond_FirstUseEver);
        ImGui::SetNextWindowSizeConstraints(ImVec2(980, 620), ImVec2(FLT_MAX, FLT_MAX));
        ImGui::Begin("Champion Trading Lab", nullptr, ImGuiWindowFlags_NoDecoration | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoResize);
        ImGui::TextColored(ImVec4(0.2f, 0.7f, 1.0f, 1.0f), "CHAMPION");
        ImGui::SameLine(); ImGui::Text("TRADING LAB   |   READ ONLY   |   %s", state_name(state.data_state));
        ImGui::Separator();
        ImGui::BeginChild("##nav", ImVec2(210, 0), false);
        for (int i = 0; i < 6; ++i) {
            const bool selected = static_cast<int>(state.screen) == i;
            if (ImGui::Selectable(labels[i], selected)) state.screen = static_cast<Screen>(i);
        }
        ImGui::SeparatorText("WATCHLIST");
        for (const char* symbol : {"RELIANCE", "HDFCBANK", "INFY", "TCS", "ICICIBANK", "SBIN"}) {
            if (ImGui::Selectable(symbol, state.symbol == symbol)) request_symbol(state, symbol);
        }
        ImGui::EndChild();
        ImGui::SameLine();
        ImGui::BeginChild("##content", ImVec2(0, 0), false, ImGuiWindowFlags_AlwaysVerticalScrollbar);
        draw_screen(state);
        ImGui::EndChild();
        ImGui::End();
        ImGui::Render();
        int width = 0, height = 0;
        glfwGetFramebufferSize(window, &width, &height);
        glViewport(0, 0, width, height);
        glClearColor(0.02f, 0.03f, 0.05f, 1.0f);
        glClear(GL_COLOR_BUFFER_BIT);
        ImGui_ImplOpenGL3_RenderDrawData(ImGui::GetDrawData());
        glfwSwapBuffers(window);
    }
    ImGui_ImplOpenGL3_Shutdown();
    ImGui_ImplGlfw_Shutdown();
    ImPlot::DestroyContext();
    ImGui::DestroyContext();
    glfwDestroyWindow(window);
    glfwTerminate();
    return 0;
}
