#pragma once

#include <imgui.h>
#include <implot.h>

// Champion UI is intentionally small and header-only. The app can use these
// primitives anywhere without taking a dependency on a screen or data model.
namespace champion::ui {

inline ImFont* body_font = nullptr;
inline ImFont* display_font = nullptr;

namespace color {
inline constexpr ImVec4 canvas{0.020f, 0.028f, 0.047f, 1.0f};
inline constexpr ImVec4 surface{0.040f, 0.055f, 0.086f, 1.0f};
inline constexpr ImVec4 surface_alt{0.065f, 0.086f, 0.125f, 1.0f};
inline constexpr ImVec4 border{0.145f, 0.190f, 0.270f, 1.0f};
inline constexpr ImVec4 text{0.890f, 0.925f, 0.970f, 1.0f};
inline constexpr ImVec4 text_muted{0.520f, 0.610f, 0.720f, 1.0f};
inline constexpr ImVec4 accent{0.180f, 0.690f, 1.000f, 1.0f};
inline constexpr ImVec4 accent_hover{0.290f, 0.760f, 1.000f, 1.0f};
inline constexpr ImVec4 positive{0.180f, 0.840f, 0.600f, 1.0f};
inline constexpr ImVec4 warning{1.000f, 0.720f, 0.200f, 1.0f};
inline constexpr ImVec4 negative{1.000f, 0.340f, 0.440f, 1.0f};
}

namespace space {
inline constexpr float xs = 4.0f;
inline constexpr float sm = 8.0f;
inline constexpr float md = 12.0f;
inline constexpr float lg = 16.0f;
inline constexpr float xl = 24.0f;
}

inline void LoadFonts() {
    ImGuiIO& io = ImGui::GetIO();
    body_font = io.Fonts->AddFontFromFileTTF("C:\\Windows\\Fonts\\segoeui.ttf", 15.0f);
    display_font = io.Fonts->AddFontFromFileTTF("C:\\Windows\\Fonts\\segoeuib.ttf", 20.0f);
    if (body_font != nullptr) io.FontDefault = body_font;
}

inline void ApplyTheme() {
    ImGuiStyle& style = ImGui::GetStyle();
    style = ImGuiStyle{};
    style.WindowPadding = ImVec2(space::lg, space::lg);
    style.FramePadding = ImVec2(space::sm, 6.0f);
    style.CellPadding = ImVec2(space::sm, 6.0f);
    style.ItemSpacing = ImVec2(space::md, space::sm);
    style.ItemInnerSpacing = ImVec2(space::sm, space::xs);
    style.ScrollbarSize = 12.0f;
    style.WindowRounding = 8.0f;
    style.ChildRounding = 8.0f;
    style.FrameRounding = 6.0f;
    style.PopupRounding = 6.0f;
    style.TabRounding = 6.0f;
    style.GrabRounding = 6.0f;
    style.WindowBorderSize = 1.0f;
    style.ChildBorderSize = 1.0f;
    style.FrameBorderSize = 1.0f;
    style.ScaleAllSizes(1.08f);

    ImVec4* c = style.Colors;
    c[ImGuiCol_Text] = color::text;
    c[ImGuiCol_TextDisabled] = color::text_muted;
    c[ImGuiCol_WindowBg] = color::canvas;
    c[ImGuiCol_ChildBg] = color::surface;
    c[ImGuiCol_PopupBg] = color::surface_alt;
    c[ImGuiCol_Border] = color::border;
    c[ImGuiCol_FrameBg] = color::surface_alt;
    c[ImGuiCol_FrameBgHovered] = ImVec4(0.090f, 0.125f, 0.180f, 1.0f);
    c[ImGuiCol_FrameBgActive] = ImVec4(0.110f, 0.155f, 0.220f, 1.0f);
    c[ImGuiCol_Button] = color::surface_alt;
    c[ImGuiCol_ButtonHovered] = ImVec4(0.120f, 0.230f, 0.340f, 1.0f);
    c[ImGuiCol_ButtonActive] = ImVec4(0.100f, 0.310f, 0.480f, 1.0f);
    c[ImGuiCol_Header] = ImVec4(0.100f, 0.190f, 0.290f, 1.0f);
    c[ImGuiCol_HeaderHovered] = ImVec4(0.130f, 0.260f, 0.380f, 1.0f);
    c[ImGuiCol_HeaderActive] = ImVec4(0.160f, 0.330f, 0.480f, 1.0f);
    c[ImGuiCol_Separator] = color::border;
    c[ImGuiCol_Tab] = color::surface;
    c[ImGuiCol_TabHovered] = ImVec4(0.120f, 0.260f, 0.380f, 1.0f);
    c[ImGuiCol_TabActive] = ImVec4(0.090f, 0.200f, 0.300f, 1.0f);
    c[ImGuiCol_CheckMark] = color::accent;
    c[ImGuiCol_SliderGrab] = color::accent;
    c[ImGuiCol_SliderGrabActive] = color::accent_hover;

    ImPlotStyle& plot = ImPlot::GetStyle();
    plot.PlotPadding = ImVec2(space::lg, space::md);
    plot.LabelPadding = ImVec2(space::sm, space::sm);
    plot.LegendPadding = ImVec2(space::sm, space::sm);
    plot.LegendInnerPadding = ImVec2(space::xs, space::xs);
    plot.Colors[ImPlotCol_PlotBg] = color::surface;
    plot.Colors[ImPlotCol_FrameBg] = color::surface;
    plot.Colors[ImPlotCol_AxisText] = color::text_muted;
    plot.Colors[ImPlotCol_AxisGrid] = ImVec4(0.130f, 0.170f, 0.230f, 0.65f);
    plot.Colors[ImPlotCol_PlotBorder] = color::border;
    plot.Colors[ImPlotCol_Line] = color::accent;
}

inline void SectionLabel(const char* label) {
    ImGui::PushStyleColor(ImGuiCol_Text, color::text_muted);
    ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(space::sm, space::sm));
    ImGui::SeparatorText(label);
    ImGui::PopStyleVar();
    ImGui::PopStyleColor();
}

inline bool PrimaryButton(const char* label, const ImVec2& size = ImVec2(0, 0)) {
    ImGui::PushStyleColor(ImGuiCol_Button, color::accent);
    ImGui::PushStyleColor(ImGuiCol_ButtonHovered, color::accent_hover);
    ImGui::PushStyleColor(ImGuiCol_ButtonActive, ImVec4(0.100f, 0.450f, 0.700f, 1.0f));
    const bool pressed = ImGui::Button(label, size);
    ImGui::PopStyleColor(3);
    return pressed;
}

inline void MetricCard(const char* label, const char* value, const char* detail, const ImVec4& tint) {
    ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(space::xs, space::xs));
    ImGui::TextDisabled("%s", label);
    if (display_font != nullptr) ImGui::PushFont(display_font);
    ImGui::PushStyleColor(ImGuiCol_Text, tint);
    ImGui::TextUnformatted(value);
    ImGui::PopStyleColor();
    if (display_font != nullptr) ImGui::PopFont();
    if (detail != nullptr && detail[0] != '\0') ImGui::TextDisabled("%s", detail);
    ImGui::PopStyleVar();
}

inline void Badge(const char* label, const ImVec4& tint) {
    ImGui::SameLine(0.0f, space::sm);
    ImGui::PushStyleColor(ImGuiCol_Text, tint);
    ImGui::TextUnformatted(label);
    ImGui::PopStyleColor();
}

inline void BeginPanel(const char* id, const ImVec2& size = ImVec2(0, 0), bool border = true) {
    ImGui::PushStyleVar(ImGuiStyleVar_ChildRounding, 8.0f);
    ImGui::PushStyleColor(ImGuiCol_ChildBg, color::surface);
    ImGui::BeginChild(id, size, border);
}

inline void EndPanel() {
    ImGui::EndChild();
    ImGui::PopStyleColor();
    ImGui::PopStyleVar();
}

} // namespace champion::ui
