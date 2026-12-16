# Champion native design system

The native app uses Dear ImGui, so the reusable system lives in
`src/design_system.hpp`. It is header-only and can be included by any screen
without coupling the screen to application state.

## Foundations

- **Theme:** `champion::ui::ApplyTheme()` applies the Champion dark canvas,
  surface, border, text, accent, positive, warning, and negative colors to
  ImGui and ImPlot.
- **Spacing:** `xs`, `sm`, `md`, `lg`, and `xl` provide the shared spacing
  rhythm. Use these instead of one-off pixel values for new UI.
- **Shape:** 6px controls, 8px panels/windows, and 1px borders keep the app
  dense enough for research while still separating information clearly.

## Components

```cpp
champion::ui::SectionLabel("WATCHLIST");
if (champion::ui::PrimaryButton("Load")) { /* action */ }
champion::ui::Badge("DB LINKED", champion::ui::color::positive);

champion::ui::BeginPanel("##metrics");
// panel content
champion::ui::EndPanel();
```

The component surface is intentionally small. Add a primitive here when a
pattern appears on two or more screens; keep product-specific composition in
the screen that owns it.
