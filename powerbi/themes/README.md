# Report theme

`lakeview_theme.json` is the Power BI theme for the Lakeview report (View → Themes → Browse for themes).

| Role | Color | Used for |
|---|---|---|
| Primary | `#1F4E79` navy | main series, table headers |
| Context | `#9AA7B4` gray | secondary series (e.g. past-due columns behind the OTD line) |
| Bad | `#C0392B` red | only for problems: "Declining", failed loads |
| Good | `#1E8449` green | only for healthy states: "Improving", passed loads |
| Page | `#F3F5F7` light gray | page background; visuals are white cards with a thin border |

Rule: color carries meaning. Red and green are reserved for status, so a reader never has to
wonder whether a red bar is "bad" or just the next color in the palette.
