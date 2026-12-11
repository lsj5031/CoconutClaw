---
version: alpha
name: Apple
description: "Apple Human Interface Guidelines / UIKit system palette (`systemBlue`, `systemBackground`, `label`) with Retina 0.5px hairlines, continuous corners, and layered Liquid Glass: native regular/clear glass (prioritizing macOS 26+ NSGlassEffectView), iOS backdrop materials, saturate blur, specular hairlines, and a Liquid Glass refraction shader with a convex bezel, seven-tap dispersion and a 1.22-point rim light."
colors:
  scrim: "#00000066"
  media: "#10131a"
  on-media: "#ffffff"
  light:
    background: "#ffffff"
    card: "#ffffff"
    popover: "#ffffff"
    muted: "#e9e9eb"
    surface: "#efeff0"
    foreground: "#000000"
    muted-foreground: "#68686b"
    faint: "#c5c5c7"
    primary: "#0062d0"
    primary-foreground: "#ffffff"
    secondary: "#efeff0"
    accent: "#e9e9eb"
    active: "#d8d8da"
    brand: "#0062d0"
    border: "#dcdcdd"
    line: "#3c3c4333"
    input: "#c6c6c8"
    ring: "#0062d0"
    info: "#005fe2"
    success: "#02792c"
    warning: "#ac4b00"
    destructive: "#d30000"
  dark:
    background: "#000000"
    card: "#1c1c1e"
    popover: "#2c2c2e"
    muted: "#323236"
    surface: "#323236"
    foreground: "#ffffff"
    muted-foreground: "#9b9ba2"
    faint: "#5a5a5f"
    primary: "#0a72e0"
    primary-foreground: "#ffffff"
    secondary: "#323236"
    accent: "#323236"
    active: "#2b2b2e"
    brand: "#0a72e0"
    border: "#353538"
    line: "#54545899"
    input: "#3e3e41"
    ring: "#0a84ff"
    info: "#36a0ff"
    success: "#30d158"
    warning: "#ff9f0a"
    destructive: "#ff6c5c"
typography:
  caption:
    fontSize: 11px
    fontWeight: 400
    lineHeight: 16px
    letterSpacing: 0px
  detail:
    fontSize: 12px
    fontWeight: 400
    lineHeight: 16px
    letterSpacing: 0px
  body:
    fontSize: 13px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0px
  label:
    fontSize: 14px
    fontWeight: 400
    lineHeight: 20px
    letterSpacing: 0px
  title:
    fontSize: 16px
    fontWeight: 600
    lineHeight: 24px
    letterSpacing: 0px
  headline:
    fontSize: 20px
    fontWeight: 600
    lineHeight: 28px
    letterSpacing: 0px
  display:
    fontSize: 26px
    fontWeight: 600
    lineHeight: 32px
    letterSpacing: 0px
rounded:
  control: 8px
  container: 12px
  modal: 16px
spacing:
  hit: 0px
  density:
    pad: 16px
    gap: 12px
  item:
    inset: 4px
    pad: 8px
    bleed: 4px
  control:
    padding: 8px
    gap: 8px
  height:
    sm: 24px
    md: 28px
    lg: 32px
  stroke:
    hairline: 0.5px
    control: 1px
  focus:
    width: 3px
    offset: 0px
  icon:
    sm: 12px
    md: 16px
    lg: 20px
motion:
  fast:
    duration: 150ms
    delay: 0ms
    timingFunction: "cubic-bezier(0.333333, 1, 0.666667, 1)"
  default:
    duration: 250ms
    delay: 0ms
    timingFunction: "cubic-bezier(0.333333, 1, 0.666667, 1)"
  slow:
    duration: 350ms
    delay: 0ms
    timingFunction: "cubic-bezier(0.333333, 1, 0.666667, 1)"
  state:
    duration: 120ms
    delay: 0ms
    timingFunction: "cubic-bezier(0.333333, 1, 0.666667, 1)"
components:
  button-primary:
    backgroundColor: "{colors.light.primary}"
    textColor: "{colors.light.primary-foreground}"
    typography: "{typography.label}"
    rounded: "{rounded.control}"
    height: "{spacing.height.md}"
    padding: "{spacing.density.gap}"
  button-secondary:
    backgroundColor: "{colors.light.surface}"
    textColor: "{colors.light.foreground}"
    typography: "{typography.label}"
    rounded: "{rounded.control}"
    height: "{spacing.height.md}"
    padding: "{spacing.density.gap}"
  card:
    backgroundColor: "{colors.light.card}"
    textColor: "{colors.light.foreground}"
    typography: "{typography.body}"
    rounded: "{rounded.container}"
    padding: "{spacing.density.pad}"
  input-field:
    backgroundColor: "{colors.light.card}"
    textColor: "{colors.light.foreground}"
    typography: "{typography.label}"
    rounded: "{rounded.control}"
    height: "{spacing.height.md}"
    padding: "{spacing.control.padding}"
  menu-popover:
    backgroundColor: "#ffffffe0"
    textColor: "{colors.light.foreground}"
    typography: "{typography.body}"
    rounded: "{rounded.container}"
    padding: "{spacing.control.padding}"
  dialog:
    backgroundColor: "#ffffffe6"
    textColor: "{colors.light.foreground}"
    typography: "{typography.body}"
    rounded: "{rounded.modal}"
    padding: "{spacing.density.pad}"
  tooltip:
    backgroundColor: "#ffffffe0"
    textColor: "{colors.light.foreground}"
    typography: "{typography.detail}"
    rounded: "{rounded.container}"
---

# Apple

## Overview

Apple Human Interface Guidelines / UIKit system palette (`systemBlue`, `systemBackground`, `label`) with Retina 0.5px hairlines, continuous corners, and layered Liquid Glass: native regular/clear glass (prioritizing macOS 26+ NSGlassEffectView), iOS backdrop materials, saturate blur, specular hairlines, and a Liquid Glass refraction shader with a convex bezel, seven-tap dispersion and a 1.22-point rim light.

## Colors

- **`background`**: light `#ffffff`, dark `#000000`
- **`card`**: light `#ffffff`, dark `#1c1c1e`
- **`popover`**: light `#ffffff`, dark `#2c2c2e`
- **`muted`**: light `#e9e9eb`, dark `#323236`
- **`surface`**: light `#efeff0`, dark `#323236`
- **`foreground`**: light `#000000`, dark `#ffffff`
- **`muted-foreground`**: light `#68686b`, dark `#9b9ba2`
- **`faint`**: light `#c5c5c7`, dark `#5a5a5f`
- **`primary`**: light `#0062d0`, dark `#0a72e0`
- **`primary-foreground`**: light `#ffffff`, dark `#ffffff`
- **`secondary`**: light `#efeff0`, dark `#323236`
- **`accent`**: light `#e9e9eb`, dark `#323236`
- **`active`**: light `#d8d8da`, dark `#2b2b2e`
- **`brand`**: light `#0062d0`, dark `#0a72e0`
- **`border`**: light `#dcdcdd`, dark `#353538`
- **`line`**: light `#3c3c4333`, dark `#54545899`
- **`input`**: light `#c6c6c8`, dark `#3e3e41`
- **`ring`**: light `#0062d0`, dark `#0a84ff` (the darker primary leaves the ring under 3:1 on the rail)
- **`info`**: light `#005fe2`, dark `#36a0ff`
- **`success`**: light `#02792c`, dark `#30d158`
- **`warning`**: light `#ac4b00`, dark `#ff9f0a`
- **`destructive`**: light `#d30000`, dark `#ff6c5c`

## Typography

- `theme.json` writes `font-sans: system-ui` and `font-mono: monospace`.
- **`caption`**: 11px / 16px, weight 400, letter-spacing 0px
- **`detail`**: 12px / 16px, weight 400, letter-spacing 0px
- **`body`**: 13px / 20px, weight 400, letter-spacing 0px
- **`label`**: 14px / 20px, weight 400, letter-spacing 0px
- **`title`**: 16px / 24px, weight 600, letter-spacing 0px
- **`headline`**: 20px / 28px, weight 600, letter-spacing 0px
- **`display`**: 26px / 32px, weight 600, letter-spacing 0px

## Layout

- Control heights (pointer): 24px / 28px / 32px; touch hit target: 44px.

## Elevation & Depth

Apple Liquid Glass depth: `raised` (vibrancy thin), `overlay` (vibrancy regular, fill 0.88), `modal` (vibrancy thick, fill 0.90), `inverse` (vibrancy regular, fill 0.88), and `glass` (liquid-glass clear, native `glassEffect` where available, convex bezel with 12% dispersion). Reading panels carry no refraction and a fill that reads without the blur; `macos.backdrop` is omitted so NSGlassEffectView renders natively on macOS 26+. Motion uses snappy, smooth, and bouncy springs.

## Shapes

- Radii: `radius-md` (control) 8px, `radius-lg` (container) 12px, `radius-xl` (modal) 16px; theme.json `radius` equals `radius-md` (`curve: "continuous"`).

## Motion & Micro-interaction

- Press scale: `0.97`, stretch `0.12` at full reach under a mouse, follow `6`pt, state transition: 150ms `out-cubic`, spring `360/30/1`, theme switch: `dissolve` (240ms).
- Hover is the light `accent` wash and only answers a fine pointer; a press is the darker `active` wash plus the `0.97` scale. Page swaps are instant: a keyboard-initiated action gets no animation.

## Voice & Content Strategy

Voice & Content Strategy is intentionally omitted; copy and tone belong to the host application.

## Components

Components read semantic `surface()`, `feedback`, `motion`, and `control()` primitives.

## Do's and Don'ts

- **Do:** Read colors, surfaces, feedback, and controls via `@shadcn-nsh/theme` rather than hardcoded literals.
- **Do:** Respect pointer (macOS) vs touch (iOS 44pt hit target) metrics and continuous squircle corners.
- **Do:** Spread `platformProps` on native glass views (`surface().platformProps`).
- **Don't:** Branch on theme IDs inside UI components.
- **Don't:** Do not replace Retina 0.5px hairlines with thick borders or circular corners.
