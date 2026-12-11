/**
 * Apple HIG / UIKit theme (`systemBlue`, continuous corners, Liquid Glass) as a sparse Theme v6
 * override over `base` (`docs/theme.md`).
 */
import { defineTheme, type MaterialSpec } from "../lib/ui/schema";
import { base } from "../lib/ui/base";

const sheen = (mode: "light" | "dark") =>
  [
    { y: 1, blur: 0, color: mode === "light" ? "oklch(1 0 0 / 0.55)" : "oklch(1 0 0 / 0.16)" },
  ] as const;

/**
 * Apple's reading panels (menus, popovers, dialogs, sheets): `vibrancy`, the system backdrop
 * material, with no refraction. Where the backdrop blur is missing the fill still reads on its own.
 */
function appleVibrancy(
  variant: "thin" | "regular" | "thick",
  mode: "light" | "dark",
): MaterialSpec {
  return { preset: `vibrancy/${variant}`, sheen: sheen(mode) };
}

/**
 * The decorative `glass` layer: Liquid Glass `clear`. Native `glassEffect` where the system has it
 * (macOS 26+, iOS 26+), the refraction shader elsewhere. Omits `macos.backdrop` so macOS draws
 * `NSGlassEffectView`.
 */
function appleGlass(mode: "light" | "dark"): MaterialSpec {
  return {
    preset: "liquid-glass/clear",
    native: true,
    backdrop: { blur: 26, saturate: 2 },
    fallbackOpacity: 0.78,
    sheen: sheen(mode),
    optics: {
      convexity: 1,
      dispersion: 0.12,
      rim: { width: 1.22, shine: { light: 0.3, dark: 0.13 } },
    },
  };
}

export const apple = defineTheme({
  id: "apple",
  label: "Apple",
  extends: base,
  tokens: {
    radius: { modal: 16 },
    fixed: { scrim: "oklch(0 0 0 / 0.4)" },
    light: {
      background: "oklch(1 0 0)",
      card: "oklch(1 0 0)",
      popover: "oklch(1 0 0)",
      muted: "oklch(0.93459 0.00268 286.348)",
      surface: "oklch(0.95241 0.00133 286.375)",
      foreground: "oklch(0 0 0)",
      "muted-foreground": "oklch(0.6347 0.0059 286.23)",
      faint: "oklch(0.82403 0.00276 286.339)",
      primary: "oklch(0.51643 0.18699 257.483)",
      "primary-foreground": "oklch(1 0 0)",
      secondary: "oklch(0.95241 0.00133 286.375)",
      accent: "oklch(0.93459 0.00268 286.348)",
      // A step darker than `accent`: the pressed wash, so a press never looks
      // like a hover.
      active: "oklch(0.88300 0.00270 286.350)",
      border: "oklch(0.89478 0.00135 286.373)",
      // UIColor.separator: rgb 60 60 67 at 29% light, 84 84 88 at 60% dark. Translucent, so a rule
      // lifts off whatever it sits on — a card, a field's fill, a stepper's segments — as the system's does.
      line: "oklch(0.35885 0.01198 285.781 / 0.2)",
      input: "oklch(0.82715 0.00276 286.339)",
      ring: "oklch(0.51643 0.18699 257.483)",
      info: "oklch(0.60276 0.21771 257.424)",
      success: "oklch(0.55845 0.14614 147.502)",
      warning: "oklch(0.54737 0.14708 48.886)",
      destructive: "oklch(0.65421 0.23214 28.659)",
    },
    dark: {
      background: "oklch(0 0 0)",
      card: "oklch(0.22728 0.00382 286.092)",
      popover: "oklch(0.2939 0.00358 286.177)",
      muted: "oklch(0.31868 0.00703 285.994)",
      surface: "oklch(0.31868 0.00703 285.994)",
      foreground: "oklch(1 0 0)",
      "muted-foreground": "oklch(0.68188 0.01016 286.127)",
      faint: "oklch(0.46933 0.00797 286.089)",
      primary: "oklch(0.56370 0.18754 255.941)",
      "primary-foreground": "oklch(1 0 0)",
      secondary: "oklch(0.31868 0.00703 285.994)",
      accent: "oklch(0.31868 0.00703 285.994)",
      // One step below `accent`, toward the window ground.
      active: "oklch(0.29026 0.00540 286.059)",
      border: "oklch(0.3301 0.00522 286.11)",
      line: "oklch(0.44729 0.00645 286.136 / 0.6)",
      input: "oklch(0.36496 0.00509 286.145)",
      // The ring keeps the lighter blue in dark: the darker `primary` leaves it at
      // 2.73:1 on the rail's own fill, under the 3:1 a focus ring needs.
      ring: "oklch(0.62425 0.20558 255.486)",
      info: "oklch(0.62425 0.20558 255.486)",
      success: "oklch(0.75555 0.20825 146.984)",
      warning: "oklch(0.78237 0.17106 67.223)",
      destructive: "oklch(0.6633 0.22361 28.292)",
    },
    tintAlpha: { light: 0.12, dark: 0.12 },
    chart: {
      light: [
        "oklch(0.60276 0.21771 257.424)",
        "oklch(0.73032 0.19438 147.444)",
        "oklch(0.76524 0.17521 62.574)",
        "oklch(0.61489 0.21292 312.411)",
        "oklch(0.65421 0.23214 28.659)",
      ],
      dark: [
        "oklch(0.62425 0.20558 255.486)",
        "oklch(0.75555 0.20825 146.984)",
        "oklch(0.78237 0.17106 67.223)",
        "oklch(0.65605 0.22741 312.416)",
        "oklch(0.6633 0.22361 28.292)",
      ],
    },
  },
  metrics: {
    height: { touch: { md: 44, lg: 56 } },
    density: { pointer: { pad: 16 }, touch: { pad: 16 } },
    item: { touch: { inset: 0, pad: 16 } },
    stroke: { hairline: 0.5 },
    typography: { label: { fontWeight: 400 } },
  },
  elevation: {
    light: {
      sm: "0 1px 2px oklch(0 0 0 / 0.12)",
      md: null,
      lg: "0 0 0 0.5px oklch(0 0 0 / 0.08), 0 8px 24px oklch(0 0 0 / 0.14)",
      xl: "0 0 0 0.5px oklch(0 0 0 / 0.08), 0 18px 48px oklch(0 0 0 / 0.2)",
      inset: null,
      edgeSurface: "0 0 0 0.5px oklch(0 0 0 / 0.08)",
      edgeAccent: null,
    },
    dark: {
      sm: "0 1px 2px oklch(0 0 0 / 0.2)",
      md: null,
      lg: "0 0 0 0.5px oklch(1 0 0 / 0.1), 0 8px 24px oklch(0 0 0 / 0.38)",
      xl: "0 0 0 0.5px oklch(1 0 0 / 0.1), 0 18px 48px oklch(0 0 0 / 0.5)",
      inset: null,
      edgeSurface: "0 0 0 0.5px oklch(1 0 0 / 0.1)",
      edgeAccent: null,
    },
  },
  surfaces: {
    card: { shadow: null },
    chrome: {
      light: { background: "oklch(0.96257 0.00665 286.274)", border: "line" },
      dark: { background: "oklch(0.22728 0.00382 286.092)", border: "line" },
    },
    inset: {
      border: "input",
      shadow: null,
      light: { background: "oklch(0.96257 0.00665 286.274)" },
      dark: { background: "oklch(0.29471 0.00718 285.951)" },
    },
    raised: {
      background: { color: "surface", alpha: 0.72 },
      light: {
        border: "transparent",
        material: appleVibrancy("thin", "light"),
      },
      dark: {
        border: "transparent",
        material: appleVibrancy("thin", "dark"),
      },
    },
    plate: {
      border: "transparent",
      // The selected segment's fill alone separates it from the track in both modes; it draws no
      // shadow. UISegmentedControl's own two-layer shadow (`0 3px 8px` at 12%) turns into a gray
      // halo at 3x.
      light: {
        border: "transparent",
        shadow: null,
      },
      dark: {
        background: "oklch(0.5007 0.0047 286.229)",
        border: "transparent",
        shadow: null,
      },
    },
    // Reading panels (menus, popovers, dialogs, tooltips) carry no `liquid-glass` refraction and keep a
    // fill that reads on its own: where the backdrop blur is missing (Safari on the web), the content
    // behind must not show through the text, and the refraction pass drew a light, inverted panel
    // there (#507). Only the decorative `glass` layer refracts.
    overlay: {
      border: "transparent",
      light: {
        background: { color: "popover", alpha: 0.88 },
        material: appleVibrancy("regular", "light"),
      },
      dark: {
        background: { color: "popover", alpha: 0.88 },
        material: appleVibrancy("regular", "dark"),
      },
    },
    modal: {
      border: "transparent",
      light: {
        background: { color: "card", alpha: 0.9 },
        material: appleVibrancy("thick", "light"),
      },
      dark: {
        background: { color: "popover", alpha: 0.9 },
        material: appleVibrancy("thick", "dark"),
      },
    },
    inverse: {
      background: { color: "popover", alpha: 0.88 },
      border: "transparent",
      light: {
        material: appleVibrancy("regular", "light"),
      },
      dark: {
        material: appleVibrancy("regular", "dark"),
      },
    },
    glass: {
      background: { color: "popover", alpha: 0.6 },
      // Clears the base `blur(20px)` so this layer's material writes `blur(26px) saturate(200%)`.
      backdropFilter: null,
      light: {
        background: { color: "popover", alpha: 0.6 },
        material: appleGlass("light"),
      },
      dark: {
        background: { color: "popover", alpha: 0.6 },
        material: appleGlass("dark"),
      },
    },
    accent: {
      shadow: null,
      light: { border: "transparent" },
      dark: { border: "transparent" },
    },
    fill: {
      shadow: null,
      light: { background: "primary", gradient: null, border: "transparent" },
      dark: { background: "primary", gradient: null, border: "transparent" },
    },
  },
  feedback: {
    hover: {
      fill: { color: "foreground", alpha: 0.06 },
      surface: {
        light: {
          background: { color: "foreground", alpha: 0.06 },
          border: "transparent",
        },
        dark: {
          background: { color: "foreground", alpha: 0.06 },
          border: "transparent",
        },
      },
    },
    press: {
      stretch: 0.12,
      follow: 6,
      surface: {
        shadow: null,
        light: { background: { color: "foreground", alpha: 0.16 }, border: "transparent" },
        dark: { background: { color: "foreground", alpha: 0.2 }, border: "transparent" },
      },
      accent: { opacity: 0.72 },
    },
    disabled: {
      contentOpacity: 0.4,
    },
  },
  motion: {
    spring: { stiffness: 360, damping: 30 },
    springs: {
      snappy: { stiffness: 520, damping: 34 },
      smooth: { stiffness: 340, damping: 34 },
      bouncy: { stiffness: 380, damping: 26 },
    },
    presets: {
      popoverEnter: { fromScale: 0.94, fromY: -4, spring: "smooth" },
      dialogEnter: { fromScale: 0.94, fromY: 8, spring: "bouncy" },
      indicatorGlide: { spring: "snappy" },
      reveal: { spring: "smooth" },
      press: { spring: "snappy" },
      themeSwitch: { kind: "dissolve", duration: 240 },
    },
  },
  controls: {
    button: {
      corner: {
        sm: { pointer: 5, touch: "full" },
        md: { pointer: 6, touch: "full" },
        lg: { pointer: "full", touch: "full" },
      },
      // On is the system blue with white, as NSSegmentedControl and a toolbar's selected tool draw it.
      selected: { face: "primary" },
      secondary: { face: "surface", edge: "none" },
      destructive: { edge: "none" },
      shade: "none",
    },
    badge: { corner: "full", field: { corner: "full" } },
    field: {
      ground: { dark: "surface" },
      edge: {
        color: { light: "border", dark: "input" },
        bottom: { light: "border", dark: "input" },
      },
      focus: { color: "ring" },
    },
    choice: {
      corner: { pointer: 4 },
      cell: "full",
      face: { light: "muted", dark: "surface" },
      shade: "none",
      edge: { color: "none", disabled: "none" },
    },
    switch: {
      track: { pointer: [54, 24], touch: [63, 28] },
      trackOffFace: { light: "oklch(0.928 0.004 286.3)", dark: { surface: "inset" } },
      small: {
        track: { pointer: [40, 18], touch: [48, 22] },
        knob: { pointer: [23, 14], touch: [28, 18] },
      },
      edge: { off: 0, on: 0, color: "none" },
      knob: {
        size: { pointer: [31, 20], touch: [37, 24] },
        // Liquid Glass: a held knob lifts out of the track, about a third larger, and turns clear.
        pressed: { pointer: [41, 27], touch: [49, 32] },
        pressedOpacity: 0.5,
        background: "primary-foreground",
        gradient: null,
        border: "transparent",
        checkedBackground: "primary-foreground",
        checkedBorder: "transparent",
      },
    },
    rail: {
      face: { light: "muted", dark: "oklch(0.34609 0.00689 286.034)" },
      shade: "none",
      edge: { color: "none" },
    },
    slider: {
      rail: { pointer: 4, touch: 6 },
      band: { pointer: 24 },
      knob: {
        size: { pointer: [20, 16], touch: [37, 24] },
        pressed: { pointer: [27, 21], touch: [49, 32] },
        pressedOpacity: 0.5,
        background: "primary-foreground",
        gradient: null,
        border: "border",
      },
    },
    progress: { height: 8 },
    spinner: { trackOpacity: 0 },
    list: { item: { edge: "none" } },
    // UISegmentedControl / NSSegmentedControl: the track is `tertiarySystemFill` (rgb 118 118 128 at
    // 12% light, 24% dark) with no edge, so it reads on any ground; the selected segment is white in
    // light and `systemGray` (#636366) in dark, a step above the track rather than a well below it.
    tabs: {
      track: {
        face: {
          light: "oklch(0.56919 0.01523 285.906 / 0.12)",
          dark: "oklch(0.56919 0.01523 285.906 / 0.24)",
        },
        edge: "none",
      },
      // UISegmentedControl's selected title is semibold; NSSegmentedControl keeps it regular.
      selectedWeight: { pointer: 400, touch: 600 },
    },
    well: { edge: "none" },
  },
  meta: {
    overview:
      "Apple Human Interface Guidelines / UIKit system palette (`systemBlue`, `systemBackground`, `label`) with Retina 0.5px hairlines, continuous corners, and layered Liquid Glass: native regular/clear glass (prioritizing macOS 26+ NSGlassEffectView), iOS backdrop materials, saturate blur, specular hairlines, and a Liquid Glass refraction shader with a convex bezel, seven-tap dispersion and a 1.22-point rim light.",
    elevationNote:
      "Apple Liquid Glass depth: `raised` (vibrancy thin), `overlay` (vibrancy regular, fill 0.88), `modal` (vibrancy thick, fill 0.90), `inverse` (vibrancy regular, fill 0.88), and `glass` (liquid-glass clear, native `glassEffect` where available, convex bezel with 12% dispersion). Reading panels carry no refraction and a fill that reads without the blur; `macos.backdrop` is omitted so NSGlassEffectView renders natively on macOS 26+. Motion uses snappy, smooth, and bouncy springs.",
    dos: [
      "Respect pointer (macOS) vs touch (iOS 44pt hit target) metrics and continuous squircle corners.",
      "Spread `platformProps` on native glass views (`surface().platformProps`).",
    ],
    donts: ["Do not replace Retina 0.5px hairlines with thick borders or circular corners."],
    contrastWaivers: [
      {
        fg: "field.edge",
        bg: "background",
        source:
          "Apple separator is a 0.5px hairline (HIG `separator` colors); the control fill does not separate from this ground, so the edge stays below 3:1",
      },
      {
        fg: "field.edge",
        bg: "card",
        source:
          "Apple separator is a 0.5px hairline (HIG `separator` colors); the control fill does not separate from this ground, so the edge stays below 3:1",
      },
      { fg: "muted-foreground", bg: "background", source: "Apple secondaryLabel (#3C3C43 at 60%)" },
      { fg: "muted-foreground", bg: "muted", source: "Apple secondaryLabel (#3C3C43 at 60%)" },
      { fg: "muted-foreground", bg: "card", source: "Apple secondaryLabel (#3C3C43 at 60%)" },
      { fg: "muted-foreground", bg: "surface", source: "Apple secondaryLabel (#3C3C43 at 60%)" },
      { fg: "primary-foreground", bg: "primary", source: "white on Apple systemBlue" },
      { fg: "primary-foreground", bg: "surface.accent", source: "white on Apple systemBlue" },
      { fg: "primary-foreground", bg: "surface.fill", source: "white on Apple systemBlue" },
      { fg: "brand", bg: "background", source: "Apple systemBlue links" },
    ],
  },
});

export default apple;
