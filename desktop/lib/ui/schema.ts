/**
 * Theme v6 schema and sparse inheritance builder (`docs/theme.md`).
 *
 * A theme is five orthogonal TypeScript layers derived from one `base` theme via `defineTheme()`:
 * 1. `tokens`   — the core CSS variables compiled into `theme.json`, including `font-sans` / `font-mono`
 * 2. `metrics`  — pointer/touch dimensions, icon sizes, strokes, and per-role font weight/tracking
 * 3. `surfaces` — 11 semantic surface layers + per-appearance elevation scales (no finish-fields allowlist)
 * 4. `feedback` & `motion` — unified hover/press/focus/disabled feedback primitives and motion timings/presets
 * 5. `controls` — 14 sparse control recipes with numerical/degenerate defaults (no theme-ID branches)
 *
 * L1 `ThemeParadigm` (`paradigm.ts`) is an authoring shorthand. `defineTheme` expands it into these
 * L2 fields and does not store `paradigm` on the resolved `ThemeSpec`.
 */

import { mergeSpec } from "./merge-spec";
import { expandParadigm, type ParadigmPatch, type ThemeParadigm } from "./paradigm";

/** Both appearances. */
export type Mode = "light" | "dark";

/** Appearance pair. */
export interface Appearance<T> {
  readonly light: T;
  readonly dark: T;
}

/** Input-tier pair: desktop pointer vs touch screen. */
export interface Tiered<T> {
  readonly pointer: T;
  readonly touch: T;
}

export type TieredOrFlat<T> = T | Tiered<T>;
export type ModeOrFlat<T> = T | Appearance<T>;

/** The 21 per-appearance color keys in `theme.json` (`brand` is optional in source, defaulting to `var(--primary)`). */
export type CoreColorKey =
  | "background"
  | "card"
  | "popover"
  | "muted"
  | "surface"
  | "foreground"
  | "muted-foreground"
  | "faint"
  | "primary"
  | "primary-foreground"
  | "secondary"
  | "accent"
  | "brand"
  | "border"
  | "line"
  | "input"
  | "ring"
  | "info"
  | "success"
  | "warning"
  | "destructive";

/** The 3 appearance-invariant color keys in `theme.json`. */
export type FixedColorKey = "scrim" | "media" | "on-media";

/** Standard status tone keys. */
export type ToneColorKey = "info" | "success" | "warning" | "destructive";

/** Any color key declared in `theme.json`. */
export type AnyColorKey = CoreColorKey | FixedColorKey;

/** Palette written by each theme per appearance (`brand` defaults to `primary`). */
export interface CorePalette {
  readonly background: string;
  readonly card: string;
  readonly popover: string;
  readonly muted: string;
  readonly surface: string;
  readonly foreground: string;
  readonly "muted-foreground": string;
  readonly faint: string;
  readonly primary: string;
  readonly "primary-foreground": string;
  readonly secondary: string;
  readonly accent: string;
  /** Brand ink for links, carets, active markers; defaults to `var(--primary)` when omitted. */
  readonly brand?: string;
  readonly border: string;
  readonly line: string;
  readonly input: string;
  readonly ring: string;
  readonly info: string;
  readonly success: string;
  readonly warning: string;
  readonly destructive: string;
}

/** Reference to a color inside theme recipes. */
export type ColorExpr =
  | AnyColorKey
  | (string & {})
  | { readonly color: AnyColorKey; readonly alpha: number }
  | { readonly tint: "brand" | ToneColorKey; readonly alpha?: number };

/**
 * Reference to a surface or color face in a control slot. `{ surface }` takes that surface layer's
 * fill, so a groove that is a theme's inset well is written `{ surface: "inset" }`.
 */
export type FaceExpr = ColorExpr | { readonly surface: SurfaceRole };

/**
 * One edge on a control slot: a stroke `width` points wide in `color`, or no edge when `color` is
 * `"none"`. A zero `width` draws no stroke either; a switch uses that per state (off has a rim, on
 * does not in the overlay themes). A width is resolved to whole device pixels like
 * `metrics.stroke`, so an edge under a point is exactly one device pixel.
 */
export interface EdgeSpec {
  readonly color: ModeOrFlat<ColorExpr | "none">;
  readonly width: TieredOrFlat<number>;
}

/** Elevation shadow scale per appearance. */
export interface ElevationScale {
  readonly sm: string | null;
  readonly md: string | null;
  readonly lg: string | null;
  readonly xl: string | null;
  readonly inset: string | null;
  readonly edgeSurface?: string | null;
  readonly edgeAccent?: string | null;
}

export type ShadowPart = keyof ElevationScale;
export type ShadowExpr = ShadowPart | readonly ShadowPart[] | (string & {}) | null;

/** `UIBlurEffectStyle` materials. Names match NSH `BackdropMaterial`. */
export type IosBackdropMaterial = "ultraThin" | "thin" | "regular" | "thick" | "chrome";

/** `NSVisualEffectMaterial`. Names match NSH `MacOsBackdropMaterial`. */
export type MacOsBackdropMaterial =
  | "titlebar"
  | "selection"
  | "menu"
  | "popover"
  | "sidebar"
  | "headerView"
  | "sheet"
  | "windowBackground"
  | "hudWindow"
  | "fullScreenUI"
  | "toolTip"
  | "contentBackground"
  | "underWindowBackground"
  | "underPageBackground";

/** `NSVisualEffectBlendingMode`. Names match NSH `MacOsBackdropBlending`. */
export type MacOsBackdropBlending = "withinWindow" | "behindWindow";

/** `NSVisualEffectState`. Names match NSH `MacOsBackdropState`. */
export type MacOsBackdropState = "followsWindowActiveState" | "active" | "inactive";

/**
 * A macOS backdrop: a material name, or a material with blending and window state.
 * Names match NSH `MacOsBackdrop`.
 */
export type MacOsBackdropSpec =
  | MacOsBackdropMaterial
  | {
      readonly material?: MacOsBackdropMaterial;
      readonly blending?: MacOsBackdropBlending;
      readonly state?: MacOsBackdropState;
    };

/**
 * A family of built-in material presets and its matching physics (`FOUNDATIONS[kind]`
 * pairs the two as a `paradigm` fragment). It is not a kind a material branches on: the material
 * itself is a set of channels (`MaterialSpec`).
 */
export type FoundationMaterialKind = "vibrancy" | "liquid-glass" | "fluent-acrylic" | "fluent-mica";

/**
 * The built-in decorative presets an app may lay over a surface (`ThemedSurface`'s `material`,
 * `surface(role, { material })`): translucent looks and two opaque metals. Not system materials.
 */
export type DecorativeMaterialId =
  | "clear"
  | "frosted"
  | "liquid"
  | "satin"
  | "smoked"
  | "amber"
  | "pearl"
  | "obsidian"
  | "chrome-metal"
  | "aluminium";

/** The built-in presets (`packages/theme/materials.ts`): system ones are `<family>/<tier>`, then the decorative ids. */
export type MaterialPresetId =
  | DecorativeMaterialId
  | "vibrancy/ultraThin"
  | "vibrancy/thin"
  | "vibrancy/regular"
  | "vibrancy/thick"
  | "vibrancy/chrome"
  | "liquid-glass/clear"
  | "liquid-glass/regular"
  | "fluent-acrylic/thin"
  | "fluent-acrylic/regular"
  | "fluent-mica/base"
  | "fluent-mica/alt";

/** What a surface shader reads: its children (`content`), what is behind the view (`backdrop`), or nothing (`none`, drawn under the children). */
export type SurfaceSample = "content" | "backdrop" | "none";

/** The lit rim of a glass surface: its width in points and how strongly it catches the light. */
export interface SurfaceRimSpec {
  /** Width of the lit band along the rim, in points. */
  readonly width?: number;
  /** Peak opacity of the rim light in each appearance, from 0 to 1. */
  readonly shine?: Appearance<number>;
}

/** The physical optics of a `liquid-glass` material, in points and fractions. Omitted fields keep the variant's preset. */
export interface LiquidGlassOpticsSpec {
  /** `bezel` bends along a rim bevel; `radial` pulls the whole face toward its centre. */
  readonly mode?: "bezel" | "radial";
  /** Width of the bevel that bends the backdrop, in points. */
  readonly bevel?: number;
  /** How far the bevel pulls what is behind it, in points. */
  readonly bend?: number;
  /** How the bevel eases: `0` linear, `1` fully convex. */
  readonly convexity?: number;
  /** Magnification about the centre (`1` keeps scale). */
  readonly zoom?: number;
  /** How far red bends past blue, as a fraction of `bend`. */
  readonly dispersion?: number;
  /** Frost blur of the refracted backdrop in the middle, in points. */
  readonly frost?: number;
  /** Extra frost at the rim, as a multiplier. */
  readonly frostEdge?: number;
  /** Saturation multiplier of what shows through. */
  readonly saturation?: number;
  /** Strength of the inner volume light and shade. */
  readonly inner?: number;
  /** The lit rim. */
  readonly rim?: SurfaceRimSpec;
  /** Fresnel glow on the lit side. */
  readonly fresnel?: number;
  /** Caustic along the bottom edge. */
  readonly caustic?: number;
}

/** One inner-light layer: an inset `boxShadow` (`inset <x> <y> <blur> <spread> <color>`). */
export interface SheenSpec {
  readonly x?: number;
  readonly y: number;
  readonly blur: number;
  readonly spread?: number;
  readonly color: ColorExpr;
}

/** One colour stop of a gradient fill; `at` is a fraction of the gradient line, or a `[start, end]` pair in points. */
export interface GradientStop {
  readonly color: ColorExpr;
  readonly at?: number | readonly [start: number, end: number];
}

/** A structured gradient layer (every stop a `ColorExpr`, so contrast can read each one). `angle` is in degrees. */
export type GradientSpec =
  | {
      readonly type: "linear";
      readonly angle?: number;
      readonly repeating?: boolean;
      readonly stops: readonly GradientStop[];
    }
  | {
      readonly type: "radial";
      readonly shape?: "circle" | "ellipse";
      /** CSS `<size> at <position>`, e.g. `"90% 70% at 15% 10%"`. */
      readonly position?: string;
      readonly repeating?: boolean;
      readonly stops: readonly GradientStop[];
    };

/**
 * What fills a material: a colour that replaces the layer's own, gradient layers listed top-first
 * like CSS that paint over the default fill (the layer's `background` at `tintAlpha`; set
 * `tintAlpha: 0` to have the gradient alone), or `null` for none.
 */
export type MaterialFill = ColorExpr | readonly GradientSpec[] | null;

/** The live blur behind a material. */
export interface MaterialBackdrop {
  /** Blur radius in points. */
  readonly blur: number;
  /** Saturation multiplier (`1.8` is `saturate(180%)`). */
  readonly saturate?: number;
  /**
   * Blur by exactly `blur` points, untinted, instead of the platform's blur material. On macOS and
   * iOS a plain `backdropFilter` is a system material (grey, with a fixed radius); a masked one is a
   * plain blur of that radius, so an opaque mask turns the material off. Clear glass needs it. NSH's
   * plain blur renders heavier than the same CSS radius on macOS (about 1.5 to 2.5x at 2x scale), so
   * pick the radius by eye there, not from the CSS value.
   */
  readonly exact?: boolean;
}

/**
 * A GPU grain or anti-banding layer drawn over the fill, `sample: none`. It is the only GPU channel
 * besides `optics`; a material with both draws its optics.
 */
export interface MaterialGrain {
  /** Alpha scale of the noise: `0.0025` only breaks gradient banding, `0.03` and up is visible grain. */
  readonly amount: number;
  /** The grain's colour when it is not neutral. */
  readonly tone?: ColorExpr;
}

/**
 * Hand a material to the platform's own one. `true` takes the preset's platform recipe; an object
 * overrides a part of it (names match NSH).
 */
export type MaterialNative =
  | boolean
  | {
      /** AppKit visual-effect backdrop. */
      readonly macos?: MacOsBackdropSpec;
      /** UIKit blur material of the `backdropFilter`. */
      readonly ios?: IosBackdropMaterial;
      /** Windows backdrop material. */
      readonly windows?: "blur";
      /** The system glass (`glassEffect`) on macOS and iOS. */
      readonly glass?: "regular" | "clear";
    };

/**
 * A material is a set of channels, not a vendor kind: the runtime branches on the channels a
 * material has, never on a name. Every field is optional; `preset` starts from a built-in material
 * and the other fields override it channel by channel.
 */
export interface MaterialSpec {
  /** Start from a built-in preset; every other field overrides it. */
  readonly preset?: MaterialPresetId;
  /**
   * What the material paints. Default: the layer's `background` at `tintAlpha`. A colour replaces
   * the layer's fill, gradient layers (top-first like CSS) paint over it, `null` paints nothing.
   */
  readonly fill?: ModeOrFlat<MaterialFill>;
  /** Alpha of the default fill. Without a preset: 1. */
  readonly tintAlpha?: ModeOrFlat<number>;
  /** The live blur behind the material; `null` is opaque (metals, mica). Fields merge over the preset's. */
  readonly backdrop?: MaterialBackdrop | null;
  /** One hairline border, replacing the layer's `border` colour; `null` keeps the layer's. */
  readonly edge?: ModeOrFlat<ColorExpr | null>;
  /** Inner light, drawn as inset `boxShadow` before the layer's own shadow. */
  readonly sheen?: ModeOrFlat<readonly SheenSpec[]>;
  /** GPU grain, `sample: none`. */
  readonly grain?: MaterialGrain | null;
  /** GPU rim refraction, `sample: backdrop`. Fields merge over the preset's. */
  readonly optics?: LiquidGlassOpticsSpec | null;
  /** The material's own foreground (fixed-colour presets). */
  readonly ink?: ModeOrFlat<ColorExpr>;
  /**
   * Alpha of the fill where the platform cannot blur what is behind it (`backdropAvailable` is
   * false: Android). Without the GPU but with a blur the CSS preset draws as it is, at `tintAlpha`.
   * Reading surfaces must stay readable at this alpha. Without a preset: 1.
   */
  readonly fallbackOpacity?: ModeOrFlat<number>;
  /** Hand the material to the platform's own one (iOS, macOS, Windows) when it exists. */
  readonly native?: MaterialNative;
}

/** Material request on a surface layer: a built-in preset id or a channel spec. */
export type SurfaceMaterial = MaterialPresetId | MaterialSpec;

/** Non-translucent surface textures. */
export type SurfaceTextureKind = "paper-grain" | "specular-rim";

/** A texture shader drawn on a surface, with automatic fallback when shaders are unavailable. */
export interface SurfaceTextureSpec {
  readonly kind: SurfaceTextureKind;
  /** Strength in (0, 1]; defaults per kind. */
  readonly intensity?: number;
  /** Optional custom WGSL `fn shade(uv: vec2f) -> vec4f` source overriding the built-in shader. */
  readonly wgsl?: string;
  /** What a custom `wgsl` reads; defaults to the kind's built-in shader. */
  readonly sample?: SurfaceSample;
  /** How far, in points, a custom `wgsl` may sample outside the view; only with `wgsl`, default `0`. */
  readonly maxSampleOffset?: number;
}

/** The 11 pure structural surfaces (`hover`, `pressed`, `disabled` live in `feedback`; `knob` in controls). */
export type SurfaceRole =
  | "card"
  | "chrome"
  | "raised"
  | "inset"
  | "plate"
  | "overlay"
  | "modal"
  | "inverse"
  | "glass"
  | "accent"
  | "fill";

export interface SurfaceLayer {
  readonly background?: ColorExpr | null;
  readonly foreground?: ColorExpr;
  readonly gradient?: string | null;
  readonly border?: ColorExpr | null;
  /** A top or bottom stroke apart from `border`, as that side's border color. */
  readonly borderTop?: ColorExpr | null;
  readonly borderBottom?: ColorExpr | null;
  readonly shadow?: ShadowExpr;
  readonly backdropFilter?: string | null;
  readonly material?: SurfaceMaterial | null;
  readonly texture?: SurfaceTextureSpec | null;
  readonly elevation?: number | null;
}

export interface SurfaceSpec extends SurfaceLayer {
  readonly light?: Partial<SurfaceLayer>;
  readonly dark?: Partial<SurfaceLayer>;
}

export interface Steps {
  readonly sm: number;
  readonly md: number;
  readonly lg: number;
}

export type TypeRole = "caption" | "detail" | "body" | "label" | "title" | "headline" | "display";

export interface TypographyMetric {
  readonly fontWeight: number;
  readonly letterSpacing: number;
}

export type EasingName =
  | "out-cubic"
  | "in-cubic"
  | "in-out-cubic"
  | "standard"
  | "emphasized-decelerate"
  | "emphasized-accelerate"
  | "decelerate"
  | "accelerate"
  | "point-to-point";

export interface TimingSpec {
  readonly duration: number;
  readonly easing: EasingName;
}

export interface TokensSpec {
  /**
   * Font families emitted into `theme.json` `cssVars.theme`.
   * Omitted families compile to `font-sans: system-ui` and `font-mono: monospace`.
   */
  readonly font?: {
    readonly sans?: string;
    readonly mono?: string;
  };
  readonly radius: {
    readonly control: number;
    readonly container: number;
    readonly modal: number;
    readonly curve: "continuous" | "circular";
  };
  readonly fixed: {
    readonly scrim: string;
    readonly media: string;
    readonly "on-media": string;
  };
  readonly light: CorePalette;
  readonly dark: CorePalette;
  /** Default translucent alpha used by `tints.*` (`color-mix(in srgb, token N%, transparent)`). */
  readonly tintAlpha: Appearance<number>;
  /** Optional solid/custom tint overrides per appearance/tone (e.g. Material/WinUI tonal surfaces). */
  readonly tints?: Partial<Appearance<Partial<Record<"brand" | ToneColorKey, string>>>>;
  /** Optional 5-color chart ramp override; defaults to `[brand, info, success, warning, destructive]`. */
  readonly chart?: Appearance<readonly [ColorExpr, ColorExpr, ColorExpr, ColorExpr, ColorExpr]>;
}

export interface MetricsSpec {
  readonly height: Tiered<Steps>;
  readonly icon: Tiered<Steps>;
  readonly density: Tiered<{ readonly pad: number; readonly gap: number }>;
  readonly control: Tiered<{ readonly padding: number; readonly gap: number }>;
  readonly item: Tiered<{
    /** The row's fill inset from the list's edge. */
    readonly inset: number;
    /** The row's fill inset to its text. */
    readonly pad: number;
    /** The list's room above its first row and below its last: a full-bleed list's 8 (Material),
     * every other theme's `inset`. */
    readonly bleed: number;
  }>;
  readonly hit: Tiered<number>;
  /**
   * Stroke widths in points: `hairline` is the thinnest line, `control` a control's edge. The runtime
   * resolves both to whole device pixels — under a point is exactly one device pixel, one point and
   * wider rounds to the nearest — so a theme states the line it means, not the pixels of one screen.
   * `0` draws nothing.
   */
  readonly stroke: { readonly hairline: number; readonly control: number };
  readonly typography: Record<TypeRole, TypographyMetric>;
}

export interface FeedbackSpec {
  readonly hover: {
    /** State-layer ink wash opacity (> 0 draws overlay instead of swapping fill). */
    readonly overlay: number;
    /** Generic hover background fill (`hovered()`). */
    readonly fill: ModeOrFlat<ColorExpr>;
    /** Raised control hover surface overrides. */
    readonly surface: SurfaceSpec;
    /** A filled control's face opacity under the pointer (`1` keeps it). */
    readonly faceOpacity: number;
    /** The wash a bare destructive control takes under the pointer, in `destructive`. */
    readonly destructiveTint: number;
    /** How far a control grows under the pointer (`1` keeps it still). */
    readonly grow: number;
  };
  readonly press: {
    /** Transform scale when pressed (`1` disables press sink). */
    readonly scale: number;
    /** The scale a compact control (an icon button, a choice box) sinks to; `scale` of `1` keeps it still too. */
    readonly compactScale: number;
    /** Light let into a glass surface while pressed, from 0 to 1 (`0` none). */
    readonly light?: number;
    /** Vertical press travel in points (`0` by default; extensible). */
    readonly translateY: number;
    /**
     * Extra scale along a mouse drag at full reach, as a fraction (`0` keeps the shape; `0.12` is
     * 12% longer). Touch, keyboard and screen-reader presses take the sink only.
     */
    readonly stretch: number;
    /** How far the control may travel toward a mouse pointer, in points (`0` pins it). */
    readonly follow: number;
    /** Pressed state-layer ink wash opacity. */
    readonly overlay: number;
    /** The ink a press lays on a control that paints no surface of its own, at this opacity. */
    readonly tint: number;
    /** The wash a destructive control takes while pressed, in `destructive`. */
    readonly destructiveTint: number;
    /** Secondary/raised control pressed surface. */
    readonly surface: SurfaceSpec;
    /** Filled accent button/control press behavior. */
    readonly accent: {
      readonly opacity: number;
      readonly background?: ModeOrFlat<ColorExpr> | null;
      readonly foreground?: ModeOrFlat<ColorExpr> | null;
    };
  };
  /** A selected control's face, and the wash a selected destructive one takes. */
  readonly selected: {
    /** A selected filled control's face opacity. */
    readonly faceOpacity: number;
    /** The wash a selected destructive control takes, in `destructive`. */
    readonly destructiveTint: number;
  };
  readonly focus: {
    readonly style: "halo" | "outline" | "double";
    readonly width: number;
    readonly offset: number;
    /** Inner separator line for `"double"` focus rings. */
    readonly innerColor?: ModeOrFlat<ColorExpr>;
  };
  readonly disabled: {
    readonly contentOpacity: number;
    /**
     * A disabled row that is itself a trigger (a submenu's) dims this far: deeper than
     * `contentOpacity`, since the row takes no presses at all.
     */
    readonly triggerOpacity: number;
    /** When true, disabled surfaces swap to `disabled.surface` rather than dimming resting surface. */
    readonly replaceFace: boolean;
    readonly surface: SurfaceSpec;
  };
  readonly passive: {
    readonly restOpacity: number;
    readonly pressedOpacity: number;
    /** A read-only value's ink, over the page's text colour. */
    readonly valueOpacity: number;
  };
}

/** Physics spring parameters for native NSH motion (`stiffness`, `damping`, optional `mass`). */
export interface MotionSpringSpec {
  readonly stiffness: number;
  readonly damping: number;
  readonly mass?: number;
}

/** Named physics springs a preset can point at (`motion.springs`). */
export type SpringRole = "snappy" | "smooth" | "bouncy";

/**
 * One spring per role. A missing role falls back to `motion.spring`.
 * The object itself is not atomic, so a patch can replace a single role.
 */
export interface MotionSpringsSpec {
  readonly snappy?: MotionSpringSpec;
  readonly smooth?: MotionSpringSpec;
  readonly bouncy?: MotionSpringSpec;
}

/** Built-in transition style used when switching themes at runtime (`selectTheme`). */
export type ThemeSwitchKind = "none" | "fade" | "dissolve" | "radial-wipe";

export interface MotionSpec {
  readonly state: TimingSpec;
  readonly fast: TimingSpec;
  readonly default: TimingSpec;
  readonly slow: TimingSpec;
  readonly spring?: MotionSpringSpec;
  /** Named springs. Each role replaces as a whole (`MotionSpringSpec` is atomic). */
  readonly springs?: MotionSpringsSpec;
  readonly presets: {
    readonly popoverEnter: {
      readonly fromScale: number;
      readonly fromY: number;
      /** Backdrop blur the surface enters from, in points. */
      readonly fromBlur?: number;
      /** Exit pace: `state` reuses the enter timing, `fast` leaves at the fast one. */
      readonly exitTiming?: "state" | "fast";
      readonly timing: "fast" | "default";
      /** `true` uses `motion.spring`; a role uses `motion.springs`. */
      readonly spring?: boolean | SpringRole;
    };
    readonly dialogEnter: {
      readonly fromScale: number;
      readonly fromY: number;
      /** Backdrop blur the surface enters from, in points. */
      readonly fromBlur?: number;
      /** Exit pace: `state` reuses the enter timing, `fast` leaves at the fast one. */
      readonly exitTiming?: "state" | "fast";
      readonly timing: "fast" | "default" | "slow";
      /** `true` uses `motion.spring`; a role uses `motion.springs`. */
      readonly spring?: boolean | SpringRole;
    };
    readonly indicatorGlide: {
      readonly timing: "fast" | "default";
      /** `true` uses `motion.spring`; a role uses `motion.springs`. */
      readonly spring?: boolean | SpringRole;
    };
    /** Panel reveal (`Accordion` / `Collapsible`). Omitted themes keep the host default. */
    readonly reveal?: {
      readonly spring?: boolean | SpringRole;
    };
    /** Press feedback. Omitted themes keep the cubic-bezier state transition. */
    readonly press?: {
      readonly spring?: boolean | SpringRole;
    };
    readonly themeSwitch: {
      readonly kind: ThemeSwitchKind;
      readonly duration: number;
    };
  };
}

export type SlotCorner = number | "control" | "container" | "full";
export type SlotSize = number | readonly [number, number] | "same";

/**
 * A track a row of controls sits in (a tab list, a toolbar): one shape for every track, so a theme
 * states each the same way and a component reads each through `control(…).track.style`. `"none"`
 * draws nothing for that part; the component sets no style for it.
 */
export interface TrackSpec {
  /** The fill; `{ surface: "inset" }` is the theme's well. */
  readonly face: ModeOrFlat<FaceExpr | "none">;
  /** The edge's colour; its width is `metrics.stroke.control`. */
  readonly edge: ColorExpr | "none";
  readonly corner: SlotCorner;
  /** The surface whose shadow the track takes. */
  readonly shade: SurfaceRole | "none";
}

export interface ControlsSpec {
  readonly button: {
    readonly corner: {
      readonly sm: TieredOrFlat<SlotCorner>;
      readonly md: TieredOrFlat<SlotCorner>;
      readonly lg: TieredOrFlat<SlotCorner>;
    };
    readonly selected: { readonly face: FaceExpr; readonly ink: ColorExpr };
    /** A `{ surface }` edge takes that surface's whole stroke: `border`, `borderTop`, `borderBottom`. */
    readonly secondary: { readonly face: ModeOrFlat<FaceExpr>; readonly edge: FaceExpr | "none" };
    /** `face: "none"` is bare until hovered; a face makes it a raised control in every state. */
    readonly outline: { readonly face: ModeOrFlat<FaceExpr | "none">; readonly edge: FaceExpr };
    readonly destructive: { readonly edge: ColorExpr | "none" };
    readonly shade: SurfaceRole | "none";
  };
  readonly badge: {
    readonly corner: SlotCorner;
    /**
     * A badge inside a field (a combobox's chosen values): its corner, its ground (`"none"` is
     * bare) and its edge (`"none"` draws none).
     */
    readonly field: {
      readonly corner: SlotCorner;
      readonly ground: ModeOrFlat<ColorExpr | "none">;
      readonly edge: ColorExpr | "none";
    };
  };
  readonly field: {
    /**
     * How a picker's trigger rests: `field` is the field's own well; `button` is the standard
     * button's face and edge (`button.outline`), and a combobox shows the field's edge only
     * while its input has the keys.
     */
    readonly trigger: "field" | "button";
    /** The field's ground at rest. */
    readonly ground: ModeOrFlat<ColorExpr>;
    /** The ground under the pointer; `"none"` keeps the resting one. */
    readonly hover: { readonly ground: ModeOrFlat<ColorExpr | "none"> };
    /** The surface whose shadow a resting field takes; its fill is `ground`, never the surface's. */
    readonly shade: SurfaceRole | "none";
    /** Width is `metrics.stroke.control`; the sides and the bottom line state their colours. */
    readonly edge: Omit<EdgeSpec, "width"> & {
      readonly sides: boolean;
      readonly bottom: ModeOrFlat<ColorExpr | "none">;
    };
    readonly focus: {
      readonly line: boolean;
      readonly width: number;
      readonly color: "brand" | "ring";
      /** The ground while the field has the keys; `"none"` keeps the resting one. */
      readonly ground: ModeOrFlat<ColorExpr | "none">;
    };
  };
  readonly choice: {
    readonly size: TieredOrFlat<number>;
    readonly box: TieredOrFlat<number>;
    readonly corner: TieredOrFlat<SlotCorner>;
    /** A choice that is a cell of a grid (a calendar's day): its corner, at most half the cell, so `"full"` is a disc. */
    readonly cell: SlotCorner;
    /** The empty box's fill; a theme whose boxes rest in its well writes `{ surface: "inset" }`. */
    readonly face: ModeOrFlat<FaceExpr | "none">;
    readonly shade: SurfaceRole | "none";
    readonly edge: EdgeSpec & {
      /** A disabled box's edge; omitted, it is the enabled one. `"none"` draws none. */
      readonly disabled?: ModeOrFlat<ColorExpr | "none">;
    };
    readonly checked: { readonly face: FaceExpr | "none" };
    readonly radioChecked: { readonly face: FaceExpr | "none" };
  };
  /**
   * The ring a checked radio, a progress step and a slider thumb leave between their container and
   * one shared dot, at rest, under the pointer and while pressed. Each host draws the dot as
   * `container - 2 * inset`: a radio and a progress step from `choice.size`, a slider from
   * `slider.knob.size`. Shared by the controls that draw it, like `rail` is shared by slider and
   * progress.
   */
  readonly indicator: {
    /** The ring at rest, in points. */
    readonly inset: TieredOrFlat<number>;
    /** The ring under the pointer; omitted, it is `inset`. */
    readonly hover?: TieredOrFlat<number>;
    /** The ring while pressed; omitted, it is `inset`. */
    readonly pressed?: TieredOrFlat<number>;
    /**
     * A stroke inside the dot, in one color all round (WinUI's glyph elevation border). Omitted or
     * `"none"`, the dot has no stroke.
     */
    readonly edge?: EdgeSpec;
    /**
     * The slider thumb's inner dot; omitted, the thumb stays one disc. The radio's dot takes the
     * plate's ink instead.
     */
    readonly color?: ModeOrFlat<ColorExpr>;
  };
  readonly switch: {
    readonly track: TieredOrFlat<readonly [number, number]>;
    /** The track's off fill; a theme whose off track is its well writes `{ surface: "inset" }`. */
    readonly trackOffFace: ModeOrFlat<FaceExpr>;
    readonly small: {
      readonly track: TieredOrFlat<readonly [number, number]>;
      readonly knob: TieredOrFlat<SlotSize>;
    };
    /** One colour for both states; each state its own width. */
    readonly edge: Omit<EdgeSpec, "width"> & {
      readonly off: TieredOrFlat<number>;
      readonly on: TieredOrFlat<number>;
    };
    readonly knob: {
      readonly size: TieredOrFlat<SlotSize>;
      /** Retained numeric degenerate slot: Material grows knob when checked; others use `"same"`. */
      readonly on: TieredOrFlat<SlotSize>;
      readonly pressed: TieredOrFlat<SlotSize>;
      /** The knob under the pointer, grown about its centre; omitted, it is `size`. */
      readonly hover?: TieredOrFlat<SlotSize>;
      /**
       * The knob's opacity while held, so a glass knob turns clear as it lifts (Liquid Glass) and the
       * track shows through it; omitted, 1.
       */
      readonly pressedOpacity?: number;
      readonly background: ModeOrFlat<FaceExpr>;
      readonly gradient?: ModeOrFlat<string | null>;
      readonly border: ModeOrFlat<ColorExpr>;
      readonly shadow: ShadowExpr;
      readonly checkedBackground?: ModeOrFlat<FaceExpr>;
      readonly checkedBorder?: ModeOrFlat<ColorExpr>;
      readonly checkedGradient?: ModeOrFlat<string | null>;
    };
  };
  readonly rail: {
    /** The groove's unfilled fill; `{ surface: "inset" }` is a theme's inset well. */
    readonly face: ModeOrFlat<FaceExpr>;
    /** The surface whose shadow the groove rests in; `"none"` draws none. */
    readonly shade: SurfaceRole | "none";
    readonly edge: EdgeSpec;
  };
  readonly slider: {
    /** The groove's thickness. */
    readonly rail: TieredOrFlat<number>;
    readonly band: TieredOrFlat<number>;
    readonly knob: {
      readonly size: TieredOrFlat<SlotSize>;
      readonly pressed: TieredOrFlat<SlotSize>;
      /** The knob's opacity while dragged, as `switch.knob.pressedOpacity`; omitted, 1. */
      readonly pressedOpacity?: number;
      readonly background: ModeOrFlat<FaceExpr>;
      /** The knob's face while dragged; omitted, `background`. */
      readonly pressedBackground?: ModeOrFlat<FaceExpr>;
      readonly gradient?: ModeOrFlat<string | null>;
      readonly border: ModeOrFlat<ColorExpr | "none">;
      readonly shadow: ShadowExpr;
    };
  };
  readonly progress: {
    readonly height: number;
  };
  readonly spinner: {
    readonly trackOpacity: number;
  };
  readonly popup: {
    readonly corner: SlotCorner;
  };
  readonly list: {
    readonly item: {
      /** Focused or selected row. A pointer wash that differs lives on `hover`. */
      readonly highlight: ModeOrFlat<ColorExpr>;
      /** Pointer-over row. Defaults to `accent`; a theme may set another wash. */
      readonly hover: ModeOrFlat<ColorExpr>;
      readonly edge: ColorExpr | "none";
    };
  };
  readonly tabs: {
    readonly track: TrackSpec;
    /** The selected tab's label weight (UISegmentedControl's selected title is semibold); omitted, the `label` weight. */
    readonly selectedWeight?: TieredOrFlat<number>;
  };
  /** The track a toolbar or a `ToggleGroup` sits in. */
  readonly toolbar: {
    readonly track: TrackSpec;
  };
  readonly well: { readonly edge: ColorExpr | "none" };
}

export interface ContrastWaiver {
  readonly fg: string;
  readonly bg: string;
  readonly source: string;
}

export interface ThemeMeta {
  readonly overview?: string;
  readonly elevationNote?: string;
  readonly dos?: readonly string[];
  readonly donts?: readonly string[];
  readonly contrastWaivers?: readonly ContrastWaiver[];
  readonly scaleCitations?: Readonly<Record<string, string>>;
}

export interface ThemeSpec {
  readonly id: string;
  readonly label: string;
  readonly tokens: TokensSpec;
  readonly metrics: MetricsSpec;
  readonly elevation: Appearance<ElevationScale>;
  readonly surfaces: Record<SurfaceRole, SurfaceSpec>;
  readonly feedback: FeedbackSpec;
  readonly motion: MotionSpec;
  readonly controls: ControlsSpec;
  readonly meta?: ThemeMeta;
}

/** Deep partial helper preserving atomic leaf unions/tuples while allowing sparse tiered/nested patches. */
export type DeepPartial<T> = T extends readonly unknown[]
  ? T
  : T extends { readonly pointer: infer P; readonly touch: infer Q }
    ? { readonly pointer?: DeepPartial<P>; readonly touch?: DeepPartial<Q> }
    : T extends
          | { readonly color: AnyColorKey; readonly alpha: number }
          | { readonly tint: "brand" | ToneColorKey }
          | { readonly surface: SurfaceRole }
          | { readonly duration: number; readonly easing: string }
          | MotionSpringSpec
          | SurfaceTextureSpec
      ? T
      : // A material spec is all-optional, so it cannot be matched structurally; `fallbackOpacity` is a key no other spec has.
        "fallbackOpacity" extends keyof T
        ? T
        : T extends object
          ? { readonly [K in keyof T]?: DeepPartial<T[K]> }
          : T;

export interface ThemePatch extends Omit<DeepPartial<ThemeSpec>, "id" | "label" | "meta"> {
  readonly id: string;
  readonly label: string;
  readonly extends: ThemeSpec;
  /**
   * L1 axes. Expanded after `extends` and before this patch's own L2 fields, which win.
   * Stripped from the resolved `ThemeSpec`.
   */
  readonly paradigm?: ThemeParadigm;
  readonly meta?: ThemeMeta;
}

/** NSH `theme.json` payload consumed by `setTheme` and Tailwind. */
export interface NshThemeFile {
  readonly name: string;
  readonly cssVars: {
    readonly theme: Record<string, string>;
    readonly light: Record<string, string>;
    readonly dark: Record<string, string>;
  };
}

/** One runtime-switchable theme (`selectTheme`). */
export interface AppTheme {
  readonly id: string;
  readonly label: string;
  /** Compiled `theme.json` for NSH `setTheme` (shared radii and fonts, plus 21 colors per appearance). */
  readonly theme: NshThemeFile;
  /** Resolved semantic spec (`tokens` + `metrics` + `surfaces` + `feedback` + `motion` + `controls`). */
  readonly spec: ThemeSpec;
}

const APPEARANCE_KEYS: readonly (keyof CorePalette)[] = [
  "background",
  "card",
  "popover",
  "muted",
  "surface",
  "foreground",
  "muted-foreground",
  "faint",
  "primary",
  "primary-foreground",
  "secondary",
  "accent",
  "brand",
  "border",
  "line",
  "input",
  "ring",
  "info",
  "success",
  "warning",
  "destructive",
];

function compilePalette(palette: CorePalette): Record<string, string> {
  const out: Record<string, string> = {};
  for (const key of APPEARANCE_KEYS) {
    if (key === "brand") {
      out.brand = palette.brand ?? "var(--primary)";
    } else {
      out[key] = palette[key];
    }
  }
  return out;
}

/** Compile a `ThemeSpec`'s `tokens` into the minimal NSH `theme.json` structure. */
export function compileNshTheme(spec: ThemeSpec): NshThemeFile {
  const { font, radius, fixed, light, dark } = spec.tokens;
  const themeVars: Record<string, string> = {
    "font-sans": font?.sans ?? "system-ui",
    "font-mono": font?.mono ?? "monospace",
    radius: `${radius.control}px`,
    "radius-md": `${radius.control}px`,
    "radius-lg": `${radius.container}px`,
    "radius-xl": `${radius.modal}px`,
    scrim: fixed.scrim,
    media: fixed.media,
    "on-media": fixed["on-media"],
  };
  return {
    name: spec.label,
    cssVars: {
      theme: themeVars,
      light: compilePalette(light),
      dark: compilePalette(dark),
    },
  };
}

export const SHARED_TYPE_SCALE: Record<
  TypeRole,
  { readonly fontSize: Tiered<number>; readonly lineHeight: Tiered<number> }
> = {
  caption: { fontSize: { pointer: 11, touch: 12 }, lineHeight: { pointer: 16, touch: 16 } },
  detail: { fontSize: { pointer: 12, touch: 13 }, lineHeight: { pointer: 16, touch: 20 } },
  body: { fontSize: { pointer: 13, touch: 15 }, lineHeight: { pointer: 20, touch: 20 } },
  label: { fontSize: { pointer: 14, touch: 15 }, lineHeight: { pointer: 20, touch: 20 } },
  title: { fontSize: { pointer: 16, touch: 16 }, lineHeight: { pointer: 24, touch: 24 } },
  headline: { fontSize: { pointer: 20, touch: 22 }, lineHeight: { pointer: 28, touch: 28 } },
  display: { fontSize: { pointer: 26, touch: 28 }, lineHeight: { pointer: 32, touch: 36 } },
};

export const EASING_BEZIERS: Record<EasingName, readonly [number, number, number, number]> = {
  "out-cubic": [0.333333, 1, 0.666667, 1],
  "in-cubic": [0.333333, 0, 0.666667, 0],
  "in-out-cubic": [0.65, 0, 0.35, 1],
  standard: [0.2, 0, 0, 1],
  "emphasized-decelerate": [0.05, 0.7, 0.1, 1],
  "emphasized-accelerate": [0.3, 0, 0.8, 0.15],
  decelerate: [0, 0, 0, 1],
  accelerate: [1, 0, 1, 1],
  "point-to-point": [0.55, 0.55, 0, 1],
};

/** Merge a paradigm's sparse L2 fields onto a base spec. Identity and `meta` stay put. */
function withParadigm(base: ThemeSpec, patch: ParadigmPatch): ThemeSpec {
  return {
    ...base,
    tokens: mergeTokens(base.tokens, patch.tokens),
    metrics: mergeSpec(base.metrics, patch.metrics),
    elevation: mergeSpec(base.elevation, patch.elevation),
    surfaces: mergeSpec(base.surfaces, patch.surfaces),
    feedback: mergeSpec(base.feedback, patch.feedback),
    motion: mergeSpec(base.motion, patch.motion),
    controls: mergeSpec(base.controls, patch.controls),
  };
}

/**
 * Merge a sparse token patch onto its parent. A patch that states a palette (`light` or `dark`)
 * replaces the parent's derived colours with its own: `brand`, `tints` and `chart` are not
 * inherited then, because they are computed for the new palette and have to be stated with it.
 * A patch that states no palette keeps the parent's `brand`, `tints` and `chart`.
 */
function mergeTokens(base: TokensSpec, patch: ThemePatch["tokens"]): TokensSpec {
  const merged = mergeSpec(base, patch);
  if (!patch?.light && !patch?.dark) return merged;
  return {
    ...merged,
    light: patch.light ? { ...merged.light, brand: patch.light.brand } : merged.light,
    dark: patch.dark ? { ...merged.dark, brand: patch.dark.brand } : merged.dark,
    tints: patch.tints,
    chart: patch.chart as TokensSpec["chart"],
  };
}

/** Source patch of each theme built with `extends`, for tooling (`themePatch`). */
const patches = new WeakMap<AppTheme, ThemePatch>();

/**
 * Create a complete `ThemeSpec` and runtime `AppTheme` from either a full `ThemeSpec` or a sparse
 * patch extending another theme. When `paradigm` is set, the merge order is the extended theme,
 * then `expandParadigm`, then the patch's own L2 fields. Omitting `paradigm` keeps the previous merge.
 */
export function defineTheme(input: ThemeSpec | ThemePatch): AppTheme {
  const base =
    "extends" in input
      ? input.paradigm
        ? withParadigm(input.extends, expandParadigm(input.paradigm))
        : input.extends
      : undefined;
  const spec: ThemeSpec =
    base !== undefined && "extends" in input
      ? {
          id: input.id,
          label: input.label,
          tokens: mergeTokens(base.tokens, input.tokens),
          metrics: mergeSpec(base.metrics, input.metrics),
          elevation: mergeSpec(base.elevation, input.elevation),
          surfaces: mergeSpec(base.surfaces, input.surfaces),
          feedback: mergeSpec(base.feedback, input.feedback),
          motion: mergeSpec(base.motion, input.motion),
          controls: mergeSpec(base.controls, input.controls),
          meta: input.meta,
        }
      : (input as ThemeSpec);
  const theme: AppTheme = {
    id: spec.id,
    label: spec.label,
    theme: compileNshTheme(spec),
    spec,
  };
  if ("extends" in input) patches.set(theme, input);
  return theme;
}

/** The sparse patch a theme was built from, or `undefined` for a full spec (`nsh-gallery`). */
export function themePatch(theme: AppTheme): ThemePatch | undefined {
  return patches.get(theme);
}

/** What a theme's patch overrides: its parent spec after any paradigm expansion. */
export function inheritedSpec(theme: AppTheme): ThemeSpec | undefined {
  const patch = patches.get(theme);
  if (patch === undefined) return undefined;
  return patch.paradigm
    ? withParadigm(patch.extends, expandParadigm(patch.paradigm))
    : patch.extends;
}
