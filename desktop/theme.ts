// Which token of the theme in theme.json each part of the window uses.
//
// The palette, the radii and the appearance live in theme.json (Apple, installed
// with `shadcn-nsh init --theme apple`); this file only names the roles App.tsx
// asks for. A class here is a theme token, so every one of them follows the
// theme and turns with the appearance on its own: there is no second colour set
// to keep in step.

import { token } from "nsh";

import type { Tone } from "./snapshot";

export const theme = {
  canvas: "bg-background",
  surface: "bg-card",
  border: "border-border",

  rail: "bg-muted",
  railTitle: "text-foreground",
  railItem: "text-muted-foreground",
  railItemHover: "pointer-fine:hover:bg-accent active:bg-accent",
  railItemSelected: "bg-primary active:bg-primary",
  railItemSelectedText: "text-primary-foreground",

  heading: "text-foreground",
  // Digits of one width, so times, run numbers and revisions line up down a column.
  value: "text-foreground tabular-nums",
  label: "text-muted-foreground",
  muted: "text-muted-foreground",
  secondary: "text-foreground",

  button: "border-border bg-card pointer-fine:hover:bg-accent active:bg-accent",
  buttonDisabled: "border-border bg-muted",
  buttonDisabledText: "text-muted-foreground",

  chip: "border-border bg-card pointer-fine:hover:bg-accent",
  chipText: "text-foreground",
  chipSelected: "border-primary bg-primary",
  chipSelectedText: "text-primary-foreground",

  errorSurface: "border-destructive bg-card",
  errorText: "text-destructive",
  demoSurface: "border-warning bg-card",
  demoText: "text-warning",

  spinner: "border-muted-foreground border-t-transparent",

  tone: {
    attention: "text-warning",
    pending: "text-info",
    ok: "text-success",
    neutral: "text-muted-foreground",
  } as Record<Tone, string>,
  pill: {
    attention: "bg-muted text-warning",
    pending: "bg-muted text-info",
    ok: "bg-muted text-success",
    neutral: "bg-muted text-muted-foreground",
  } as Record<Tone, string>,

  // Read where they are drawn, so the ring follows the appearance.
  get focus() {
    return { outlineWidth: 2, outlineOffset: 2, outlineColor: token("ring") };
  },
  get navFocus() {
    return { outlineWidth: 2, outlineOffset: 2, outlineColor: token("ring") };
  },

  // The Apple theme's press scale (DESIGN.md: 0.97), on the ease-out curve at 150 ms.
  // Hover and press only fire from a fine pointer, and reduced motion keeps the
  // colour change but drops the scale.
  // `transition` here is nsh's fixed list (colour, border, opacity, transform,
  // shadow), not `all`; an arbitrary property list is not a class this engine knows.
  press: "transition duration-150 ease-[cubic-bezier(0.23,1,0.32,1)] active:scale-[0.97] motion-reduce:active:scale-100",
  spin: "motion-safe:animate-spin",
  pulse: "motion-safe:animate-pulse",
};

export type Theme = typeof theme;
