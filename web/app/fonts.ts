import localFont from "next/font/local";

/** Allo, Silicon Accounts' face, cut to what this site sets (assets/fonts/allo/README.md). */
const allo = localFont({ src: "../assets/fonts/allo/allo-latin.woff2", weight: "400 600", variable: "--font-allo", display: "swap" });

/** Its accented letters, fetched only when a page shows one. */
const alloExt = localFont({
  src: "../assets/fonts/allo/allo-latin-ext.woff2",
  weight: "400 600",
  variable: "--font-allo-ext",
  display: "swap",
  preload: false,
  adjustFontFallback: false,
  declarations: [{ prop: "unicode-range", value: "U+0100-017F" }],
});

export const fontVariables = `${allo.variable} ${alloExt.variable}`;
