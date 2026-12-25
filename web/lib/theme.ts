"use client";
import { useSyncExternalStore } from "react";

type Theme = "light" | "dark";
const listeners = new Set<() => void>();
const current = (): Theme => (document.documentElement.dataset.theme === "dark" ? "dark" : "light");

export function useTheme() {
  const theme = useSyncExternalStore(
    (l) => (listeners.add(l), () => void listeners.delete(l)),
    current,
    () => "light" as Theme,
  );
  const toggle = () => {
    const next = current() === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try {
      localStorage.setItem("crypto.theme", next);
    } catch {}
    listeners.forEach((l) => l());
  };
  return { theme, toggle };
}
/** Value of a CSS custom property, for the canvas charts. */
export const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
