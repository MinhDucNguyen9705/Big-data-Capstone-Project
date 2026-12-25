"use client";
import { useSyncExternalStore } from "react";

const KEY = "crypto.watchlist";
const listeners = new Set<() => void>();
const read = () => {
  try {
    return localStorage.getItem(KEY) ?? "[]";
  } catch {
    return "[]"; // storage blocked: the list lives for this page only
  }
};
let memory: string | undefined;
const snapshot = () => (memory ??= read());

export function useWatchlist() {
  const raw = useSyncExternalStore(
    (listener) => {
      const other = (e: StorageEvent) => {
        if (e.key === KEY) {
          memory = undefined;
          listener();
        }
      };
      listeners.add(listener);
      addEventListener("storage", other);
      return () => {
        listeners.delete(listener);
        removeEventListener("storage", other);
      };
    },
    snapshot,
    () => "[]",
  );
  let list: string[] = [];
  try {
    list = JSON.parse(raw) as string[];
  } catch {}
  const toggle = (symbol: string) => {
    memory = JSON.stringify(list.includes(symbol) ? list.filter((s) => s !== symbol) : [...list, symbol]);
    try {
      localStorage.setItem(KEY, memory);
    } catch {}
    listeners.forEach((l) => l());
  };
  return { list, toggle };
}
