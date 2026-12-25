"use client";
import { useEffect, useSyncExternalStore } from "react";
import type { Exchange } from "./api";

export type Tick = { price: number; ts: number; previous?: number };
export type LiveStatus = "connecting" | "live" | "delayed" | "offline";
type Message = { type: string; source: string; prices: { symbol: string; exchange: Exchange; price: number; ts: number }[] };

const SILENCE_MS = 8000; // the API sends at least every 2 s, even without Redis

/** One socket per tab, shared by every component; only the components of a changed price render again. */
class LivePrices {
  private ticks = new Map<string, Tick>();
  private listeners = new Set<() => void>();
  private status: LiveStatus = "connecting";
  private socket?: WebSocket;
  private users = 0;
  private attempt = 0;
  private retry?: ReturnType<typeof setTimeout>;
  private silence?: ReturnType<typeof setTimeout>;

  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => void this.listeners.delete(listener);
  };
  tick = (symbol: string, exchange: Exchange) => this.ticks.get(`${symbol}|${exchange}`);
  getStatus = () => this.status;

  open() {
    if (++this.users === 1) this.connect();
  }
  close() {
    if (--this.users > 0) return;
    clearTimeout(this.retry);
    clearTimeout(this.silence);
    const socket = this.socket;
    this.socket = undefined;
    socket?.close();
  }

  private connect() {
    const url = process.env.NEXT_PUBLIC_WS_URL ?? `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/api/live`;
    const socket = new WebSocket(url);
    this.socket = socket;
    this.watch();
    socket.onmessage = (event) => {
      if (this.socket !== socket) return;
      this.attempt = 0;
      this.watch();
      this.receive(JSON.parse(event.data as string) as Message);
    };
    socket.onclose = () => {
      if (this.socket !== socket) return;
      this.set("offline");
      this.retry = setTimeout(() => this.connect(), Math.min(1000 * 2 ** this.attempt++, 15000));
    };
  }
  private watch() {
    clearTimeout(this.silence);
    this.silence = setTimeout(() => {
      this.set("offline");
      this.socket?.close();
    }, SILENCE_MS);
  }
  private set(status: LiveStatus) {
    if (status === this.status) return;
    this.status = status;
    this.emit();
  }
  private receive(message: Message) {
    if (message.type !== "prices") return;
    if (message.source !== "snapshot") this.status = message.source === "stream" ? "live" : "delayed";
    for (const p of message.prices) {
      const key = `${p.symbol}|${p.exchange}`, old = this.ticks.get(key);
      if (old && old.ts > p.ts) continue;
      if (old?.price !== p.price || old.ts !== p.ts)
        this.ticks.set(key, { price: p.price, ts: p.ts, previous: old?.price === p.price ? old.previous : old?.price });
    }
    this.emit();
  }
  private emit() {
    this.listeners.forEach((l) => l());
  }
}

export const live = new LivePrices();

export function useLiveConnection(): LiveStatus {
  useEffect(() => {
    live.open();
    return () => live.close();
  }, []);
  return useSyncExternalStore(live.subscribe, live.getStatus, () => "connecting" as const);
}
export const useTick = (symbol: string, exchange: Exchange = "binance") =>
  useSyncExternalStore(live.subscribe, () => live.tick(symbol, exchange), () => undefined);
