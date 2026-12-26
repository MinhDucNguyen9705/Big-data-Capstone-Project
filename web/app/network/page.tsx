import type { Metadata } from "next";
import { NetworkView } from "@/components/NetworkView";

export const metadata: Metadata = { title: "Network" };
export default function Page() {
  return <NetworkView />;
}
