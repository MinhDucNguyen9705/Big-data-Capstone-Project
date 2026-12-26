import type { Metadata } from "next";
import { WhalesView } from "@/components/WhalesView";

export const metadata: Metadata = { title: "Whales" };
export default function Page() {
  return <WhalesView />;
}
