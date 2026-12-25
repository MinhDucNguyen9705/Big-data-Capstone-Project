import type { Metadata } from "next";
import { CoinView } from "@/components/CoinView";
import { SYMBOLS, base } from "@/lib/symbols";

type Props = { params: Promise<{ symbol: string }> };
export const dynamicParams = false;
export const generateStaticParams = () => SYMBOLS.map((symbol) => ({ symbol }));
export const generateMetadata = async ({ params }: Props): Promise<Metadata> => ({ title: base((await params).symbol) });

export default async function Page({ params }: Props) {
  const { symbol } = await params;
  return <CoinView key={symbol} symbol={symbol} />;
}
