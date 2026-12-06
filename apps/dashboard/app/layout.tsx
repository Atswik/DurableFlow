import type { Metadata } from "next";
import { Shell } from "../components/shell";
import "./styles.css";

export const metadata: Metadata = { title: "DurableFlow", description: "Inspect job execution and history." };
export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return <html lang="en"><body><Shell>{children}</Shell></body></html>;
}
