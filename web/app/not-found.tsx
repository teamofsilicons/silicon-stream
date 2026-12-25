import type { Metadata } from "next";
import { Compass } from "lucide-react";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { Nav } from "@/components/landing/nav";
import { Notice } from "@/components/layout/layout";
import styles from "./standalone.module.css";

export const metadata: Metadata = { title: "Not found", robots: { index: false } };

export default function NotFound() {
  return (
    <div className={styles.page}>
      <Nav />
      <main id="main">
        <Notice icon={<Compass size={24} strokeWidth={1.5} />} title="Nothing lives at this address" actions={<ButtonLink href="/">Go to your streams</ButtonLink>}>
          This is not a page of Silicon Stream. Check the link, or start again from your streams.
        </Notice>
      </main>
    </div>
  );
}
