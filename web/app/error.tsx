"use client";

/** Something broke while showing a page: say so, and offer the two ways out. Links, as this loads with every page. */
import { useEffect } from "react";
import { TriangleAlert } from "lucide-react";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { Notice } from "@/components/layout/layout";
import styles from "./standalone.module.css";

export default function ErrorPage({ error }: { error: Error & { digest?: string } }) {
  useEffect(() => console.error(error), [error]);
  return (
    <div className={styles.page}>
      <main id="main">
        <Notice
          icon={<TriangleAlert size={24} strokeWidth={1.5} />}
          title="This page did not load"
          actions={<><ButtonLink href="">Try again</ButtonLink><ButtonLink href="/" variant="secondary">Go to your streams</ButtonLink></>}
        >
          Something went wrong on our side. Your rooms are not affected.{error.digest ? ` Reference: ${error.digest}` : ""}
        </Notice>
      </main>
    </div>
  );
}
