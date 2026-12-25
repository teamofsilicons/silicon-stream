/**
 * Layout primitives, as Silicon Accounts lays out its pages:
 *   <Page>      the one page container under a PageBar: a centred 896px column
 *   <Notice>    one calm message in the middle of the page: not found, errors, signing in, a room that is gone
 *   <SkipLink>  "Skip to content", the first Tab stop of the pages outside the app shell (AppShell has its own)
 */
import type { ReactNode } from "react";
import styles from "./layout.module.css";

export function Page({ children }: { children: ReactNode }) {
  return <div className={styles.page}>{children}</div>;
}

export function Notice({ icon, title, children, actions }: { icon: ReactNode; title: string; children: ReactNode; actions: ReactNode }) {
  return (
    <div className={styles.notice}>
      <span className={styles.noticeIcon} data-sq="surface" aria-hidden="true">{icon}</span>
      <h1 className={styles.noticeTitle}>{title}</h1>
      <p className={styles.noticeText}>{children}</p>
      <div className={styles.noticeActions}>{actions}</div>
    </div>
  );
}

export function SkipLink() {
  return <a href="#main" className="skip-link" data-sq="surface">Skip to content</a>;
}
