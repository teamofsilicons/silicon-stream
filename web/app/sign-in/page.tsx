/**
 * /sign-in: where a sign-in that did not finish lands (fixed words per error code; the address's own text is never
 * shown), where an ended session lands, and where signing out ends up. One calm message, as on Silicon Accounts.
 */
import type { Metadata } from "next";
import { LogIn } from "lucide-react";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { Nav } from "@/components/landing/nav";
import { Notice, SkipLink } from "@/components/layout/layout";
import styles from "../standalone.module.css";

export const metadata: Metadata = { title: "Sign in" };

const WORDS: Record<string, string> = {
  access_denied: "You cancelled the sign-in. Nothing was shared.",
  state_mismatch: "That sign-in was started in another browser or took too long. Start again here.",
  accounts_unreachable: "Silicon Accounts did not answer. Try again in a moment.",
  exchange_failed: "Silicon Accounts did not accept the sign-in. Try again.",
  missing_code: "The sign-in came back without what it needed. Try again.",
};

export default async function SignIn({ searchParams }: { searchParams: Promise<Record<string, string | string[] | undefined>> }) {
  const params = await searchParams;
  const one = (key: string) => (typeof params[key] === "string" ? (params[key] as string) : undefined);
  const error = one("error");
  const reason = one("reason");
  const back = one("return_to");
  const title = one("signed_out") ? "You're signed out" : reason === "session_ended" ? "Your sign-in ended" : error ? "The sign-in did not finish" : "Sign in to Silicon Stream";
  const text = one("signed_out")
    ? "You signed out of Silicon Stream in this browser. Your Silicon Accounts sign-in is untouched."
    : reason === "session_ended"
      ? "Sign in again to get back to your streams."
      : error
        ? (WORDS[error] ?? "Something went wrong while signing in. Try again.")
        : "Use your Silicon Accounts account: Google, Apple or email.";
  const href = `/auth/sign-in${back ? `?return_to=${encodeURIComponent(back)}` : ""}`;
  return (
    <div className={styles.page}>
      <SkipLink />
      <Nav />
      <main id="main" tabIndex={-1}>
        <Notice
          icon={<LogIn size={24} strokeWidth={1.5} />}
          title={title}
          actions={<><ButtonLink href={href} size="lg">Sign in</ButtonLink><ButtonLink href="/" size="lg" variant="secondary">About Silicon Stream</ButtonLink></>}
        >
          {text}
        </Notice>
      </main>
    </div>
  );
}
