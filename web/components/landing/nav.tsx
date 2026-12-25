/**
 * The bar over the pages outside the app (the landing page, signing in, not found), as Silicon Accounts draws its own
 * (its landing/reading-nav.tsx): the wordmark, the page's sections in a grey group, and the two ways in. Under 52rem the
 * sections move into a menu. Server-rendered; the moving highlight is CSS.
 */
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { StreamMark } from "@/components/brand";
import { appConfig } from "@/lib/app.config";
import { NavMenu } from "./nav-menu";
import styles from "./nav.module.css";

export const SIGN_IN = "/auth/sign-in";
export const SIGN_UP = "/auth/sign-in?intent=signup";

const LINKS = [
  { href: "/#carbons", label: "For Carbons" },
  { href: "/#silicons", label: "For Silicons" },
  { href: "/#developers", label: "Developers" },
];

function Links() {
  return LINKS.map(({ href, label }) => <a key={href} href={href} className={styles.item} data-sq="surface">{label}</a>);
}

function Actions() {
  return (
    <>
      <ButtonLink size="sm" href={SIGN_UP}>Create an account</ButtonLink>
      <ButtonLink size="sm" variant="secondary" href={SIGN_IN}>Log in</ButtonLink>
    </>
  );
}

export function Nav() {
  return (
    <header className={styles.header}>
      <nav className={styles.bar} aria-label={appConfig.name}>
        <a className={styles.wordmark} href="/" aria-label={`${appConfig.name}, home`}>
          <StreamMark className={styles.mark} />
          {appConfig.name}
        </a>
        <div className={styles.group} data-sq="surface"><Links /></div>
        <div className={styles.actions}><Actions /></div>
        <NavMenu>
          <Links />
          <div className={styles.menuActions}><Actions /></div>
        </NavMenu>
      </nav>
    </header>
  );
}
