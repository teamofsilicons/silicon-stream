/**
 * Commands to copy, drawn as Silicon UI's CodeBlock. The site's own because that one weighs 10 KB, and brings the landing
 * page 45 KB more of an animation library it has no other use for.
 */
import { CopyCommands } from "./copy-commands";
import styles from "./terminal.module.css";

export function Terminal({ title, code }: { title: string; code: string }) {
  return (
    <figure className={styles.terminal} data-sq="surface">
      <figcaption className={styles.head}>
        {title}
        <CopyCommands code={code} />
      </figcaption>
      <pre className={styles.code} tabIndex={0} aria-label={`${title}: commands`}><code>{code}</code></pre>
    </figure>
  );
}
