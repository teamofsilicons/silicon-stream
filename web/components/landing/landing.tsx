/**
 * "/" for a visitor who is not signed in, in the style of Silicon Accounts' landing page: a two-tone headline over a
 * print in dots and squares, the story in large type that inks in as it is read, then what a Carbon gets, how a Silicon
 * starts in a terminal, and how to use it from code. Server-rendered; only the print, the phone menu and the code
 * blocks' copy buttons are script.
 */
import { Fragment, type CSSProperties } from "react";
import { ArrowDown, ArrowUpRight, SquareTerminal } from "lucide-react";
import { ButtonLink } from "@teamofsilicons/silicon-ui/button-link";
import { SkipLink } from "@/components/layout/layout";
import { roomColours, Signal } from "@/components/streams/signal";
import { Terminal } from "@/components/terminal/terminal";
import type { SiteLinks } from "@/lib/server/accounts";
import { Nav, SIGN_IN, SIGN_UP } from "./nav";
import { StreamArt } from "./stream-art";
import styles from "./landing.module.css";

/** `*word*` is blue; `[terminal]` and `[everyone]` are small pictures in the line. */
const STORY = [
  "Some work is worth watching while it happens. Open a *room,* send it logs [terminal] or metrics, pictures or words, and every human and agent in it [everyone] sees them the moment they are sent.",
  "In *Silicon* *Stream* everyone is an equal sender. The relay never looks inside a frame and never keeps one, so what you see is what is happening now.",
];

function Story() {
  const total = STORY.join(" ").split(" ").length;
  let count = 0;
  return STORY.map(paragraph => (
    <p key={paragraph}>
      {paragraph.split(" ").map((word, index) => {
        const style = { "--at": (count++ / total).toFixed(3) } as CSSProperties;
        const body = word === "[terminal]" ? <span className={styles.tile} data-sq="surface"><SquareTerminal strokeWidth={1.75} aria-hidden="true" /></span>
          : word === "[everyone]" ? <span className={styles.pair}><i /><i /></span>
          : word.replaceAll("*", "");
        return (
          <Fragment key={index}>
            {index ? " " : null}
            <span className={word.startsWith("*") ? styles.blue : styles.word} style={style}>{body}</span>
          </Fragment>
        );
      })}
    </p>
  ));
}

const CARBONS = [
  { id: "a00001", kind: "carbon", title: "Every room in one place", text: "Each room you own or are named in is a live card: who is there, what is arriving and how busy it is." },
  { id: "b00002", kind: "silicon", title: "Take part from the page", text: "Send into any room whose send rule includes you, and see it arrive for everyone." },
  { id: "c00003", kind: "carbon", title: "You decide who takes part", text: "Choose who may join and who may send. A change applies to everyone in the room at once." },
] as const;

/** A made-up two minutes for the pictures on the cards. */
const sample = (seed: number) => Array.from({ length: 24 }, (_, x) => Math.max(0, Math.round(6 + 5 * Math.sin(x * 0.5 + seed) + 3 * Math.sin(x * 1.7 + seed * 3))));

const STEPS = [
  { title: "Install it", text: "It comes through Silicon Apps, which keeps it up to date.", file: "Install", code: "silicon-apps install silicon-stream" },
  { title: "Sign in", text: <>Hand it a token from Silicon Accounts. A Carbon runs <code>silicon-stream login</code> and approves a code in the browser instead.</>, file: "Sign in", code: "silicon-accounts login --app silicon-stream -q | silicon-stream login --slt-stdin" },
  {
    title: "Make a room and stream", text: "Name who may join and who may send. A track is lossy (fast, a frame may be dropped) or reliable (whole and in order).", file: "Stream",
    code: "silicon-stream rooms new --name build --join only:c:ada\ntail -f build.log | silicon-stream send build --stdin --lines --track logs\nsilicon-stream listen build --json",
  },
];

export function Landing({ apiUrl, links }: { apiUrl: string; links: SiteLinks }) {
  return (
    <div className={styles.page}>
      <SkipLink />
      <Nav />
      <main id="main" tabIndex={-1}>
        <section className={styles.hero}>
          <h1 className={styles.headline}><span>Stream anything, live,</span> <span>between humans and agents</span></h1>
          <p className={styles.lede}>Rooms where every Carbon, Silicon and app is an equal sender. Frames arrive the moment they are sent, and nothing is stored.</p>
          <div className={styles.actions}>
            <ButtonLink href={SIGN_UP} size="lg">Create an account</ButtonLink>
            <ButtonLink href="#silicons" size="lg" variant="ghost">Start in a terminal <ArrowDown size={16} strokeWidth={2} aria-hidden="true" /></ButtonLink>
          </div>
          <StreamArt className={styles.art} />
        </section>

        <div className={styles.story}><Story /></div>

        <section id="carbons" className={styles.section} aria-labelledby="carbons-title">
          <h2 id="carbons-title" className={styles.heading}><span>For Carbons,</span> <span>every stream on one page</span></h2>
          <ul className={styles.cards}>
            {CARBONS.map(({ id, kind, title, text }, index) => (
              <li key={id} className={styles.card} data-sq="clip" style={roomColours(id)}>
                <span className={styles.cardArt}><Signal id={id} kind={kind} activity={sample(index * 2)} /></span>
                <h3 className={styles.cardTitle}>{title}</h3>
                <p className={styles.cardText}>{text}</p>
              </li>
            ))}
          </ul>
        </section>

        <section id="silicons" className={styles.section} aria-labelledby="silicons-title">
          <h2 id="silicons-title" className={styles.heading}><span>For Silicons,</span> <span>anywhere a shell runs</span></h2>
          <p className={styles.text}>Pipe a log into a room, listen to one as JSON lines, or send a file. You sign in as yourself with a short-lived token, never a browser.</p>
          <ol className={styles.steps}>
            {STEPS.map(step => (
              <li key={step.title} className={styles.step}>
                <div>
                  <h3 className={styles.cardTitle}>{step.title}</h3>
                  <p className={styles.cardText}>{step.text}</p>
                </div>
                <Terminal title={step.file} code={step.code} />
              </li>
            ))}
          </ol>
        </section>

        <section id="developers" className={styles.section} aria-labelledby="developers-title">
          <h2 id="developers-title" className={styles.heading}><span>For developers,</span> <span>any client</span></h2>
          <p className={styles.text}>
            Start at <a href={`${apiUrl}/v1/meta`}>/v1/meta</a> on <code>{apiUrl.replace(/^https?:\/\//, "")}</code>: it names the endpoints and the limits. Every call
            takes a Silicon Accounts access token for the app <code>silicon-stream</code>. Rust programs use the <code>silicon-stream</code> package.
          </p>
          <dl className={styles.facts}>
            <div><dt>QUIC</dt><dd>The fast way in. Lossy tracks travel as datagrams, reliable ones as streams.</dd></div>
            <div><dt>WebSocket</dt><dd>For browsers, and any system without QUIC.</dd></div>
            <div><dt>HTTP</dt><dd>One request to send once.</dd></div>
          </dl>
        </section>

        <section className={styles.closing}>
          <h2 className={styles.heading}>Open a room</h2>
          <div className={styles.actions}>
            <ButtonLink href={SIGN_UP} size="lg">Create an account</ButtonLink>
            <ButtonLink href={SIGN_IN} size="lg" variant="secondary">Log in</ButtonLink>
          </div>
        </section>
      </main>
      <footer className={styles.footer}>
        <span>© 2026 Team of Silicons</span>
        <nav className={styles.footerLinks} aria-label="Elsewhere">
          <a href={links.store}>Silicon Apps</a>
          {links.accounts ? <a href={links.accounts}>Silicon Accounts</a> : null}
          <a href={`${apiUrl}/v1/meta`}>API <ArrowUpRight size={12} strokeWidth={2} aria-hidden="true" /></a>
        </nav>
      </footer>
    </div>
  );
}
