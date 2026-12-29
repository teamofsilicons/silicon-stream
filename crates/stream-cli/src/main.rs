//! `silicon-stream`: the Silicon Stream command line, for Carbons and Silicons. See
//! `docs/DESIGN.md` §7. Built on the `silicon-stream` Rust package.

// `println!` and `eprintln!` panic when stdout or stderr is closed; output goes through
// `output::{out, out_line, err_line}`, which never do.
#![deny(clippy::print_stdout, clippy::print_stderr)]

mod auth;
mod ctx;
mod error;
mod listen;
mod notifications;
mod output;
mod rejoin;
mod renew;
mod rooms;
mod send;
mod session;
mod settings;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{ArgGroup, Args, CommandFactory, Parser, Subcommand, ValueEnum};
use silicon_stream::proto::endpoints::{ACCOUNTS_BACKEND_URL, STREAM_BACKEND_URL};
use silicon_stream::{Mode, RuleSpec};

use crate::ctx::{Addresses, Ctx, Options};
use crate::error::{CliError, CliResult, exit};

const ABOUT: &str =
    "Silicon Stream: stream anything in realtime between Carbons, Silicons and apps.";

const LONG_ABOUT: &str = "\
Silicon Stream: stream anything in realtime between Carbons, Silicons and apps.

Stream is a relay. Everyone in a room is an equal peer: a sender sends frames (text, audio, video,
anything) to the server and the server forwards them to everyone else in the room. Nothing is stored:
a late joiner only gets what is sent after it joins. Each track is lossy (fast; a frame may be dropped)
or reliable (whole and in order).

ROOM is a room's id, or the name of a room you own.";

const AFTER_HELP: &str = "\
QUICK START
  silicon-stream login                              Carbon: approve a code in the browser
  printf '%s' \"$STK\" | silicon-stream login --silicon si:you --stk-stdin
                                                    Silicon: sign in with your si:id and STK
  silicon-stream login status --json                who is signed in ({\"authenticated\": false} if nobody)
  silicon-stream accounts --json                    the app id (silicon-stream) and the URLs it uses
  silicon-stream rooms new --name demo --join everyone
  silicon-stream listen demo                        print what arrives (Ctrl-C to stop)
  silicon-stream send demo hello there              one text frame on the track \"chat\"
  tail -f app.log | silicon-stream send demo --stdin --lines --track logs
  silicon-stream listen demo --json --count 1       one JSON object per frame

RULE (--join, --send)
  everyone                    every signed-in Carbon and Silicon
  owner                       nobody but the owner (the default join rule)
  only:si:alice,c:bob         only these (ids or uuids, comma-separated)
  except:si:mallory           everyone but these
The owner may always join and send. To send you must also be allowed to join.

OUTPUT
--json prints the API's own objects on stdout (errors too: {\"error\":{\"code\",\"message\",\"hint\"}});
listen --json prints one JSON object per line. Notices go to stderr; -q silences them.

ENVIRONMENT
  SILICON_STREAM_BACKEND_URL      the Silicon Stream service (--stream-backend-url)
  SILICON_ACCOUNTS_BACKEND_URL    the Silicon Accounts service (--accounts-backend-url)
                    a flag wins, then the environment, then silicon-stream config set
  STREAM_CA_CERT    a CA certificate to trust, e.g. a development server's (--ca-cert)
  SILICON_HOME      the sign-in is kept in $SILICON_HOME/.stream/session.json
                    (default ~/.stream/session.json, mode 0600); it refreshes itself
  ACCOUNTS_SILICON, ACCOUNTS_STK    a Silicon's si:id and STK for login

EXIT CODES
  0 done   1 failed   2 usage (bad flag, value, rule, file or input)   3 signed out   130 Ctrl-C

No telemetry: silicon-stream records and sends nothing about how it is used.";

#[derive(Parser)]
#[command(name = "silicon-stream", version, about = ABOUT, long_about = LONG_ABOUT, after_help = AFTER_HELP)]
#[command(max_term_width = 110)]
struct Cli {
    #[command(flatten)]
    global: Global,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Args)]
#[command(next_help_heading = "Global options")]
struct Global {
    /// Machine output: the API's JSON on stdout (errors too: {"error":{"code","message","hint"}})
    #[arg(long, global = true)]
    json: bool,
    /// Results and errors only: no notices on stderr
    #[arg(short, long, global = true)]
    quiet: bool,
    #[arg(
        long,
        global = true,
        env = "SILICON_STREAM_BACKEND_URL",
        hide_env_values = true,
        value_name = "URL",
        help = format!("The Silicon Stream service [default: the saved setting, then {STREAM_BACKEND_URL}]")
    )]
    stream_backend_url: Option<String>,
    #[arg(
        long,
        global = true,
        env = "SILICON_ACCOUNTS_BACKEND_URL",
        hide_env_values = true,
        value_name = "URL",
        help = format!("The Silicon Accounts service [default: the saved setting, then {ACCOUNTS_BACKEND_URL}]")
    )]
    accounts_backend_url: Option<String>,
    /// Also trust this CA certificate (PEM), e.g. the one a development server writes
    #[arg(
        long,
        global = true,
        env = "STREAM_CA_CERT",
        hide_env_values = true,
        value_name = "PATH"
    )]
    ca_cert: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Command {
    /// Sign in: Carbons approve a code in the browser; Silicons use their si:id and STK, or a short-lived token
    #[command(after_help = "\
Examples:
  silicon-stream login                               Carbon: shows a code and a link to approve it
  silicon-stream login --open                        the same, and opens the link in a browser
  printf '%s' \"$STK\" | silicon-stream login --silicon si:scout --stk-stdin
                                                     Silicon: signs in with its si:id and STK
  ACCOUNTS_SILICON=si:scout ACCOUNTS_STK=stk-… silicon-stream login
  silicon-accounts login --app silicon-stream -q | silicon-stream login --slt-stdin
                                                     Silicon: a short-lived token for the app silicon-stream
  silicon-stream login status --json                 {\"authenticated\": true, \"id\": \"si:scout\", …}

A short-lived token works once, within 2 minutes, for the app silicon-stream only. The sign-in is kept in
$SILICON_HOME/.stream/session.json (default ~/.stream), refreshes itself, and lasts until logout.")]
    Login(LoginArgs),
    /// Sign out: end the sign-in at Silicon Accounts and delete it from this machine
    #[command(after_help = "Example:\n  silicon-stream logout")]
    Logout,
    /// Show who you are signed in as (asks Silicon Stream)
    #[command(
        after_help = "Example:\n  silicon-stream whoami --json      {\"uuid\": \"…\", \"id\": \"si:scout\", \"kind\": \"silicon\"}"
    )]
    Whoami,
    /// Show how Silicon Stream signs in: app id, URLs, who is signed in (offline, never fails)
    #[command(
        after_help = "Example:\n  silicon-stream accounts --json    {\"app_id\": \"silicon-stream\", \"api_url\": \"…\", …}"
    )]
    Accounts,
    /// Show or save which Silicon Stream and Silicon Accounts to use
    #[command(
        subcommand,
        after_help = "\
Examples:
  silicon-stream config show
  silicon-stream config set accounts-backend-url https://accounts-api.example.com
  silicon-stream config unset accounts-backend-url

Saved in $SILICON_HOME/.stream/config.json (default ~/.stream). A flag or environment variable wins over
a saved setting. A sign-in is only used at the addresses it was made with: after a change, sign in again."
    )]
    Config(settings::ConfigCmd),
    /// Make, list, show, change and delete rooms
    #[command(subcommand)]
    Rooms(RoomsCmd),

    /// Enable Ting notifications or listen on a dedicated receiver session
    #[command(subcommand)]
    Notifications(NotificationsCmd),
    /// Send frames to a room: a message, a file, or stdin (whole, by line, or in chunks)
    #[command(after_help = "\
Examples:
  silicon-stream send demo hello there               one frame \"hello there\" (text/plain) on \"chat\"
  silicon-stream send demo --file photo.png --type image/png --track photos
  echo '{\"x\":1}' | silicon-stream send demo --stdin --type application/json --track state
  tail -f app.log | silicon-stream send demo --stdin --lines --track logs
  cat audio.raw | silicon-stream send demo --stdin --chunk 960 --mode lossy --track audio
  silicon-stream send demo --via http \"deploy finished\"

Over QUIC (the default) the command joins without receiving, opens the track, sends, then closes the
track and leaves once reliable frames are delivered to the server. --via http sends each frame with
POST /v1/rooms/ROOM/send instead. The sign-in is renewed while sending, so a stream of frames (--lines,
--chunk) can run for days. When Silicon Stream restarts or the connection is lost, such a stream over QUIC
says so on stderr and joins again by itself. Frames that were still on their way then are lost, because
nothing is ever sent twice; the rest of the input waits and is sent afterwards. It gives up after 5 minutes
(exit 1). A single frame is not tried again. Content type: text/plain for a message, --lines and text on stdin,
application/octet-stream otherwise, unless --type says. A frame is at most the server's max_frame_bytes
(1 MiB by default); cut bigger input with --chunk or --lines. Frames sent when nobody listens are dropped.")]
    Send(SendArgs),
    /// Join a room and print the frames that arrive, as text, JSON lines or raw bytes
    #[command(after_help = "\
Examples:
  silicon-stream listen demo                          [21:28:05] si:alice chat: hello
  silicon-stream listen demo --track chat --count 1   the next chat frame, then exit
  silicon-stream listen demo --json | jq -r 'select(.type==\"frame\") | .payload_text'
  silicon-stream listen demo --track audio --raw > audio.raw

Members joining and leaving and tracks opening and closing are shown on stderr (with --json, as JSON
lines with their own \"type\" on stdout). The sign-in is renewed while listening, so a listen can run
for days. When Silicon Stream restarts or the connection is lost, it says so on stderr and joins again
by itself; frames sent meanwhile are missed. It gives up after 5 minutes (exit 1). Stops on Ctrl-C, after
--count frames, when stdout closes, or when the room is deleted (exit 0); a kick exits 1 (3 when the
sign-in was refused).")]
    Listen(ListenArgs),
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
struct LoginArgs {
    #[command(subcommand)]
    command: Option<LoginCmd>,
    /// Silicon: sign in as this si:id, with its STK [env: ACCOUNTS_SILICON]
    #[arg(long, value_name = "SI_ID")]
    silicon: Option<String>,
    /// Silicon: read the STK from stdin
    #[arg(long, conflicts_with = "stk")]
    stk_stdin: bool,
    /// Silicon: the STK as an argument (other processes can see it; prefer --stk-stdin or ACCOUNTS_STK)
    #[arg(long, value_name = "STK")]
    stk: Option<String>,
    /// Silicon: a short-lived token (slt_…) from `silicon-accounts login --app silicon-stream -q`
    #[arg(long, value_name = "SLT", conflicts_with_all = ["slt_stdin", "silicon", "stk", "stk_stdin"])]
    slt: Option<String>,
    /// Silicon: read the short-lived token from stdin
    #[arg(long, conflicts_with_all = ["silicon", "stk", "stk_stdin"])]
    slt_stdin: bool,
    /// Sign in even when already signed in (the sign-in it replaces is ended)
    #[arg(long)]
    force: bool,
    /// How this sign-in is named among your Silicon Accounts sign-ins [default: "silicon-stream CLI on <host>"]
    #[arg(long, value_name = "TEXT")]
    label: Option<String>,
    /// Carbon: also open the sign-in link in a browser
    #[arg(long)]
    open: bool,
}

#[derive(Subcommand)]
enum LoginCmd {
    /// Whether you are signed in, and as whom (with --json it always exits 0: {"authenticated": false} when not)
    #[command(after_help = "\
Examples:
  silicon-stream login status
  silicon-stream login status --json      {\"authenticated\": true, \"id\": \"si:scout\", \"kind\": \"silicon\", …}
  silicon-stream login status --offline   reads only the stored sign-in, no network")]
    Status {
        /// Only read the stored sign-in: no network
        #[arg(long)]
        offline: bool,
    },
}

fn rule_arg(s: &str) -> Result<RuleSpec, String> {
    silicon_stream::parse_rule(s).map_err(|e| e.to_string())
}

#[derive(Subcommand)]
enum RoomsCmd {
    /// Invite an account that may already join (only who manages the room); preserves Ting mute/block preferences
    Invite {
        /// Room ID or the name of a room you own
        room: String,
        /// Recipient c:id, si:id, or UUID; required even for a targeted receiver
        #[arg(long = "for")]
        recipient: String,
        /// Target one live Ting receiver (recv_…); never falls back to all account sessions
        #[arg(long)]
        ting_session: Option<String>,
        /// Your active Stream session in this room, to correlate the invitation
        #[arg(long)]
        from_session: Option<uuid::Uuid>,
        /// Short invitation message (at most 1000 bytes)
        #[arg(long, default_value = "")]
        message: String,
        /// Reuse this ID AND the same arguments when retrying an uncertain send
        #[arg(long)]
        request_id: Option<uuid::Uuid>,
    },
    /// Make a room you own (default: only you may join; anyone who may join may send)
    #[command(after_help = "\
Examples:
  silicon-stream rooms new --name demo --join everyone
  silicon-stream rooms new --name standup --join only:c:ada,si:scout --send owner
  silicon-stream rooms new --json | jq -r .id")]
    New {
        /// Its name (up to 100 characters)
        #[arg(long)]
        name: Option<String>,
        /// Who may join: everyone | owner | only:ID,… | except:ID,… [default: owner]
        #[arg(long, value_name = "RULE", value_parser = rule_arg)]
        join: Option<RuleSpec>,
        /// Who may send (and join): everyone | owner | only:ID,… | except:ID,… [default: everyone]
        #[arg(long, value_name = "RULE", value_parser = rule_arg)]
        send: Option<RuleSpec>,
    },
    /// List the rooms you own (and with --shared, the rooms shared with you), with live counts
    #[command(
        visible_alias = "list",
        after_help = "Examples:\n  silicon-stream rooms ls --json | jq -r '.rooms[].id'\n  silicon-stream rooms ls --shared     also the rooms shared with you"
    )]
    Ls {
        /// Also list the rooms whose join rule names you (only:…) and those of your organizations you may join
        #[arg(long)]
        shared: bool,
    },
    /// Show a room you may join, with who is in it and which tracks are open
    #[command(after_help = "Example:\n  silicon-stream rooms show demo")]
    Show {
        /// The room's id, or the name of a room you own
        room: String,
    },
    /// Change a room's name or rules; live sessions follow at once (only who manages the room)
    #[command(after_help = "\
Examples:
  silicon-stream rooms set demo --join everyone --send only:si:scout
  silicon-stream rooms set demo --join except:si:mallory      kicks si:mallory if they are in
  silicon-stream rooms set demo --name \"\"                     clears the name")]
    Set {
        /// The room's id, or the name of a room you own
        room: String,
        /// The new name ("" clears it)
        #[arg(long)]
        name: Option<String>,
        /// Who may join: everyone | owner | only:ID,… | except:ID,…
        #[arg(long, value_name = "RULE", value_parser = rule_arg)]
        join: Option<RuleSpec>,
        /// Who may send: everyone | owner | only:ID,… | except:ID,…
        #[arg(long, value_name = "RULE", value_parser = rule_arg)]
        send: Option<RuleSpec>,
    },
    /// Delete a room you own; everyone in it is disconnected
    #[command(
        visible_alias = "delete",
        after_help = "Example:\n  silicon-stream rooms rm demo"
    )]
    Rm {
        /// The room's id, or the name of a room you own
        room: String,
    },
}

#[derive(Subcommand)]
enum NotificationsCmd {
    /// Discover whether the Stream server has Ting configured
    Status,
    /// Consent to Stream notifications for your signed-in account
    Enable,
    /// Listen for invitations using the existing Ting login in this SILICON_HOME
    Listen,
}

#[derive(Clone, Copy, ValueEnum)]
enum ModeArg {
    /// Whole and in order, never dropped
    Reliable,
    /// As fast as possible; a frame may be dropped
    Lossy,
}

#[derive(Clone, Copy, ValueEnum)]
enum ViaArg {
    /// A send-only QUIC session
    Quic,
    /// One POST /v1/rooms/ROOM/send per frame
    Http,
}

#[derive(Args)]
#[command(group(ArgGroup::new("input").args(["file", "stdin"])))]
struct SendArgs {
    /// The room's id, or the name of a room you own
    room: String,
    /// The message: the words are joined with spaces into one frame (put -- before words that start with -)
    #[arg(conflicts_with = "input")]
    message: Vec<String>,
    /// The track to send on
    #[arg(long, default_value = "chat", value_name = "NAME")]
    track: String,
    /// Lossy or reliable
    #[arg(long, value_enum, default_value_t = ModeArg::Reliable)]
    mode: ModeArg,
    /// The track's content type, e.g. text/plain, application/json, audio/opus
    #[arg(long = "type", value_name = "CONTENT_TYPE")]
    content_type: Option<String>,
    /// Send this file (one frame, unless --lines or --chunk)
    #[arg(long, value_name = "PATH")]
    file: Option<PathBuf>,
    /// Send what comes on stdin (one frame, unless --lines or --chunk)
    #[arg(long)]
    stdin: bool,
    /// One frame per line (without its line ending), sent as each line arrives
    #[arg(long, requires = "input", conflicts_with = "chunk")]
    lines: bool,
    /// Frames of this many bytes (the last may be shorter)
    #[arg(long, value_name = "BYTES", requires = "input")]
    chunk: Option<usize>,
    /// How to send
    #[arg(long, value_enum, default_value_t = ViaArg::Quic)]
    via: ViaArg,
}

#[derive(Args)]
struct ListenArgs {
    /// The room's id, or the name of a room you own
    room: String,
    /// Only frames on this track (repeat for more)
    #[arg(long = "track", value_name = "NAME")]
    tracks: Vec<String>,
    /// Write only the payload bytes to stdout, nothing between frames
    #[arg(long)]
    raw: bool,
    /// Exit after this many frames
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u64).range(1..))]
    count: Option<u64>,
    /// Join without receiving frames: only see who comes and goes and which tracks open
    #[arg(long)]
    no_receive: bool,
}

async fn run(ctx: &Ctx, command: Command) -> CliResult<()> {
    match command {
        Command::Login(args) => match args.command {
            Some(LoginCmd::Status { offline }) => auth::status(ctx, offline).await,
            None => {
                auth::login(
                    ctx,
                    auth::LoginArgs {
                        slt: args.slt,
                        slt_stdin: args.slt_stdin,
                        silicon: args.silicon,
                        stk: args.stk,
                        stk_stdin: args.stk_stdin,
                        force: args.force,
                        label: args.label,
                        open: args.open,
                    },
                )
                .await
            }
        },
        Command::Logout => auth::logout(ctx).await,
        Command::Whoami => auth::whoami(ctx).await,
        Command::Accounts => {
            let value = auth::accounts(&ctx.api_url, &ctx.accounts_url);
            ctx.emit(&value, || auth::accounts_text(&value));
            Ok(())
        }
        Command::Config(cmd) => settings::run(ctx, cmd),
        Command::Rooms(cmd) => match cmd {
            RoomsCmd::Invite {
                room,
                recipient,
                ting_session,
                from_session,
                message,
                request_id,
            } => {
                notifications::invite(
                    ctx,
                    &room,
                    silicon_stream::InviteRequest {
                        request_id: request_id.unwrap_or_else(uuid::Uuid::new_v4),
                        recipient,
                        ting_session_id: ting_session,
                        from_session,
                        message,
                    },
                )
                .await
            }
            RoomsCmd::New { name, join, send } => {
                rooms::new(ctx, rooms::Fields { name, join, send }).await
            }
            RoomsCmd::Ls { shared } => rooms::ls(ctx, shared).await,
            RoomsCmd::Show { room } => rooms::show(ctx, &room).await,
            RoomsCmd::Set {
                room,
                name,
                join,
                send,
            } => rooms::set(ctx, &room, rooms::Fields { name, join, send }).await,
            RoomsCmd::Rm { room } => rooms::rm(ctx, &room).await,
        },
        Command::Notifications(command) => match command {
            NotificationsCmd::Status => notifications::status(ctx).await,
            NotificationsCmd::Enable => notifications::enable(ctx).await,
            NotificationsCmd::Listen => notifications::listen(ctx).await,
        },
        Command::Send(a) => {
            send::send(
                ctx,
                send::SendArgs {
                    room: a.room,
                    message: a.message,
                    track: a.track,
                    mode: match a.mode {
                        ModeArg::Reliable => Mode::Reliable,
                        ModeArg::Lossy => Mode::Lossy,
                    },
                    content_type: a.content_type,
                    file: a.file,
                    stdin: a.stdin,
                    lines: a.lines,
                    chunk: a.chunk,
                    http: matches!(a.via, ViaArg::Http),
                },
            )
            .await
        }
        Command::Listen(a) => {
            listen::listen(
                ctx,
                listen::ListenArgs {
                    room: a.room,
                    tracks: a.tracks,
                    raw: a.raw,
                    count: a.count,
                    receive: !a.no_receive,
                },
            )
            .await
        }
    }
}

fn report(json: bool, err: &CliError) -> ExitCode {
    if json {
        output::out_line(err.to_json());
    } else {
        // Messages can quote a server: never let one drive the terminal.
        output::err_line(format_args!("error: {}", output::safe_text(&err.message)));
        if let Some(hint) = &err.hint {
            output::err_line(format_args!("hint: {}", output::safe_text(hint)));
        }
    }
    ExitCode::from(err.exit)
}

/// A clap error as silicon-stream's own: the first lines of clap's message, exit 2.
fn usage_error(e: &clap::Error) -> CliError {
    let rendered = e.render().to_string();
    let message = rendered
        .lines()
        .take_while(|l| !l.starts_with("Usage:") && !l.starts_with("For more information"))
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let message = message.trim_start_matches("error: ").to_owned();
    CliError::usage(
        message,
        "Run the command with --help to see its arguments and examples.",
    )
}

fn main() -> ExitCode {
    // Before any thread exists (see output::init_local_offset).
    output::init_local_offset();
    let wants_json = std::env::args_os().any(|a| a == "--json");
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => {
            use clap::error::ErrorKind;
            match e.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
                    let _ = e.print();
                    return ExitCode::SUCCESS;
                }
                ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand if !wants_json => {
                    let _ = e.print();
                    return ExitCode::from(exit::USAGE);
                }
                _ if wants_json => return report(true, &usage_error(&e)),
                _ => {
                    let _ = e.print();
                    return ExitCode::from(exit::USAGE);
                }
            }
        }
    };
    let Some(command) = cli.command else {
        let _ = Cli::command().print_long_help();
        return ExitCode::SUCCESS;
    };
    let json = cli.global.json;
    // `accounts` works anywhere: no home, no network, nothing written.
    if matches!(command, Command::Accounts) && session::home().is_err() {
        let use_ = Addresses::pick(
            cli.global.stream_backend_url,
            cli.global.accounts_backend_url,
            &settings::Settings::default(),
        );
        let value = auth::accounts(&use_.stream, &use_.accounts);
        if json {
            output::out_line(serde_json::to_string_pretty(&value).unwrap_or_default());
        } else {
            output::out(auth::accounts_text(&value));
        }
        return ExitCode::SUCCESS;
    }
    let login_status = matches!(
        command,
        Command::Login(LoginArgs {
            command: Some(LoginCmd::Status { .. }),
            ..
        })
    );
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            return report(
                json,
                &CliError::internal(format!("silicon-stream couldn't start: {e}.")),
            );
        }
    };
    let options = Options {
        json,
        quiet: cli.global.quiet,
        api_url: cli.global.stream_backend_url,
        accounts_url: cli.global.accounts_backend_url,
        ca_cert: cli.global.ca_cert,
    };
    let code = runtime.block_on(async move {
        let ctx = match Ctx::new(options) {
            Ok(ctx) => ctx,
            Err(e) => {
                // `login status --json` always answers: with no usable home, nobody is signed
                // in here.
                if login_status && json {
                    output::out_line(
                        serde_json::to_string_pretty(&serde_json::json!({"authenticated": false, "app_id": session::APP_ID, "reason": e.code, "message": e.message}))
                            .unwrap_or_default(),
                    );
                    return ExitCode::SUCCESS;
                }
                return report(json, &e);
            }
        };
        match run(&ctx, command).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                let e = if ctx.signed_in && e.is_refused_sign_in() {
                    // The service refused a sign-in it should have taken: say why if we can.
                    // (Not for a live session that ended: its sign-in was taken.)
                    ctx.explain_refusal(e).await
                } else {
                    e
                };
                report(json, &e)
            }
        }
    });
    // Don't wait for a blocking read of an interactive stdin that will never finish.
    runtime.shutdown_background();
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("silicon-stream").chain(args.iter().copied()))
    }

    #[test]
    fn the_command_tree_is_sound() {
        Cli::command().debug_assert();
    }

    #[test]
    fn help_shows_what_to_type() {
        // Doc comments are not string literals: an escaped quote there shows its backslash.
        fn check(cmd: &mut clap::Command, path: &str) {
            let help = cmd.render_long_help().to_string();
            assert!(!help.contains("\\\""), "{path} --help shows \\\": {help}");
            for sub in cmd.get_subcommands_mut() {
                let path = format!("{path} {}", sub.get_name());
                check(sub, &path);
            }
        }
        let mut cli = Cli::command();
        cli.build();
        check(&mut cli, "silicon-stream");
        let mut set = Cli::command();
        let set = set
            .find_subcommand_mut("rooms")
            .and_then(|r| r.find_subcommand_mut("set"))
            .unwrap();
        assert!(set.render_help().to_string().contains(r#"("" clears it)"#));
    }

    #[test]
    fn rules_are_parsed_by_the_proto_parser() {
        let cli = parse(&[
            "rooms",
            "new",
            "--join",
            "only:si:Alice, c:bob",
            "--send",
            "owner",
        ])
        .unwrap();
        let Some(Command::Rooms(RoomsCmd::New { join, send, .. })) = cli.command else {
            panic!("not rooms new");
        };
        assert_eq!(
            join,
            Some(RuleSpec::only([
                "si:alice".to_string(),
                "c:bob".to_string()
            ]))
        );
        assert_eq!(send, Some(RuleSpec::owner_only()));
        for bad in ["only:", "nobody", "only:@bob", "everyone:si:x", "c:bob"] {
            let e = parse(&["rooms", "new", "--join", bad]).err().unwrap();
            assert_eq!(e.kind(), clap::error::ErrorKind::ValueValidation, "{bad}");
            assert_eq!(usage_error(&e).exit, 2);
        }
    }

    #[test]
    fn send_takes_words_or_one_input() {
        let cli = parse(&["send", "demo", "hello", "there", "--track", "x"]).unwrap();
        let Some(Command::Send(s)) = cli.command else {
            panic!("not send")
        };
        assert_eq!(s.message, ["hello", "there"]);
        assert_eq!(s.track, "x");
        let cli = parse(&["send", "demo", "--", "-5", "degrees"]).unwrap();
        let Some(Command::Send(s)) = cli.command else {
            panic!("not send")
        };
        assert_eq!(s.message, ["-5", "degrees"]);
        assert!(parse(&["send", "demo", "hi", "--stdin"]).is_err());
        assert!(parse(&["send", "demo", "--file", "a", "--stdin"]).is_err());
        assert!(parse(&["send", "demo", "hi", "--lines"]).is_err());
        assert!(parse(&["send", "demo", "--stdin", "--lines", "--chunk", "4"]).is_err());
        assert!(parse(&["send", "demo", "--stdin", "--chunk", "4"]).is_ok());
        assert!(parse(&["send", "demo", "--mode", "fast", "x"]).is_err());
        assert!(parse(&["send", "demo", "--via", "ws", "x"]).is_err());
    }

    #[test]
    fn global_flags_go_anywhere() {
        let cli = parse(&["login", "status", "--json"]).unwrap();
        assert!(cli.global.json);
        let cli = parse(&["--json", "accounts"]).unwrap();
        assert!(cli.global.json);
        assert!(parse(&["listen", "demo", "--count", "0"]).is_err());
        assert!(parse(&["login", "--slt", "slt_x", "--silicon", "si:x"]).is_err());
        assert!(parse(&["login", "status", "--silicon", "si:x"]).is_err());
    }
}
