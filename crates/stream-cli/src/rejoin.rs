//! Joining the room again after the connection was lost, for `listen` and a streaming `send`.
//!
//! Silicon Stream runs as several copies, and one of them stopping (every release does that) is
//! normal: its sessions end with `server_shutdown` and another copy takes the room. So both
//! join again by themselves, with growing and slightly random pauses, so that everybody who was in
//! the room doesn't come back at the same moment. It gives up after [`GIVE_UP`].

use std::time::Duration;

use silicon_stream::{Error, KickReason, Session};
use tokio::time::Instant;

use crate::ctx::Ctx;
use crate::error::{CliError, CliResult};
use crate::output;

/// Give up when nothing worked for this long.
const GIVE_UP: Duration = Duration::from_secs(5 * 60);
/// The first pause is at most this long, and each one after it up to twice as long as the last…
const FIRST_PAUSE: Duration = Duration::from_millis(500);
/// … but never longer than this.
const LONGEST_PAUSE: Duration = Duration::from_secs(20);
/// A session that lasted this long ends the trouble: the next loss starts with short pauses
/// again. Without it, a server that lets sessions in and drops them at once would be asked forever.
const STEADY: Duration = Duration::from_secs(30);
/// This many refused sign-ins in a row are believed. One may only mean that a copy that has just
/// started can't ask Silicon Accounts yet: it answers `unauthorized` then too.
const REFUSALS: u32 = 3;

/// The time since a connection was lost, and how often joining again was tried.
struct Trouble {
    since: Instant,
    tries: u32,
}

impl Trouble {
    fn new(now: Instant) -> Self {
        Self {
            since: now,
            tries: 0,
        }
    }

    /// The pause before the next try, or `None` when it is time to give up. `dice` is any random
    /// number.
    fn pause(&mut self, now: Instant, dice: u64) -> Option<Duration> {
        let most = FIRST_PAUSE
            .saturating_mul(1 << self.tries.min(16))
            .min(LONGEST_PAUSE);
        self.tries += 1;
        let half = most / 2;
        let extra = dice % (half.as_millis() as u64 + 1);
        let pause = half + Duration::from_millis(extra);
        (now + pause < self.since + GIVE_UP).then_some(pause)
    }
}

/// Joins a room again after its session was lost.
pub struct Rejoiner {
    trouble: Option<Trouble>,
    joined: Instant,
    /// What the loss means for the user, said with every try.
    missed: &'static str,
    /// The same, said only once.
    once: Option<&'static str>,
}

impl Rejoiner {
    /// For `listen`, which has just joined.
    pub fn listening() -> Self {
        Self {
            trouble: None,
            joined: Instant::now(),
            missed: "; what is sent until then is missed",
            once: None,
        }
    }

    /// For `send`, which has just joined.
    pub fn sending() -> Self {
        Self {
            missed: "",
            once: Some(
                " Frames that were still on their way are lost: nothing is sent twice. \
                 The rest of the input waits and is sent afterwards.",
            ),
            ..Self::listening()
        }
    }

    /// The session was lost because of `lost`: joins again with `join` (called for every try),
    /// saying so on stderr. Fails with why the session was lost when it is time to give up, or at
    /// once with the answer when trying again can't help (the room is gone, say).
    pub async fn rejoin(
        &mut self,
        ctx: &Ctx,
        lost: CliError,
        join: impl AsyncFn() -> CliResult<Result<Session, Error>>,
    ) -> CliResult<Session> {
        let now = Instant::now();
        if now - self.joined >= STEADY {
            self.trouble = None;
        }
        let trouble = self.trouble.get_or_insert_with(|| Trouble::new(now));
        let mut problem = lost.message.clone();
        let mut refusals = 0;
        loop {
            let dice = uuid::Uuid::new_v4().as_u64_pair().1;
            let Some(pause) = trouble.pause(Instant::now(), dice) else {
                return Err(gave_up(lost, &problem));
            };
            output::warn(
                ctx.json,
                &format!(
                    "{} Joining the room again in {:.1} s{}.{}",
                    sentence(&problem),
                    pause.as_secs_f64(),
                    self.missed,
                    self.once.take().unwrap_or_default()
                ),
            );
            tokio::time::sleep(pause).await;
            match join().await {
                Ok(Ok(session)) => {
                    self.joined = Instant::now();
                    return Ok(session);
                }
                Ok(Err(e)) => {
                    refusals = if e.is_signed_out() { refusals + 1 } else { 0 };
                    if is_final(&e) || refusals >= REFUSALS {
                        return Err(e.into());
                    }
                    problem = format!("That didn't work: {}", e.message());
                }
                // No usable sign-in. Silicon Accounts being away passes; a sign-in that ended doesn't.
                Err(e) if e.code == "network" => problem = e.message,
                Err(e) => return Err(e),
            }
        }
    }
}

/// True when joining again later would get the same answer.
fn is_final(e: &Error) -> bool {
    match e {
        // `unauthorized` is counted ([`REFUSALS`]). A full room and too many sessions pass: the
        // sessions of a copy that just died are still counted for a few seconds.
        Error::Kicked { reason, .. } => matches!(
            reason,
            KickReason::NotFound
                | KickReason::AccessRemoved
                | KickReason::RoomDeleted
                | KickReason::ProtocolError
        ),
        Error::Api {
            status: Some(status),
            ..
        } => (400..500).contains(status) && !matches!(status, 401 | 408 | 429),
        Error::Invalid { .. } => true,
        _ => false,
    }
}

/// Why listening ended, with what the last try said.
fn gave_up(mut lost: CliError, problem: &str) -> CliError {
    let minutes = GIVE_UP.as_secs() / 60;
    lost.message = format!(
        "{} Joining again didn't work for {minutes} minutes.",
        sentence(&lost.message)
    );
    if !lost.message.contains(problem) {
        lost.message = format!("{} The last answer: {problem}", lost.message);
    }
    lost
}

/// `text` with a full stop at its end.
fn sentence(text: &str) -> String {
    let text = text.trim_end();
    if text.ends_with(['.', '!', '?']) {
        text.to_owned()
    } else {
        format!("{text}.")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use silicon_stream::ApiError;

    #[test]
    fn pauses_grow_are_random_and_end() {
        let start = Instant::now();
        let (mut low, mut high) = (Trouble::new(start), Trouble::new(start));
        let mut most = FIRST_PAUSE;
        for _ in 0..12 {
            let short = low.pause(start, 0).unwrap();
            let long = high.pause(start, most.as_millis() as u64 / 2).unwrap();
            assert_eq!(
                (short, long),
                (most / 2, most),
                "between half and all of it"
            );
            most = (most * 2).min(LONGEST_PAUSE);
        }
        assert_eq!(most, LONGEST_PAUSE);

        // Tries go on until five minutes after the loss, not longer.
        let mut now = start;
        let mut trouble = Trouble::new(start);
        let mut tries = 0u32;
        while let Some(pause) = trouble.pause(now, 7919 * u64::from(tries)) {
            now += pause;
            tries += 1;
        }
        let tried_for = now - start;
        assert!(
            tried_for < GIVE_UP && tried_for > GIVE_UP - LONGEST_PAUSE,
            "{tried_for:?}"
        );
        assert!((15..40).contains(&tries), "{tries}");
    }

    #[test]
    fn only_answers_that_stay_the_same_are_final() {
        let kicked = |reason| Error::Kicked {
            reason,
            message: String::new(),
        };
        let api = |status, code: &str| Error::Api {
            status,
            error: ApiError::new(code, "No."),
        };
        for e in [
            kicked(KickReason::NotFound),
            kicked(KickReason::AccessRemoved),
            kicked(KickReason::RoomDeleted),
            api(Some(404), "not_found"),
            api(Some(400), "invalid_request"),
        ] {
            assert!(is_final(&e), "{e:?}");
        }
        for e in [
            kicked(KickReason::RoomFull),
            kicked(KickReason::TooManySessions),
            kicked(KickReason::Unauthorized),
            api(Some(401), "unauthorized"),
            api(Some(503), "server_shutdown"),
            api(Some(502), "internal"),
            api(Some(429), "http_error"),
            api(None, "server_shutdown"),
            Error::Transport {
                message: "no route".into(),
                source: None,
            },
        ] {
            assert!(!is_final(&e), "{e:?}");
        }
    }

    #[test]
    fn giving_up_keeps_the_code_and_exit_of_the_loss() {
        let lost = CliError::from_close(silicon_stream::CloseReason::Lost {
            message: "server_shutdown".into(),
        });
        let e = gave_up(lost.clone(), &lost.message);
        assert_eq!((e.code.as_str(), e.exit), ("server_shutdown", 1));
        assert!(e.message.contains("5 minutes"), "{e}");
        assert!(!e.message.contains("The last answer"), "{e}");
        let e = gave_up(lost, "connection refused");
        assert!(e.message.ends_with("connection refused"), "{e}");
    }
}
