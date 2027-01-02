//! Keeps one service of `config.ts` (`ottospace_core::model::own_service`) in the shell: a thread that runs it in a bun of its own,
//! answers what it asks, and runs it again once it ends. The bun side: `assets/config-ts/service.ts`.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ottospace_core::live::MOST_BYTES;
use ottospace_core::model::own_service::{End, Runs};
use ottospace_core::model::what_runs::Last;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::child::Group;
use crate::config;
use crate::config_ts::{Answers, RunDir};

/// How often its thread looks whether to end it, and at what it holds.
const LOOK: Duration = Duration::from_millis(100);
const WEIGH: Duration = Duration::from_secs(1);
/// It says every 5 s that it answers: silent for this long, it froze.
const SILENT: Duration = Duration::from_secs(30);

/// A service that is kept up, by its text's hash and its id.
pub(crate) struct Service {
    pub(crate) of: (String, String),
    quits: Arc<AtomicBool>,
    run: JoinHandle<()>,
}

impl Service {
    /// `after`: those that must have ended first. `text`: of its file. `answers`: what it may ask, as it is now. `say`: hears that a
    /// run ended, and whether that was the last.
    pub(crate) fn start(
        of: (String, String),
        after: Vec<JoinHandle<()>>,
        bun: fn() -> Result<PathBuf, String>,
        text: impl Fn() -> Result<String, String> + Send + 'static,
        answers: impl Fn() -> Option<Answers> + Clone + Send + 'static,
        say: impl Fn((String, String), Last, bool) + Send + 'static,
    ) -> Self {
        let (quits, kept) = (Arc::new(AtomicBool::new(false)), of.clone());
        let quit = quits.clone();
        let run = std::thread::spawn(move || {
            after.into_iter().for_each(|run| drop(run.join()));
            let (mut runs, began) = (Runs::default(), Instant::now());
            while !quit.load(Relaxed) {
                let at = Instant::now();
                log("service_start", json!({}));
                let ended = text().and_then(|text| Ok((bun()?, text)));
                let ended = match ended {
                    Ok((bun, text)) => once(&bun, &text, &kept.1, answers.clone(), &quit),
                    Err(why) => Some((End::Done, Some(why))),
                };
                let Some((end, why)) = ended else { return };
                let took = at.elapsed().as_millis() as u64;
                log("service_end", json!({ "ms": took, "crashed": u8::from(end == End::Crashed) }));
                let wait = runs.ended(end, took, began.elapsed().as_millis() as u64);
                say(kept.clone(), Last { at: crate::now_ms(), took, failed: why }, wait.is_none());
                let Some(wait) = wait else { return };
                let until = Instant::now() + Duration::from_millis(wait);
                while Instant::now() < until && !quit.load(Relaxed) {
                    std::thread::sleep(LOOK);
                }
            }
        });
        Self { of, quits, run }
    }

    /// Tells it to end; it has once the thread it gives has.
    pub(crate) fn end(self) -> JoinHandle<()> {
        self.quits.store(true, Relaxed);
        self.run
    }
}

/// For the log: never an id or a word of it.
fn log(event: &str, fields: Value) {
    if !cfg!(test) {
        crate::event_log::event(event, fields);
    }
}

enum Heard {
    /// It asked, or has its answer.
    Lives,
    Ended(Option<String>),
}

/// What `service.ts` says besides its questions.
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Line {
    Alive,
    Ended { error: Option<String>, line: Option<u32> },
}

/// One run: how it ended, and why if it failed. None: it was told to end. All it started ends with it.
fn once(
    bun: &PathBuf,
    text: &str,
    id: &str,
    answers: impl Fn() -> Option<Answers> + Send + 'static,
    quits: &AtomicBool,
) -> Option<(End, Option<String>)> {
    let started = start(bun, text, id);
    let (group, dir, pipe) = match started {
        Ok(started) => started,
        Err(why) => return Some((End::Done, Some(why))),
    };
    let (tell, heard) = channel();
    std::thread::spawn(move || serve(&pipe, answers, &tell));
    let ended = watch(&group, &heard, quits, SILENT);
    // Before its folder goes.
    drop(group);
    let (end, why) = ended?;
    // e.g. "Cannot find module './x' from '/tmp/…/config.ts'": the file the user knows.
    Some((end, why.map(|why| why.replace(&format!("{}/", dir.path().display()), ""))))
}

fn start(bun: &PathBuf, text: &str, id: &str) -> Result<(Group, RunDir, UnixStream), String> {
    let dir = RunDir::service(text).map_err(|err| format!("it could not be written to run: {err}"))?;
    let (ours, theirs) = UnixStream::pair().map_err(|err| format!("it has no pipe: {err}"))?;
    // The pipe comes as stdin and is moved to 3, as a command's (`config_ts::said`).
    let mut command = Command::new("/bin/sh");
    command.args(["-c", "exec 3<&0 </dev/null && exec \"$@\"", "sh"]).arg(bun);
    command.args(["--no-install", "service.ts", id]).current_dir(dir.path()).env("NO_COLOR", "1");
    command.envs(config::settings_dir().map(|home| ("OTTOSPACE_HOME", home)));
    command.stdin(std::os::fd::OwnedFd::from(theirs)).stdout(Stdio::null()).stderr(Stdio::null());
    let group = Group::start(command).map_err(|err| format!("bun did not start: {err}"))?;
    Ok((group, dir, ours))
}

/// Answers what it asks until its process is gone.
fn serve(pipe: &UnixStream, answers: impl Fn() -> Option<Answers>, tell: &Sender<Heard>) {
    let mut to = pipe;
    for line in BufReader::new(pipe).lines().map_while(Result::ok) {
        let answer = match serde_json::from_str(&line) {
            Ok(Line::Ended { error, line }) => {
                let why = error.map(|error| match line {
                    Some(line) => format!("line {line}: {error}"),
                    None => error,
                });
                let _ = tell.send(Heard::Ended(why));
                return;
            }
            Ok(Line::Alive) => json!({ "value": "null" }),
            Err(_) => {
                let _ = tell.send(Heard::Lives);
                // Nobody pressed it: it writes and opens nothing.
                answers().map_or(json!({ "code": "unavailable" }), |answers| answers.answer(&line, false))
            }
        };
        // Gone while it waited: it may have said why, in a line after this.
        let _ = writeln!(to, "{answer}");
        let _ = tell.send(Heard::Lives);
    }
}

/// Waits for its end, and ends it where it froze or holds too much.
fn watch(
    group: &Group,
    heard: &Receiver<Heard>,
    quits: &AtomicBool,
    silent: Duration,
) -> Option<(End, Option<String>)> {
    let crashed = |why: &str| Some((End::Crashed, Some(why.to_string())));
    let (mut lived, mut weighed) = (Instant::now(), Instant::now());
    loop {
        match heard.recv_timeout(LOOK) {
            Ok(Heard::Lives) => lived = Instant::now(),
            Ok(Heard::Ended(why)) => return Some((End::Done, why)),
            Err(RecvTimeoutError::Disconnected) => return crashed("its process ended by itself"),
            Err(RecvTimeoutError::Timeout) => {}
        }
        if quits.load(Relaxed) {
            return None;
        }
        if lived.elapsed() > silent {
            return crashed("it gave no answer in 30 seconds");
        }
        if weighed.elapsed() > WEIGH {
            weighed = Instant::now();
            let bytes: u64 = ottospace_mac::process::tree(group.id()).iter().map(|one| one.bytes).sum();
            if bytes > MOST_BYTES {
                return crashed("it held more than 500 MB");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config_ts::bun;
    use crate::scratch::Scratch;

    type Ends = Receiver<(Last, bool)>;

    fn kept(dir: &Scratch, text: &str) -> (Service, Ends) {
        let (tx, ends) = channel();
        let (text, data) = (text.to_string(), dir.to_path_buf());
        let answers = move || Some(Answers::kept_in(data.clone()));
        let say = move |_, last, stops| drop(tx.send((last, stops)));
        let of = ("a".to_string(), "push".to_string());
        (Service::start(of, Vec::new(), bun, move || Ok(text.clone()), answers, say), ends)
    }

    fn until<T>(what: &str, mut found: impl FnMut() -> Option<T>) -> T {
        let late = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(found) = found() {
                return found;
            }
            assert!(Instant::now() < late, "{what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn text(run: &str) -> String {
        format!(
            "import {{ service, store }} from \"taloplex\";\nservice(\"Push\", {{ id: \"push\", run: async () => {{\n{run}\n}} }});\n"
        )
    }

    #[test]
    fn it_asks_as_it_runs_and_ends_with_all_it_started() {
        if bun().is_err() {
            return;
        }
        let dir = Scratch::dir("service-ends");
        let said = dir.join("said");
        let run = format!(
            "await Promise.all([1, 2, 3].map((n) => store.set(`n${{n}}`, n)));\n\
             const child = Bun.spawn([\"sleep\", \"300\"]);\nconst held = Bun.serve({{ port: 0, fetch: () => new Response() }});\n\
             await Bun.write(\"{0}.new\", `${{await store.get(\"n3\")}} ${{child.pid}} ${{held.port}}`);\n\
             (await import(\"node:fs\")).renameSync(\"{0}.new\", \"{0}\");\nawait new Promise(() => {{}});",
            said.display()
        );
        let (service, ends) = kept(&dir, &text(&run));
        let said = until("it said", || std::fs::read_to_string(&said).ok());
        let said: Vec<i32> = said.split(' ').map(|n| n.parse().expect("a number")).collect();
        assert_eq!(said[0], 3);
        service.end().join().expect("it ended");
        // SAFETY: asks only whether the process is there.
        until("what it started ended", || (unsafe { libc::kill(said[1], 0) } != 0).then_some(()));
        assert!(std::net::TcpListener::bind(("127.0.0.1", said[2] as u16)).is_ok(), "its port is free");
        assert!(ends.try_recv().is_err(), "told to end: no news");
    }

    #[test]
    fn one_that_throws_or_is_done_is_run_again_and_says_where() {
        if bun().is_err() {
            return;
        }
        let dir = Scratch::dir("service-again");
        // The first throws by itself, the second is done, the third stays.
        let run = "const n = ((await store.get(\"n\")) ?? 0) + 1;\nawait store.set(\"n\", n);\n\
                   if (n === 1) setTimeout(() => { throw new Error(\"the relay went\"); });\nif (n !== 2) await new Promise(() => {});";
        let (service, ends) = kept(&dir, &text(run));
        let next = || ends.recv_timeout(Duration::from_secs(20)).expect("it ended");
        let (first, second) = (next(), next());
        assert_eq!((first.0.failed.as_deref(), first.1), (Some("line 5: the relay went"), false));
        assert_eq!((second.0.failed, second.1), (None, false));
        assert!(ends.recv_timeout(Duration::from_secs(4)).is_err(), "the third stays");
        service.end().join().expect("it ended");
    }

    #[test]
    fn one_whose_process_dies_three_times_is_stopped() {
        if bun().is_err() {
            return;
        }
        let dir = Scratch::dir("service-crash");
        let (_service, ends) =
            kept(&dir, &text("process.kill(process.pid, \"SIGKILL\");\nawait new Promise(() => {});"));
        let all: Vec<_> = (0..3).map(|_| ends.recv_timeout(Duration::from_secs(20)).expect("it ended")).collect();
        assert!(all.iter().all(|(last, _)| last.failed.as_deref() == Some("its process ended by itself")));
        assert_eq!(all.iter().map(|(_, stops)| *stops).collect::<Vec<_>>(), [false, false, true]);
        assert!(ends.recv_timeout(Duration::from_secs(6)).is_err(), "no more");
    }

    #[test]
    fn one_that_is_silent_too_long_froze() {
        let mut command = Command::new("/bin/sleep");
        command.arg("300");
        let (group, (_tell, heard)) = (Group::start(command).unwrap(), channel());
        let ended = watch(&group, &heard, &AtomicBool::new(false), Duration::from_millis(200));
        assert_eq!(ended, Some((End::Crashed, Some("it gave no answer in 30 seconds".into()))));
    }

    #[test]
    fn it_may_write_and_open_nothing() {
        if bun().is_err() {
            return;
        }
        let dir = Scratch::dir("service-acts");
        let run = "const code = (ask) => ask.then(() => \"went\", (failure) => failure.code);\n\
                   const { files, open } = await import(\"taloplex\");\n\
                   throw new Error(`${await code(files.write(\"/tmp/a\", \"x\", { was: null, in: \"/tmp\" }))} ${await code(open.file(\"/tmp/a\"))}`);";
        let (service, ends) = kept(&dir, &text(run));
        let (last, _) = ends.recv_timeout(Duration::from_secs(20)).expect("it ended");
        assert!(last.failed.as_deref().is_some_and(|why| why.ends_with("unavailable unavailable")), "{last:?}");
        service.end().join().expect("it ended");
    }
}
