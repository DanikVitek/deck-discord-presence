//! Zero-CPU idle stub executable spawned by `deck-discord-pc` at a game's
//! expected relative path suffix so Discord's native OS process scanner detects
//! the active Steam Deck title.
//!
//! All command-line arguments are accepted and ignored so that any
//! `executables[].arguments` required by Discord's detectable database appear
//! verbatim in `/proc/<pid>/cmdline` (Linux) or the Win32 command line.

use std::{
    env,
    thread,
};

fn main() {
    let _ignored_args = env::args_os().count();
    loop {
        thread::park();
    }
}
