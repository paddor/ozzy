//! A broker whose stderr takes nothing anymore.

use super::fixture::{Fixture, Running};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    fs,
    io::{ErrorKind, PipeWriter, Write},
    process::Stdio,
};

/// Write to `pipe` until it takes no more.
fn fill(mut pipe: &PipeWriter) {
    let flags = fcntl_getfl(pipe).unwrap();
    fcntl_setfl(pipe, flags | OFlags::NONBLOCK).unwrap();
    // Single bytes fill it to the brim.
    let full = loop {
        if let Err(full) = pipe.write_all(b".") {
            break full;
        }
    };
    assert_eq!(full.kind(), ErrorKind::WouldBlock);
    // The broker shares the flags.
    fcntl_setfl(pipe, flags).unwrap();
}

pub(super) async fn a_broker_stops_although_nobody_reads_its_stderr() {
    let fixture = Fixture::new();
    fixture.provision_volumes();
    fixture.format();
    let directory = tempfile::tempdir().unwrap();
    let log = directory.path().join("stdout.log");
    let output = fs::File::create(&log).unwrap();
    let (unread, errors) = std::io::pipe().unwrap();
    fill(&errors);
    let command = fixture.serve(true);
    let mut broker = Running::spawn_with(command, (log, output), Stdio::from(errors), None);
    broker.ready().await;
    broker.signal("TERM");
    broker.exited(false).await;
    drop(unread);
}
