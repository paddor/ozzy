//! Terminal admin console of a deployment's brokers.

use clap::Parser;
use crossterm::{
    event::{
        DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent,
        MouseEventKind,
    },
    execute,
};
use futures::StreamExt;
use ozzy_ui::{
    Action, App, Key, Mouse,
    client::Clients,
    connect::{Connect, Endpoints},
    reading::Reading,
};
use std::{io::Error, process::ExitCode, time::Duration};
use tokio::time::{Interval, MissedTickBehavior};

/// How soon to look again for brokers that are not connected.
const LOOK: Duration = Duration::from_millis(50);

#[derive(Debug, Parser)]
#[command(
    name = "ozzy-tui",
    version = ozzy_proto::version_text(),
    about = "Live status and administration of an Ozzy deployment"
)]
struct Args {
    #[command(flatten)]
    connect: Connect,
    /// Refresh interval in milliseconds.
    #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u64).range(100..))]
    interval_ms: u64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let interval = Duration::from_millis(args.interval_ms);
    let result = args.connect.endpoints().and_then(|endpoints| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let terminal = ratatui::try_init().map_err(|error| format!("terminal: {error}"))?;
        let result = capture_input()
            .map_err(|error| format!("terminal: {error}"))
            .and_then(|()| runtime.block_on(run(terminal, endpoints, interval)));
        let _ = execute!(
            std::io::stdout(),
            DisableMouseCapture,
            DisableBracketedPaste
        );
        ratatui::restore();
        result
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ozzy-tui: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Draw, then wait for a key, a mouse event, a reply, or the next refresh.
async fn run(
    mut terminal: ratatui::DefaultTerminal,
    endpoints: Endpoints,
    interval: Duration,
) -> Result<(), String> {
    let context = ozzy::Context::current();
    let (mut clients, mut app) = Clients::connect(&context, endpoints.brokers).await?;
    let mut reading = Reading::new(endpoints.reader);
    let mut events = EventStream::new();
    let (mut tick, mut look) = (every(interval), every(LOOK));
    let mut every_broker = false;
    let result = loop {
        if let Err(error) = terminal.draw(|frame| app.draw(frame)) {
            break Err(error.to_string());
        }
        let action = tokio::select! {
            _ = tick.tick() => Action::Refresh,
            _ = look.tick(), if !every_broker => {
                every_broker = clients.look(&mut app).await;
                Action::None
            }
            () = clients.update(&mut app) => Action::None,
            read = reading.next() => {
                app.read(read);
                Action::None
            }
            event = events.next() => match event {
                Some(event) => match input(&mut app, event) {
                    Ok(action) => action,
                    Err(error) => break Err(error.to_string()),
                },
                None => Action::Quit,
            },
        };
        match action {
            Action::None => {}
            Action::Quit => break Ok(()),
            Action::Refresh => {
                clients.refresh(&mut app).await;
                every_broker = false;
            }
            Action::Command(requests) => clients.command(&mut app, requests),
            Action::Read(span) => reading.read(&app, span),
        }
    };
    clients.close().await;
    result
}

fn every(period: Duration) -> Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    interval
}

/// Give `app` what happened in the terminal.
fn input(app: &mut App, event: Result<Event, Error>) -> Result<Action, Error> {
    Ok(match event? {
        Event::Key(event) => key(event).map_or(Action::None, |key| app.key(key)),
        Event::Mouse(event) => mouse(event).map_or(Action::None, |mouse| {
            app.mouse(mouse, event.column, event.row)
        }),
        Event::Paste(text) => {
            app.paste(&text);
            Action::None
        }
        _ => Action::None,
    })
}

/// Report mouse events, and pasted text in one piece. A panic turns both off before ratatui's hook
/// restores the screen.
fn capture_input() -> std::io::Result<()> {
    let restore = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = execute!(
            std::io::stdout(),
            DisableMouseCapture,
            DisableBracketedPaste
        );
        restore(info);
    }));
    execute!(std::io::stdout(), EnableMouseCapture, EnableBracketedPaste)
}

/// The console mouse event of a terminal one: left clicks and the wheel.
fn mouse(event: MouseEvent) -> Option<Mouse> {
    Some(match event.kind {
        MouseEventKind::Down(MouseButton::Left) => Mouse::Click,
        MouseEventKind::ScrollUp => Mouse::ScrollUp,
        MouseEventKind::ScrollDown => Mouse::ScrollDown,
        _ => return None,
    })
}

/// The console key of a terminal key press. Ctrl+C quits like `q`.
fn key(event: KeyEvent) -> Option<Key> {
    if event.kind == KeyEventKind::Release {
        return None;
    }
    if event.modifiers.contains(KeyModifiers::CONTROL) {
        return (event.code == KeyCode::Char('c')).then_some(Key::Char('q'));
    }
    Some(match event.code {
        KeyCode::Char(char) => Key::Char(char),
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        KeyCode::Left => Key::Left,
        KeyCode::Right => Key::Right,
        KeyCode::PageUp => Key::PageUp,
        KeyCode::PageDown => Key::PageDown,
        KeyCode::Home => Key::Home,
        KeyCode::End => Key::End,
        KeyCode::Tab => Key::Tab,
        KeyCode::BackTab => Key::BackTab,
        KeyCode::Esc => Key::Esc,
        KeyCode::Enter => Key::Enter,
        KeyCode::Backspace => Key::Backspace,
        _ => return None,
    })
}
