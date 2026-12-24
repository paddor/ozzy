//! What a partition holds, page by page.

use super::*;
use crate::{Page, Record, Span, Start};
use ozzy_proto::MessageId;

fn read(partition: u32, from: Start) -> Action {
    Action::Read(Span {
        topic: "orders".into(),
        partition,
        from,
        count: 100,
    })
}

/// The records from `start` to before `to`, of a partition that ends at `end`.
fn page(start: u64, to: u64, end: u64) -> Page {
    let record = |offset| Record {
        offset,
        id: MessageId::from_bytes([1; 16]),
        payload: vec![format!("order {offset}").into(), vec![0, 255].into()].into(),
    };
    Page {
        start,
        end,
        records: (start..to).map(record).collect(),
    }
}

#[test]
fn a_partition_shows_its_records_page_by_page() {
    let mut app = connected();
    app.reply(0, partitions(1_000, 100));
    let screens = app.screens().len();
    show(&mut app, Screen::Partitions);
    app.key(Key::Down);
    assert_eq!(app.key(Key::Enter), read(1, Start::Newest));
    assert_eq!(app.screens().len(), screens + 1);
    assert_shows(&mut app, &["Records of orders/1, reading"]);

    // The newest page starts at its end, the ones before it too.
    app.read(Ok(page(150, 250, 250)));
    let expected = [
        "Records of orders/1: 150 to 249, the next gets 250",
        "order 249 | 0x00ff",
        "Record 249, ID 01010101-",
        "part 2 of 2, 2 bytes",
    ];
    assert_shows(&mut app, &expected);
    assert_eq!(app.key(Key::Left), read(1, Start::Offset(50)));
    app.read(Ok(page(50, 150, 260)));
    assert_shows(&mut app, &["Record 149, ID", "the next gets 260"]);
    app.key(Key::Up);
    assert_eq!(app.key(Key::Char('r')), read(1, Start::Offset(50)));
    app.read(Ok(page(50, 150, 260)));
    assert_shows(&mut app, &["Record 148, ID"]);
    assert_eq!(app.key(Key::Left), read(1, Start::Offset(0)));
    app.read(Ok(page(0, 100, 260)));
    assert_eq!(app.key(Key::Right), read(1, Start::Offset(100)));
    app.read(Ok(page(100, 200, 200)));
    assert_shows(&mut app, &["Record 100, ID"]);
    // There is nothing after it, so this looks for new ones.
    assert_eq!(app.key(Key::Right), read(1, Start::Newest));

    // A failure says why in place of the record, and the page stays.
    app.read(Err("no records in 5 s".into()));
    assert_shows(&mut app, &["no records in 5 s", "order 100"]);
    app.read(Ok(page(100, 200, 200)));
    assert!(!screen(&mut app).contains("no records in 5 s"));

    app.key(Key::Enter);
    let text = screen(&mut app);
    assert!(!text.contains("Records of orders/1"), "{text}");
    app.key(Key::Esc);
    assert_shows(&mut app, &["Records of orders/1"]);
    assert_eq!(app.key(Key::Esc), Action::None);
    assert_eq!(app.screens().len(), screens);
    assert_shows(&mut app, &["Partitions"]);
    // A page that arrives late has no screen.
    app.read(Ok(page(0, 1, 1)));
}

#[test]
fn records_show_from_a_typed_offset_or_where_a_group_is() {
    let mut app = connected();
    show(&mut app, Screen::Groups);
    app.reply(0, grouped(1_000, true));
    app.key(Key::Enter);
    assert_eq!(app.key(Key::Enter), read(0, Start::Offset(30)));
    app.read(Ok(page(30, 40, 40)));
    assert_shows(&mut app, &["Record 30, ID"]);

    app.key(Key::Char('o'));
    assert_shows(&mut app, &["Go to (empty: the newest records)"]);
    type_text(&mut app, "7x");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert_shows(&mut app, &["Offset: not a number"]);
    app.key(Key::Backspace);
    assert_eq!(app.key(Key::Enter), read(0, Start::Offset(7)));
    app.key(Key::Char('o'));
    assert_eq!(app.key(Key::Enter), read(0, Start::Newest));
    // It goes back to where it came from.
    app.key(Key::Esc);
    assert_shows(&mut app, &["orders/workers"]);
}
