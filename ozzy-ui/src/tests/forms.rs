//! Topics and principals made, changed, and removed from the console.

use super::*;
use ozzy_proto::{
    Offset,
    access::{Password, Principal},
    admin::{NewTopic, PrincipalRow},
    group::Start,
};

#[test]
fn topics_are_created_from_the_form() {
    let mut app = console();
    app.reply(0, broker());
    show(&mut app, Screen::Topics);
    assert!(screen(&mut app).contains("Topics (waiting for the broker)"));
    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("no topics from the broker yet"));
    app.reply(0, topics(&[]));
    let text = screen(&mut app);
    for shown in ["orders", "configured", "ready", "created: 0 of 4"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("topic orders is configured and stays"));

    // The form takes every key: `q` is a letter there.
    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("New topic"));
    type_text(&mut app, "eventsq");
    app.key(Key::Backspace);
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("a topic needs at least one partition"));
    app.key(Key::Down);
    type_text(&mut app, "x");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("Partitions: not a number"));
    app.key(Key::Backspace);
    type_text(&mut app, "3");
    app.key(Key::Tab);
    type_text(&mut app, "7d");
    for _ in 0..3 {
        app.key(Key::Down);
    }
    type_text(&mut app, "5");
    let create = Request::CreateTopic(NewTopic {
        name: "events".into(),
        partitions: 3,
        policy: TopicPolicy {
            retention_age_secs: 604_800,
            delay_secs: 5,
            delay_entries: 100_000,
            ..TopicPolicy::default()
        },
    });
    assert_eq!(app.key(Key::Enter), command(create));
    let text = screen(&mut app);
    assert!(text.contains("creating topic events"), "{text}");
    assert!(!text.contains("New topic"), "{text}");
    app.reply(0, Reply::TopicCreated(EVENTS));
    assert!(screen(&mut app).contains("created topic events"));
    // A new topic changes the broker facts and the topics.
    assert_eq!(app.requests(0)[0], Request::Broker);
    assert_eq!(app.requests(0).last(), Some(&Request::Topics));
    app.reply(0, broker());
    assert_eq!(selected(&app, Selectable::Topics), Some(0));
    app.reply(0, topics(&[TopicState::Ready]));
    assert!(!app.requests(0).contains(&Request::Topics));
    assert_eq!(selected(&app, Selectable::Topics), Some(1));
    let text = screen(&mut app);
    for shown in ["events", "created: 1 of 4, partitions 3 of 12", "1m", "5s"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }
}

/// The change of these limits of topic events.
fn retention(age_secs: Option<u64>, bytes: Option<u64>) -> Action {
    command(Request::SetRetention {
        topic: EVENTS,
        age_secs,
        bytes,
    })
}

#[test]
fn a_topic_gets_other_retention_and_asks_before_records_go() {
    let mut app = console();
    app.reply(0, broker());
    show(&mut app, Screen::Topics);
    app.key(Key::Char('e'));
    assert!(screen(&mut app).contains("no topic to change"));
    app.reply(0, topics(&[TopicState::Ready]));
    app.key(Key::Char('e'));
    let configured = "the configuration sets the retention of topic orders";
    assert!(screen(&mut app).contains(configured));

    // The form starts with the limits of now. Longer loses nothing.
    app.key(Key::Down);
    app.key(Key::Char('e'));
    let text = screen(&mut app);
    assert!(
        text.contains("events: how much each partition keeps"),
        "{text}"
    );
    assert!(text.contains("1m_"), "{text}");
    app.key(Key::Backspace);
    type_text(&mut app, "h");
    assert_eq!(app.key(Key::Enter), retention(Some(3600), None));
    assert!(screen(&mut app).contains("setting the retention of topic events"));
    app.reply(0, Reply::RetentionSet);
    assert!(screen(&mut app).contains("set the retention of topic events"));
    assert_eq!(app.requests(0).last(), Some(&Request::Topics));

    // A limit where there was none may lose records, whatever the other one.
    app.key(Key::Char('e'));
    for _ in 0..2 {
        app.key(Key::Backspace);
    }
    app.key(Key::Down);
    type_text(&mut app, "50 GiB");
    assert_eq!(app.key(Key::Enter), Action::None);
    let asked = "Keep at most 50GiB of topic events? Older records go for good. y applies it";
    assert!(screen(&mut app).contains(asked), "{}", screen(&mut app));
    app.key(Key::Esc);
    app.key(Key::Char('e'));
    app.key(Key::Backspace);
    type_text(&mut app, "w");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("Keep age: a number with s, m, h, or d"));
    app.key(Key::Backspace);
    type_text(&mut app, "s");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("Keep at most 1s of topic events?"));
    assert_eq!(app.key(Key::Char('y')), retention(Some(1), None));
}

#[test]
fn a_topic_gets_more_partitions_after_asking() {
    let mut app = console();
    app.reply(0, broker());
    show(&mut app, Screen::Topics);
    app.reply(0, topics(&[TopicState::Ready]));
    app.key(Key::Char('p'));
    let configured = "the configuration sets the partition count of topic orders";
    let text = screen(&mut app);
    assert!(text.contains(configured), "{text}");

    // The form starts with the count of now, which is no change.
    app.key(Key::Down);
    app.key(Key::Char('p'));
    let text = screen(&mut app);
    let title = "events: how many partitions it has from now on";
    assert!(text.contains(title), "{text}");
    for fewer in ["", "2"] {
        type_text(&mut app, fewer);
        assert_eq!(app.key(Key::Enter), Action::None);
        let text = screen(&mut app);
        assert!(text.contains("topic events has 3 already"), "{text}");
        app.key(Key::Backspace);
    }
    type_text(&mut app, "6");
    assert_eq!(app.key(Key::Enter), Action::None);
    let text = screen(&mut app);
    let asked = "Give topic events 6 partitions? Keys go to other ones";
    assert!(text.contains(asked), "{text}");
    let grow = Request::AddPartitions {
        topic: EVENTS,
        partitions: 6,
    };
    assert_eq!(app.key(Key::Char('y')), command(grow));
    assert!(screen(&mut app).contains("setting the partition count of topic events"));
    app.reply(0, Reply::PartitionsAdded);
    assert!(screen(&mut app).contains("set the partition count of topic events"));
    assert_eq!(app.requests(0).last(), Some(&Request::Topics));
}

/// The broker may have missed the last change of the topic it lists.
#[test]
fn only_the_limits_that_were_typed_change_also_to_what_is_listed() {
    let mut app = console();
    app.reply(0, broker());
    show(&mut app, Screen::Topics);
    app.reply(0, topics(&[TopicState::Ready]));
    app.key(Key::Down);
    app.key(Key::Char('e'));
    app.key(Key::Backspace);
    type_text(&mut app, "m");
    assert_eq!(app.key(Key::Enter), retention(Some(60), None));
    app.reply(0, Reply::RetentionSet);

    app.key(Key::Char('e'));
    app.key(Key::Down);
    app.key(Key::Backspace);
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("nothing is changed; Esc leaves"));
    app.key(Key::Up);
    for _ in 0..2 {
        app.key(Key::Backspace);
    }
    app.key(Key::Down);
    type_text(&mut app, "50GiB");
    assert_eq!(app.key(Key::Enter), Action::None);
    let both = retention(Some(0), Some(50 << 30));
    assert_eq!(app.key(Key::Char('y')), both);
}

fn reset(partition: Option<u32>, to: Start) -> Action {
    command(Request::ResetGroup {
        topic: "orders".into(),
        name: "workers".into(),
        partition,
        to,
    })
}

#[test]
fn a_group_without_members_goes_on_from_elsewhere() {
    let mut app = connected();
    show(&mut app, Screen::Groups);
    app.key(Key::Char('e'));
    assert_shows(&mut app, &["no group to reset"]);
    app.reply(0, grouped(1_000, true));
    app.key(Key::Char('e'));
    let refused = "group orders/workers has 1 member; stop them first";
    assert_shows(&mut app, &[refused]);

    let mut left = grouped(2_000, true);
    let Reply::Partitions(partitions) = &mut left else {
        panic!("it makes partitions");
    };
    let log = partitions.rows[0].log.as_mut().unwrap();
    log.groups[0].members.clear();
    app.reply(0, left);
    app.key(Key::Char('e'));
    type_text(&mut app, "newest");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert_shows(&mut app, &["earliest, latest, or an offset"]);
    for _ in 0..6 {
        app.key(Key::Backspace);
    }
    type_text(&mut app, "latest");
    assert_eq!(app.key(Key::Enter), Action::None);
    let asked = "Have group orders/workers go on from the end of every partition?";
    assert_shows(&mut app, &[asked]);
    assert_eq!(app.key(Key::Char('y')), reset(None, Start::Latest));
    let offsets = vec![(0, Offset::new(40)), (1, Offset::new(5))];
    app.reply(0, Reply::GroupReset(Some(offsets)));
    assert_shows(&mut app, &["group orders/workers goes on from 0:40, 1:5"]);

    // From the cursors, it is about the selected partition.
    app.key(Key::Right);
    app.key(Key::Char('e'));
    type_text(&mut app, "7");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert_shows(&mut app, &["go on from offset 7 of partition 0?"]);
    let to = Start::Offset(Offset::new(7));
    assert_eq!(app.key(Key::Char('y')), reset(Some(0), to));
    app.reply(0, Reply::GroupReset(None));
    assert_shows(&mut app, &["no group orders/workers"]);
}

#[test]
fn topics_are_deleted_after_asking_and_follow_the_revision() {
    let mut app = console();
    app.reply(0, broker());
    app.reply(0, topics(&[TopicState::Ready]));
    show(&mut app, Screen::Topics);
    assert!(!app.requests(0).contains(&Request::Topics));
    // Topics another console or broker changed ask for the facts and
    // the topics again.
    app.reply(
        0,
        Reply::Partitions(Partitions {
            uptime_ms: 2_000,
            topics: 1,
            missing_shards: 0,
            replacing: false,
            rows: Vec::new(),
        }),
    );
    assert_eq!(app.requests(0)[0], Request::Broker);
    assert_eq!(app.requests(0).last(), Some(&Request::Topics));
    // A change during the refresh that asks again keeps asking: the facts
    // may be older than it.
    app.reply(0, broker());
    app.reply(
        0,
        Reply::Partitions(Partitions {
            uptime_ms: 3_000,
            topics: 2,
            missing_shards: 0,
            replacing: false,
            rows: Vec::new(),
        }),
    );
    app.reply(0, topics(&[TopicState::Ready]));
    assert_eq!(app.requests(0)[0], Request::Broker);
    app.reply(0, broker());
    app.reply(0, topics(&[TopicState::Ready]));
    assert!(!app.requests(0).contains(&Request::Broker));

    app.key(Key::Down);
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("Delete topic events? y deletes"));
    let delete = Request::DeleteTopic(EVENTS);
    assert_eq!(app.key(Key::Char('y')), command(delete));
    assert!(screen(&mut app).contains("deleting topic events"));
    app.reply(0, Reply::TopicDeleted { live: true });
    assert!(screen(&mut app).contains("deleted topic events"));
    // The broker had not heard yet that the topic is gone.
    app.key(Key::Char('d'));
    app.key(Key::Char('y'));
    app.reply(0, Reply::TopicDeleted { live: false });
    assert!(screen(&mut app).contains("topic events was deleted before"));
    assert_eq!(app.requests(0).last(), Some(&Request::Topics));
    // A deleted topic leaves the list.
    app.reply(0, topics(&[]));
    assert!(screen(&mut app).contains("created: 0 of 4"));
    // Esc leaves the form, not the console.
    app.key(Key::Char('n'));
    assert_eq!(app.key(Key::Esc), Action::None);
    assert_eq!(app.key(Key::Char('q')), Action::Quit);
}

const PUBLIC: &str = "rq:rM>}U?@Lns47E1%kR.o@n%FcmmsL/@{H8]yf7";

fn billing(manage: &str) -> Principal {
    Principal {
        name: "billing".into(),
        keys: vec![PUBLIC.parse().unwrap()],
        read: vec!["invoices.*".parse().unwrap()],
        write: vec!["invoices.eu".parse().unwrap(), "audit".parse().unwrap()],
        manage: vec![manage.parse().unwrap()],
        groups: vec!["Billing-*".parse().unwrap()],
        observe: true,
        ..Principal::default()
    }
}

fn set_billing(manage: &str, replaces: Option<u64>) -> Request {
    Request::SetPrincipal {
        principal: billing(manage),
        replaces,
    }
}

/// Whoever only observes opens the screen too. Nothing is wrong then.
#[test]
fn a_broker_that_lists_no_principals_is_no_problem() {
    let mut app = console();
    app.reply(0, broker());
    let problems = wrong(&app);
    app.key(Key::Char('7'));
    app.unlisted("not allowed");
    let told = "Principals (not listed: not allowed; only an admin gets them)";
    assert_shows(&mut app, &[told]);
    assert_eq!(wrong(&app), problems);
    app.reply(0, Reply::Principals(Vec::new()));
    assert_shows(&mut app, &["Principals (none;"]);
}

#[test]
fn a_principal_is_set_from_the_form() {
    let mut app = console();
    app.reply(0, broker());
    assert!(!app.requests(0).contains(&Request::Principals));
    // The screen asks for them at once, and no other screen does.
    assert_eq!(app.key(Key::Char('7')), Action::Refresh);
    assert_eq!(app.requests(0).last(), Some(&Request::Principals));
    assert!(screen(&mut app).contains("Principals (waiting for the broker)"));
    app.reply(0, Reply::Principals(Vec::new()));
    app.key(Key::Char('e'));
    assert!(screen(&mut app).contains("no principal to change"));

    app.key(Key::Char('n'));
    assert!(screen(&mut app).contains("New principal"));
    type_text(&mut app, "billing");
    assert_eq!(app.key(Key::Enter), Action::None);
    assert!(screen(&mut app).contains("a principal needs a key or a password"));
    // A pasted key can bring line ends along.
    app.key(Key::Down);
    app.paste(&format!("{PUBLIC}\n"));
    app.key(Key::Down);
    let fields = [
        "Invoices",
        "invoices.eu, audit",
        "invoices.*",
        "Billing-*",
        "yes",
    ];
    for text in fields {
        app.key(Key::Down);
        type_text(&mut app, text);
    }
    assert_eq!(app.key(Key::Enter), Action::None);
    let text = screen(&mut app);
    assert!(
        text.contains("Read topics Invoices: a topic pattern"),
        "{text}"
    );
    for _ in 0..4 {
        app.key(Key::Up);
    }
    for _ in 0.."Invoices".len() {
        app.key(Key::Backspace);
    }
    type_text(&mut app, "invoices.*");
    let set = set_billing("invoices.*", None);
    assert_eq!(app.key(Key::Enter), command(set));
    app.reply(0, Reply::PrincipalSet);
    assert!(screen(&mut app).contains("set principal billing"));
}

#[test]
fn a_principal_is_changed_at_its_version_and_removed_after_asking() {
    let mut app = console();
    app.reply(0, broker());
    show(&mut app, Screen::Principals);
    app.reply(
        0,
        Reply::Principals(vec![PrincipalRow {
            version: 7,
            principal: billing("invoices.*"),
        }]),
    );
    let text = screen(&mut app);
    for shown in [PUBLIC, "invoices.eu audit", "billing (version 7)"] {
        assert!(text.contains(shown), "{shown}:\n{text}");
    }

    // A change keeps what the form does not touch, and names the version.
    app.key(Key::Char('e'));
    assert!(screen(&mut app).contains("Change principal"));
    for _ in 0..5 {
        app.key(Key::Down);
    }
    app.key(Key::Backspace);
    type_text(&mut app, "eu");
    let change = set_billing("invoices.eu", Some(7));
    assert_eq!(app.key(Key::Enter), command(change));
    // Nothing else starts before the reply.
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("setting principal billing"));
    app.reply(0, Reply::PrincipalSet);
    app.key(Key::Char('d'));
    assert!(screen(&mut app).contains("Delete principal billing? y deletes"));
    let remove = Request::RemovePrincipal {
        name: "billing".into(),
        replaces: 7,
    };
    assert_eq!(app.key(Key::Char('y')), command(remove));
    app.reply(0, Reply::PrincipalRemoved);
    assert!(screen(&mut app).contains("deleted principal billing"));
}

#[test]
fn a_password_is_typed_unseen_and_kept_until_it_changes() {
    /// The password the form sends, once it changed what `keys` types.
    fn sent(password: Option<&Password>, typed: &str) -> Option<Password> {
        let mut app = console();
        app.reply(0, broker());
        show(&mut app, Screen::Principals);
        let principal = Principal {
            password: password.cloned().map(Box::new),
            ..billing("invoices.*")
        };
        let row = PrincipalRow {
            version: 7,
            principal,
        };
        app.reply(0, Reply::Principals(vec![row]));
        app.key(Key::Char('e'));
        app.key(Key::Down);
        app.key(Key::Down);
        type_text(&mut app, typed);
        assert!(typed.len() < 2 || !screen(&mut app).contains(typed));
        let Action::Command(mut requests) = app.key(Key::Enter) else {
            panic!("the form sends nothing");
        };
        let Some((_, Request::SetPrincipal { principal, .. })) = requests.pop() else {
            panic!("the form sends no principal");
        };
        principal.password.map(|password| *password)
    }
    let old = Password::of("old one").unwrap();
    assert_eq!(sent(None, ""), None);
    assert_eq!(sent(Some(&old), ""), Some(old.clone()));
    assert_eq!(sent(Some(&old), "-"), None);
    let new = sent(Some(&old), "new one").unwrap();
    assert!(new.matches("new one"));
}
