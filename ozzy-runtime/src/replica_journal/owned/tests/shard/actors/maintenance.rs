use super::*;

#[test]
fn maintenance_leaves_foreground_turns_between_jobs() {
    let (mut controller, io) = setup();
    let mut actors: Vec<_> = (0..3)
        .map(|broker| {
            let actor = unstarted_actor(&mut controller, &io, 0, broker, 64);
            let actor = if broker == 0 {
                actor
                    .with_storage_validation(Duration::from_millis(1))
                    .unwrap()
            } else {
                actor
            };
            Actor::new(actor)
        })
        .collect();
    for _ in 0..1000 {
        round(&mut actors, Duration::ZERO);
        settle(&mut controller, &[]);
        if actors.iter().all(|actor| actor.status().application_ready) {
            break;
        }
    }
    assert!(actors.iter().all(|actor| actor.status().application_ready));
    let leader = &mut actors[0];
    for expected in 1..=3 {
        let now = Duration::from_millis(expected);
        // Each interval admits one job, however many turns it has.
        for _ in 0..100 {
            leader.advance(now).unwrap();
            settle(&mut controller, &[]);
            observe(leader, now);
        }
        assert_eq!(leader.status().maintenance.validation_steps, expected);
    }
    for actor in actors {
        close(&mut controller, actor);
    }
}
