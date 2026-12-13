use super::*;

fn workload(name: &str, p50: f64, p999: f64) -> Workload {
    let measure = Measure {
        rate: 1000.0,
        p50,
        p99: p999 / 2.0,
        p999,
        wire: None,
    };
    Workload {
        name: name.to_owned(),
        max: false,
        message_bytes: 1000.0,
        iggy: measure,
        ozzy: measure,
        sources: (0, 0),
    }
}

#[test]
fn log_panel_spans_whole_decades_and_labels_dense_ones() {
    let rows = [workload("a", 1.2, 73.0), workload("b", 1.5, 9.0)];
    let rows = rows.iter().collect::<Vec<_>>();
    let panel = Panel::new(0.0, 200.0, 0.0, 10.0, &rows).log(&rows);
    assert!(matches!(panel.scale, Scale::Log(0, 2)));
    assert!((panel.at(1.0) - 0.0).abs() < 1e-9);
    assert!((panel.at(10.0) - 100.0).abs() < 1e-9);
    assert!((panel.at(1000.0) - 200.0).abs() < 1e-9);
    let labels = panel
        .ticks()
        .into_iter()
        .map(|(_, l)| l)
        .collect::<Vec<_>>();
    assert_eq!(labels, ["1", "2", "5", "10", "20", "50", "100"]);
    assert_eq!(ms_label(5000.0), "5 s");
    assert_eq!(significant(45.43), "45.4");
    assert_eq!(significant(1.764), "1.76");
    assert_eq!(count(1_549_000.0), "1.55M");
    assert_eq!(count(45_712.0), "45.7K");
}
