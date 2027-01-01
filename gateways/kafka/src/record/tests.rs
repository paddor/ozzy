use super::*;
use bytes::Bytes;

fn slices(parts: &[Bytes; 3]) -> [&[u8]; 3] {
    [&parts[0], &parts[1], &parts[2]]
}

#[test]
fn a_record_reads_back_with_nulls_headers_and_time() {
    let records = [
        Record {
            timestamp: 1_700_000_000_123,
            key: Some(b"key"),
            value: Some(b"value"),
            headers: vec![(b"a", Some(b"1")), (b"a", None), (b"", Some(b""))],
        },
        Record {
            timestamp: sentinel::NO_TIMESTAMP,
            key: None,
            value: None,
            headers: Vec::new(),
        },
        Record {
            timestamp: 0,
            key: Some(b""),
            value: Some(b""),
            headers: Vec::new(),
        },
    ];
    for record in records {
        let parts = owned_parts(&record);
        assert_eq!(&parts[0][..], record.value.unwrap_or_default());
        assert_eq!(stored(&slices(&parts)), Some(record));
    }
}

#[test]
fn the_trailer_layout_is_fixed() {
    let record = Record {
        timestamp: 0x0102,
        key: None,
        value: Some(b"v"),
        headers: vec![(b"h", Some(b"x")), (b"n", None)],
    };
    #[rustfmt::skip]
    let trailer = [
        b'O', b'Z', b'K', 1,                // magic
        2,                                  // null key
        0, 0, 0, 0, 0, 0, 1, 2,             // timestamp
        3,                                  // two headers
        2, b'h', 2, b'x',                   // "h" = "x"
        2, b'n', 0,                         // "n" = null
    ];
    let parts = owned_parts(&record);
    assert_eq!((&parts[0][..], &parts[1][..]), (&b"v"[..], &b""[..]));
    assert_eq!(&parts[2][..], trailer);
}

#[test]
fn other_records_are_not_taken_for_the_gateways() {
    let record = Record {
        timestamp: 5,
        key: Some(b"k"),
        value: Some(b"v"),
        headers: vec![(b"h", None)],
    };
    let written = owned_parts(&record);
    let [value, key, trailer] = slices(&written);
    // A native record of one part or of three.
    assert_eq!(stored(&[value]), None);
    assert_eq!(stored(&[value, key]), None);
    assert_eq!(stored(&[value, key, b"plain"]), None);
    assert_eq!(stored(&[value, key, trailer, b""]), None);
    // A trailer cut short or with bytes after it.
    for length in 0..trailer.len() {
        assert_eq!(stored(&[value, key, &trailer[..length]]), None, "{length}");
    }
    let mut long = trailer.to_vec();
    long.push(0);
    assert_eq!(stored(&[value, key, &long]), None);
    // A header count the trailer cannot hold.
    let mut lying = trailer.to_vec();
    lying[13] = 0x7f;
    assert_eq!(stored(&[value, key, &lying]), None);
}

#[test]
fn a_retried_batch_gets_the_same_message_ids() {
    let producer = Producer {
        id: 0x0102_0304_0506_0708,
        epoch: 0x0a0b,
        sequence: 7,
    };
    let id = message_id(producer, 2);
    let expected = [b'K', 1, 0x0a, 0x0b, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 9];
    assert_eq!(id.as_bytes(), &expected);
    assert_eq!(message_id(producer, 2), id);
    // Another record, epoch, or producer is another ID.
    assert_ne!(message_id(producer, 3), id);
    let epoch = Producer {
        epoch: 0x0a0c,
        ..producer
    };
    assert_ne!(message_id(epoch, 2), id);
    // Sequences wrap to zero after the largest.
    let last = Producer {
        sequence: i32::MAX,
        ..producer
    };
    assert_eq!(
        &message_id(last, 0).as_bytes()[12..],
        &[0x7f, 0xff, 0xff, 0xff]
    );
    assert_eq!(&message_id(last, 1).as_bytes()[12..], &[0, 0, 0, 0]);
}
