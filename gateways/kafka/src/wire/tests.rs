use super::*;

#[test]
fn integers_and_strings_round_trip_in_both_encodings() {
    for compact in [false, true] {
        let mut out = Vec::new();
        let mut writer = Writer::new(&mut out);
        writer.i8(-3);
        writer.bool(true);
        writer.i16(-300);
        writer.i32(70_000);
        writer.i64(-5_000_000_000);
        writer.string("orders", compact);
        writer.nullable_string(None, compact);
        writer.nullable_string(Some(""), compact);
        writer.i32s(&[1, -2, 3], compact);
        writer.count(None, compact);
        writer.tags(compact);

        let mut reader = Reader::new(&out);
        assert_eq!(reader.i8(), Ok(-3));
        assert_eq!(reader.bool(), Ok(true));
        assert_eq!(reader.i16(), Ok(-300));
        assert_eq!(reader.i32(), Ok(70_000));
        assert_eq!(reader.i64(), Ok(-5_000_000_000));
        assert_eq!(reader.string(compact), Ok("orders"));
        assert_eq!(reader.nullable_string(compact), Ok(None));
        assert_eq!(reader.nullable_string(compact), Ok(Some("")));
        assert_eq!(reader.count(compact, 4), Ok(Some(3)));
        let values = [reader.i32(), reader.i32(), reader.i32()];
        assert_eq!(values, [Ok(1), Ok(-2), Ok(3)]);
        assert_eq!(reader.count(compact, 4), Ok(None));
        assert_eq!(reader.tags(compact), Ok(()));
        assert_eq!(reader.remaining(), 0);
    }
}

#[test]
fn unsigned_varints_cover_32_bits_and_no_more() {
    for value in [0, 1, 127, 128, 300, 16_383, 16_384, u32::MAX] {
        let mut out = Vec::new();
        Writer::new(&mut out).uvarint(value);
        let mut reader = Reader::new(&out);
        assert_eq!(reader.uvarint(), Ok(value));
        assert_eq!(reader.remaining(), 0);
    }
    // 33 bits, a sixth byte, and a value cut short.
    assert_eq!(
        Reader::new(&[0xff, 0xff, 0xff, 0xff, 0x1f]).uvarint(),
        Err(Malformed)
    );
    assert_eq!(
        Reader::new(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x00]).uvarint(),
        Err(Malformed)
    );
    assert_eq!(Reader::new(&[0x80]).uvarint(), Err(Malformed));
}

#[test]
fn a_count_must_fit_the_bytes_that_are_left() {
    // Two billion elements announced in four bytes.
    let huge = i32::MAX.to_be_bytes();
    assert_eq!(Reader::new(&huge).count(false, 1), Err(Malformed));
    let mut compact = Vec::new();
    Writer::new(&mut compact).uvarint(u32::MAX);
    assert_eq!(Reader::new(&compact).count(true, 1), Err(Malformed));

    // Three elements of four bytes need twelve bytes.
    let mut short = 3_i32.to_be_bytes().to_vec();
    short.extend_from_slice(&[0; 11]);
    assert_eq!(Reader::new(&short).count(false, 4), Err(Malformed));
    short.push(0);
    assert_eq!(Reader::new(&short).count(false, 4), Ok(Some(3)));

    // A negative count other than null.
    let negative = (-2_i32).to_be_bytes();
    assert_eq!(Reader::new(&negative).count(false, 1), Err(Malformed));
}

#[test]
fn strings_stay_inside_the_request_and_are_utf8() {
    // Length 5, two bytes present.
    assert_eq!(
        Reader::new(&[0, 5, b'a', b'b']).string(false),
        Err(Malformed)
    );
    assert_eq!(Reader::new(&[6, b'a', b'b']).string(true), Err(Malformed));
    assert_eq!(Reader::new(&[0, 1, 0xff]).string(false), Err(Malformed));
    // Null where a string is required, and a negative length.
    assert_eq!(Reader::new(&[0xff, 0xff]).string(false), Err(Malformed));
    assert_eq!(Reader::new(&[0]).string(true), Err(Malformed));
    assert_eq!(
        Reader::new(&[0xff, 0xfe]).nullable_string(false),
        Err(Malformed)
    );
    // A compact string longer than a `STRING` can be.
    for length in [i16::MAX as usize, i16::MAX as usize + 1] {
        let mut out = Vec::new();
        Writer::new(&mut out).string(&"a".repeat(length), true);
        let read = Reader::new(&out).string(true).map(str::len);
        let fits = i16::try_from(length).is_ok();
        assert_eq!(read, if fits { Ok(length) } else { Err(Malformed) });
    }
}

#[test]
fn tagged_fields_are_skipped_within_the_request() {
    // Two fields: tag 0 with two bytes, tag 5 with none.
    let mut reader = Reader::new(&[2, 0, 2, 0xaa, 0xbb, 5, 0, 0x7f]);
    assert_eq!(reader.tags(true), Ok(()));
    assert_eq!(reader.i8(), Ok(0x7f));
    // A field longer than the request, and more fields than bytes.
    assert_eq!(Reader::new(&[1, 0, 9, 0xaa]).tags(true), Err(Malformed));
    assert_eq!(
        Reader::new(&[0xff, 0xff, 0x03, 0]).tags(true),
        Err(Malformed)
    );
}

/// Zigzag varints as a client writes them.
pub(crate) fn varlong(out: &mut Vec<u8>, value: i64) {
    let mut raw = ((value << 1) ^ (value >> 63)).cast_unsigned();
    while raw >= 0x80 {
        out.push(raw as u8 | 0x80);
        raw >>= 7;
    }
    out.push(raw as u8);
}

#[test]
fn zigzag_varints_cover_their_ranges() {
    for value in [
        0,
        -1,
        1,
        -2,
        63,
        -64,
        64,
        i64::from(i32::MAX),
        i64::from(i32::MIN),
    ] {
        let mut out = Vec::new();
        varlong(&mut out, value);
        assert_eq!(Reader::new(&out).varint(), Ok(value as i32), "{value}");
        assert_eq!(Reader::new(&out).varlong(), Ok(value));
    }
    for value in [i64::MAX, i64::MIN, 1 << 40] {
        let mut out = Vec::new();
        varlong(&mut out, value);
        assert_eq!(Reader::new(&out).varlong(), Ok(value));
        assert_eq!(Reader::new(&out).varint(), Err(Malformed), "past 32 bits");
    }
    // Eleven bytes, and a tenth byte with more than the top bit.
    assert_eq!(Reader::new(&[0x80; 11]).varlong(), Err(Malformed));
    let mut wide = vec![0xff; 9];
    wide.push(0x02);
    assert_eq!(Reader::new(&wide).varlong(), Err(Malformed));
}

#[test]
fn byte_ranges_stay_inside_the_request() {
    // Length 2 as a zigzag varint, then null, then a length past the end.
    let mut reader = Reader::new(&[4, 0xaa, 0xbb, 1, 6, 0xcc]);
    assert_eq!(reader.varint_bytes(), Ok(Some(&[0xaa, 0xbb][..])));
    assert_eq!(reader.varint_bytes(), Ok(None));
    assert_eq!(reader.varint_bytes(), Err(Malformed));
    // Length -2.
    assert_eq!(Reader::new(&[3]).varint_bytes(), Err(Malformed));
    for compact in [false, true] {
        let mut out = Vec::new();
        let mut writer = Writer::new(&mut out);
        writer.count(Some(3), compact);
        out.extend_from_slice(&[1, 2, 3]);
        Writer::new(&mut out).count(None, compact);
        Writer::new(&mut out).count(Some(9), compact);
        let mut reader = Reader::new(&out);
        assert_eq!(reader.nullable_bytes(compact), Ok(Some(&[1, 2, 3][..])));
        assert_eq!(reader.nullable_bytes(compact), Ok(None));
        assert_eq!(reader.nullable_bytes(compact), Err(Malformed));
    }
}

#[test]
fn counted_sizes_match_what_is_written() {
    let values = [0, 1, -1, 63, -64, 64, -65, 8191, 8192, i64::from(i32::MAX)];
    for value in values.into_iter().chain([i64::MAX, i64::MIN]) {
        let mut out = Vec::new();
        Writer::new(&mut out).varlong(value);
        assert_eq!(Writer::varlong_len(value), out.len(), "{value}");
    }
    for bytes in [None, Some(&b""[..]), Some(&[7; 200][..])] {
        let mut out = Vec::new();
        Writer::new(&mut out).varint_bytes(bytes);
        assert_eq!(Writer::varint_bytes_len(bytes), out.len(), "{bytes:?}");
    }
}
