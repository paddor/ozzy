use super::*;

/// A framed request as a client sends it. `flexible` says whether the
/// header ends with tagged fields.
pub(crate) fn request(
    (key, version, correlation): (i16, i16, i32),
    flexible: bool,
    body: impl FnOnce(&mut Writer<'_>),
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.i32(0);
    writer.i16(key);
    writer.i16(version);
    writer.i32(correlation);
    writer.nullable_string(Some("test-client"), false);
    writer.tags(flexible);
    body(&mut writer);
    seal(&mut out);
    out
}

/// A framed request of `api`.
pub(crate) fn request_of(
    api: Api,
    version: i16,
    correlation: i32,
    body: impl FnOnce(&mut Writer<'_>),
) -> Vec<u8> {
    let flexible = api.flexible(version);
    request((api.key(), version, correlation), flexible, body)
}

/// A framed `ApiVersions` request.
pub(crate) fn versions_request(version: i16, correlation: i32) -> Vec<u8> {
    request_of(Api::ApiVersions, version, correlation, |writer| {
        if version >= 3 {
            writer.string("test", true);
            writer.string("1.0", true);
            writer.tags(true);
        }
    })
}

/// The error and the `(key, first, last)` rows of an `ApiVersions` answer
/// body.
pub(crate) fn versions_answer(reader: &mut Reader<'_>, version: i16) -> (i16, Vec<[i16; 3]>) {
    let flexible = version >= 3;
    let error = reader.i16().unwrap();
    let count = reader.count(flexible, 6).unwrap().unwrap();
    let mut rows = Vec::new();
    for _ in 0..count {
        rows.push([(); 3].map(|()| reader.i16().unwrap()));
        reader.tags(flexible).unwrap();
    }
    if version >= 1 {
        assert_eq!(reader.i32(), Ok(0), "no throttling");
    }
    reader.tags(flexible).unwrap();
    assert_eq!(reader.remaining(), 0);
    (error, rows)
}

/// The rows the gateway advertises.
pub(crate) fn advertised() -> Vec<[i16; 3]> {
    vec![
        [0, 3, 9],
        [1, 4, 12],
        [2, 1, 6],
        [3, 4, 9],
        [18, 0, 3],
        [19, 0, 7],
        [20, 0, 6],
        [22, 0, 5],
        [32, 0, 4],
        [33, 0, 2],
        [37, 0, 3],
        [44, 0, 1],
        [60, 0, 2],
    ]
}

/// A gateway on a trusted network, without a groups topic.
const OFFERED: Offered = Offered {
    groups: false,
    transactions: false,
    sasl: false,
};

/// The rows a gateway with a groups topic advertises.
pub(crate) fn advertised_with_groups() -> Vec<[i16; 3]> {
    let mut rows = advertised();
    let groups = [
        [8, 2, 9],
        [9, 1, 9],
        [10, 0, 4],
        [11, 0, 9],
        [12, 0, 4],
        [13, 0, 5],
        [14, 0, 5],
        [15, 0, 6],
        [16, 0, 5],
    ];
    rows.splice(4..4, groups);
    rows.extend([[42, 0, 2], [47, 0, 0]]);
    rows.sort_unstable();
    rows
}

/// The rows of `rows` with those of a gateway with a transactions topic.
pub(crate) fn with_transactions(mut rows: Vec<[i16; 3]>) -> Vec<[i16; 3]> {
    rows.extend([[24, 0, 3], [25, 0, 3], [26, 0, 3], [28, 0, 3]]);
    rows.sort_unstable();
    rows
}

/// The rows of `rows` with those of a gateway whose users sign in.
pub(crate) fn with_sasl(mut rows: Vec<[i16; 3]>) -> Vec<[i16; 3]> {
    rows.extend([[17, 1, 1], [36, 0, 2]]);
    rows.sort_unstable();
    rows
}

/// The body of a framed request, after its size.
fn framed(request: &[u8]) -> Reader<'_> {
    let (size, body) = request.split_at(4);
    assert_eq!(size, (body.len() as u32).to_be_bytes());
    Reader::new(body)
}

#[test]
fn a_header_is_read_in_every_advertised_version() {
    for api in Api::ALL {
        let (first, last) = api.versions();
        for version in first..=last {
            let request = request_of(api, version, 77, |writer| writer.i8(42));
            let mut reader = framed(&request);
            let header = Header::read(&mut reader).unwrap();
            let expected = Header {
                api,
                version,
                correlation: 77,
                client: Some("test-client"),
            };
            assert_eq!(header, expected);
            assert_eq!(reader.i8(), Ok(42), "the reader stands at the body");
            let flexible = version
                >= match api {
                    Api::Produce | Api::Metadata => 9,
                    Api::Fetch => 12,
                    Api::OffsetCommit => 8,
                    Api::ListOffsets | Api::JoinGroup | Api::OffsetFetch => 6,
                    Api::DescribeGroups | Api::CreateTopics => 5,
                    Api::Heartbeat
                    | Api::LeaveGroup
                    | Api::SyncGroup
                    | Api::DescribeConfigs
                    | Api::DeleteTopics => 4,
                    Api::FindCoordinator
                    | Api::ApiVersions
                    | Api::ListGroups
                    | Api::AddPartitionsToTxn
                    | Api::AddOffsetsToTxn
                    | Api::EndTxn
                    | Api::TxnOffsetCommit => 3,
                    Api::InitProducerId
                    | Api::DeleteGroups
                    | Api::SaslAuthenticate
                    | Api::CreatePartitions
                    | Api::AlterConfigs => 2,
                    Api::IncrementalAlterConfigs => 1,
                    Api::DescribeCluster => 0,
                    Api::OffsetDelete | Api::SaslHandshake => i16::MAX,
                };
            assert_eq!(api.flexible(version), flexible);
            // An ApiVersions answer never has header tags.
            assert_eq!(header.tagged_answer(), flexible && api != Api::ApiVersions);
        }
    }
}

#[test]
fn what_the_gateway_does_not_answer_is_refused() {
    let read = |request: &[u8]| Header::read(&mut framed(request)).map(|header| header.version);
    // SaslHandshake 0 is not served; 9999 is no API.
    for key in [17, 9999, -1] {
        assert_eq!(
            read(&request((key, 0, 1), false, |_| {})),
            Err(Refused::Close)
        );
    }
    for version in [-1, 3, 10, i16::MAX] {
        let request = request((Api::Metadata.key(), version, 1), false, |_| {});
        assert_eq!(read(&request), Err(Refused::Close));
    }
    // Fetch from version 13 names topics by ID, which the gateway has not.
    for (api, version) in [(Api::Fetch, 3), (Api::Fetch, 13), (Api::ListOffsets, 0)] {
        let request = request((api.key(), version, 1), false, |_| {});
        assert_eq!(read(&request), Err(Refused::Close));
    }
    // An unknown ApiVersions version is answered, whatever follows it.
    for version in [-1, 4, i16::MAX] {
        let mut request = request((Api::ApiVersions.key(), version, 5), false, |_| {});
        request.truncate(4 + 8);
        let refused = Header::read(&mut Reader::new(&request[4..]));
        assert_eq!(refused, Err(Refused::Versions { correlation: 5 }));
    }
    // Cut short anywhere, a header is refused.
    let whole = request_of(Api::Metadata, 9, 1, |_| {});
    for length in 4..whole.len() {
        let cut = Header::read(&mut Reader::new(&whole[4..length]));
        assert_eq!(cut, Err(Refused::Close), "cut at {length}");
    }
}

#[test]
fn an_api_versions_answer_lists_what_the_gateway_answers() {
    for version in 0..=3 {
        let mut out = Vec::new();
        let mut writer = begin(&mut out, 9, false);
        write_versions(&mut writer, version, error::NONE, OFFERED);
        seal(&mut out);
        let mut reader = framed(&out);
        assert_eq!(reader.i32(), Ok(9));
        assert_eq!(
            versions_answer(&mut reader, version),
            (error::NONE, advertised())
        );
        // With a groups topic the group APIs are listed too, those about
        // transactions with a topic for them, and those that sign in where
        // users do.
        for (transactions, sasl) in [(false, false), (false, true), (true, false)] {
            let mut out = Vec::new();
            let mut writer = begin(&mut out, 9, false);
            let offered = Offered {
                groups: true,
                transactions,
                sasl,
            };
            write_versions(&mut writer, version, error::NONE, offered);
            seal(&mut out);
            let mut reader = framed(&out);
            assert_eq!(reader.i32(), Ok(9));
            let mut expected = advertised_with_groups();
            if transactions {
                expected = with_transactions(expected);
            }
            if sasl {
                expected = with_sasl(expected);
            }
            let listed = versions_answer(&mut reader, version);
            assert_eq!(listed, (error::NONE, expected));
        }
    }
    // The table matches the API list, in ascending key order.
    let rows: Vec<_> = Api::ALL
        .iter()
        .map(|api| [api.key(), api.versions().0, api.versions().1])
        .collect();
    let all = with_sasl(with_transactions(advertised_with_groups()));
    assert_eq!(rows, all);
    assert!(rows.is_sorted());
}

#[test]
fn an_api_versions_request_is_read_in_every_version() {
    for version in 0..=3 {
        let request = versions_request(version, 1);
        let mut reader = framed(&request);
        Header::read(&mut reader).unwrap();
        assert_eq!(read_versions(&mut reader, version), Ok(()));
        assert_eq!(reader.remaining(), 0);
    }
    // Version 3 without its client software fields.
    let request = request_of(Api::ApiVersions, 3, 1, |_| {});
    let mut reader = framed(&request);
    Header::read(&mut reader).unwrap();
    assert_eq!(read_versions(&mut reader, 3), Err(Malformed));
}

/// Bytes written out by hand from Kafka's protocol guide, so the reader
/// and the writer are not only checked against each other.
#[test]
fn the_layouts_match_kafka_byte_for_byte() {
    // ApiVersions v3 from client "test", software "test" "1.0".
    #[rustfmt::skip]
    let request = [
        0x00, 0x12, 0x00, 0x03, 0x00, 0x00, 0x00, 0x01, // key, version, correlation
        0x00, 0x04, b't', b'e', b's', b't', 0x00,       // client ID, header tags
        0x05, b't', b'e', b's', b't',                   // software name
        0x04, b'1', b'.', b'0', 0x00,                   // software version, tags
    ];
    let mut reader = Reader::new(&request);
    let header = Header::read(&mut reader).unwrap();
    assert_eq!((header.api, header.version), (Api::ApiVersions, 3));
    assert_eq!((header.correlation, header.client), (1, Some("test")));
    assert_eq!(read_versions(&mut reader, 3), Ok(()));
    assert_eq!(reader.remaining(), 0);

    let answer = |version| {
        let mut out = Vec::new();
        let mut writer = begin(&mut out, 1, false);
        write_versions(&mut writer, version, error::NONE, OFFERED);
        seal(&mut out);
        out
    };
    #[rustfmt::skip]
    let version_0 = [
        0x00, 0x00, 0x00, 0x58,             // size
        0x00, 0x00, 0x00, 0x01,             // correlation
        0x00, 0x00,                         // no error
        0x00, 0x00, 0x00, 0x0d,             // thirteen APIs
        0x00, 0x00, 0x00, 0x03, 0x00, 0x09, // Produce 3 to 9
        0x00, 0x01, 0x00, 0x04, 0x00, 0x0c, // Fetch 4 to 12
        0x00, 0x02, 0x00, 0x01, 0x00, 0x06, // ListOffsets 1 to 6
        0x00, 0x03, 0x00, 0x04, 0x00, 0x09, // Metadata 4 to 9
        0x00, 0x12, 0x00, 0x00, 0x00, 0x03, // ApiVersions 0 to 3
        0x00, 0x13, 0x00, 0x00, 0x00, 0x07, // CreateTopics 0 to 7
        0x00, 0x14, 0x00, 0x00, 0x00, 0x06, // DeleteTopics 0 to 6
        0x00, 0x16, 0x00, 0x00, 0x00, 0x05, // InitProducerId 0 to 5
        0x00, 0x20, 0x00, 0x00, 0x00, 0x04, // DescribeConfigs 0 to 4
        0x00, 0x21, 0x00, 0x00, 0x00, 0x02, // AlterConfigs 0 to 2
        0x00, 0x25, 0x00, 0x00, 0x00, 0x03, // CreatePartitions 0 to 3
        0x00, 0x2c, 0x00, 0x00, 0x00, 0x01, // IncrementalAlterConfigs 0 to 1
        0x00, 0x3c, 0x00, 0x00, 0x00, 0x02, // DescribeCluster 0 to 2
    ];
    assert_eq!(answer(0), version_0);
    #[rustfmt::skip]
    let version_3 = [
        0x00, 0x00, 0x00, 0x67,                   // size
        0x00, 0x00, 0x00, 0x01,                   // correlation, no header tags
        0x00, 0x00,                               // no error
        0x0e,                                     // thirteen APIs, compact
        0x00, 0x00, 0x00, 0x03, 0x00, 0x09, 0x00, // Produce 3 to 9, tags
        0x00, 0x01, 0x00, 0x04, 0x00, 0x0c, 0x00, // Fetch 4 to 12, tags
        0x00, 0x02, 0x00, 0x01, 0x00, 0x06, 0x00, // ListOffsets 1 to 6, tags
        0x00, 0x03, 0x00, 0x04, 0x00, 0x09, 0x00, // Metadata 4 to 9, tags
        0x00, 0x12, 0x00, 0x00, 0x00, 0x03, 0x00, // ApiVersions 0 to 3, tags
        0x00, 0x13, 0x00, 0x00, 0x00, 0x07, 0x00, // CreateTopics 0 to 7, tags
        0x00, 0x14, 0x00, 0x00, 0x00, 0x06, 0x00, // DeleteTopics 0 to 6, tags
        0x00, 0x16, 0x00, 0x00, 0x00, 0x05, 0x00, // InitProducerId 0 to 5, tags
        0x00, 0x20, 0x00, 0x00, 0x00, 0x04, 0x00, // DescribeConfigs 0 to 4, tags
        0x00, 0x21, 0x00, 0x00, 0x00, 0x02, 0x00, // AlterConfigs 0 to 2, tags
        0x00, 0x25, 0x00, 0x00, 0x00, 0x03, 0x00, // CreatePartitions 0 to 3, tags
        0x00, 0x2c, 0x00, 0x00, 0x00, 0x01, 0x00, // IncrementalAlterConfigs 0 to 1, tags
        0x00, 0x3c, 0x00, 0x00, 0x00, 0x02, 0x00, // DescribeCluster 0 to 2, tags
        0x00, 0x00, 0x00, 0x00,                   // throttle time
        0x00,                                     // tags
    ];
    assert_eq!(answer(3), version_3);
}
