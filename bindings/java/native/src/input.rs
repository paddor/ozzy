use crate::state::{Request, text};
use jni::{
    JNIEnv,
    objects::{JByteArray, JLongArray, JObjectArray, JString},
};
use ozzy::{
    ConsumerMemberId, GroupReaderConfig, GroupStart, MessageId, Offset, ProducerIdentity,
    ReaderStart, RecordInput, TopicCheckpoint, TopicId,
};
use ozzy_bindings::Open;
use std::{path::Path, time::Duration};

pub(crate) fn longs(env: &JNIEnv<'_>, values: &JLongArray<'_>) -> Result<Vec<i64>, String> {
    if values.is_null() {
        return Ok(Vec::new());
    }
    let mut result = vec![0; env.get_array_length(values).map_err(text)? as usize];
    env.get_long_array_region(values, 0, &mut result)
        .map_err(text)?;
    Ok(result)
}
pub(crate) fn id(hi: u64, lo: u64) -> [u8; 16] {
    let mut id = [0; 16];
    id[..8].copy_from_slice(&hi.to_be_bytes());
    id[8..].copy_from_slice(&lo.to_be_bytes());
    id
}
/// A string, or `None` for `null`.
fn string(env: &mut JNIEnv<'_>, value: &JString<'_>) -> Result<Option<String>, String> {
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(env.get_string(value).map_err(text)?.into()))
}
/// The brokers: `addresses` holds the control endpoint, data endpoint, and
/// public key of each, `ids` the two halves of its ID.
pub(crate) fn target(
    env: &mut JNIEnv<'_>,
    addresses: &JObjectArray<'_>,
    ids: &JLongArray<'_>,
    key_file: &JString<'_>,
) -> Result<ozzy::client::Target, String> {
    let ids = longs(env, ids)?;
    let (pairs, rest) = ids.as_chunks::<2>();
    let strings = env.get_array_length(addresses).map_err(text)? as usize;
    if pairs.is_empty() || !rest.is_empty() || strings != 3 * pairs.len() {
        return Err("invalid broker addresses".into());
    }
    let mut brokers = Vec::new();
    for (index, pair) in pairs.iter().enumerate() {
        let mut read = |field: usize| -> Result<Option<String>, String> {
            let at = i32::try_from(3 * index + field).map_err(text)?;
            let value = env.get_object_array_element(addresses, at);
            string(env, &value.map_err(text)?.into())
        };
        let required = |value: Option<String>| value.ok_or("a broker has no endpoint");
        brokers.push(ozzy_bindings::Broker {
            node: id(pair[0] as u64, pair[1] as u64),
            peer: required(read(0)?)?,
            data_peer: required(read(1)?)?,
            public_key: read(2)?,
        });
    }
    let key_file = string(env, key_file)?;
    Ok(ozzy_bindings::target(
        brokers,
        key_file.as_deref().map(Path::new),
    )?)
}
pub(crate) fn config(
    env: &JNIEnv<'_>,
    target: ozzy::client::Target,
    settings: &JLongArray<'_>,
) -> Result<ozzy_bindings::Config, String> {
    let settings = longs(env, settings)?;
    if settings.len() != 16 {
        return Err("invalid client configuration shape".into());
    }
    let mut bounds = [0; 6];
    let mut capacity = [0; 4];
    let mut batching = [0; 2];
    for (out, value) in bounds
        .iter_mut()
        .chain(capacity.iter_mut())
        .chain(batching.iter_mut())
        .zip(&settings[..12])
    {
        *out = usize::try_from(*value).map_err(text)?;
    }
    let timeout = u64::try_from(settings[12]).map_err(text)?;
    ozzy_bindings::Config::new(
        target,
        bounds,
        capacity,
        Duration::from_nanos(timeout),
        packing(&settings, batching)?,
    )?
    .with_owner_threads(usize::try_from(settings[14]).map_err(text)?)
}
/// Producer packing from the settings: codec at 13, pending bytes at 15
/// (0 bounds each partition only), and the target and window already read.
fn packing(
    settings: &[i64],
    [target, inflight]: [usize; 2],
) -> Result<ozzy_bindings::Batching, String> {
    Ok(ozzy_bindings::Batching {
        compression: match settings[13] {
            0 => ozzy_bindings::Compression::Raw,
            1 => ozzy_bindings::Compression::Lz4,
            2 => ozzy_bindings::Compression::Zstd,
            _ => return Err("invalid compression".into()),
        },
        target_bytes: Some(target),
        inflight_appends: Some(inflight),
        pending_bytes: match settings[15] {
            0 => None,
            bytes => Some(usize::try_from(bytes).map_err(text)?),
        },
    })
}

pub(crate) struct Inputs<'a> {
    pub(crate) topic: JString<'a>,
    pub(crate) options: JLongArray<'a>,
    pub(crate) parts: JObjectArray<'a>,
    pub(crate) key: JByteArray<'a>,
    pub(crate) id: JLongArray<'a>,
    pub(crate) identity: JByteArray<'a>,
}
/// `open` carries the client's shared links for producer and consumer opens.
pub(crate) fn request(
    env: &mut JNIEnv<'_>,
    op: i32,
    input: &Inputs<'_>,
    open: Option<Open>,
) -> Result<Request, String> {
    let opts = longs(env, &input.options)?;
    let open = || open.ok_or("not a client");
    match op {
        1 => {
            let identity = if input.identity.is_null() {
                None
            } else {
                let bytes = env
                    .convert_byte_array(&input.identity)
                    .map_err(text)?
                    .try_into()
                    .map_err(|_| "identity must be 32 bytes")?;
                Some(ProducerIdentity::from_bytes(bytes).map_err(text)?)
            };
            let takeover = opts.first() == Some(&1);
            if takeover && identity.is_none() {
                return Err("takeover requires identity".into());
            }
            Ok(Request::Producer(
                open()?,
                env.get_string(&input.topic).map_err(text)?.into(),
                identity,
                takeover,
            ))
        }
        2 => {
            let (start, partitions) = reader(&opts)?;
            Ok(Request::Consumer(
                open()?,
                env.get_string(&input.topic).map_err(text)?.into(),
                start,
                partitions,
            ))
        }
        3 => send(env, input, &opts),
        5 => Ok(Request::Next),
        7 => Ok(Request::Close),
        _ => Err("unknown operation".into()),
    }
}
fn reader(opts: &[i64]) -> Result<(ReaderStart, Option<Vec<u32>>), String> {
    let mut values = opts.iter().copied();
    let kind = values.next().ok_or("missing reader start")?;
    let count = values.next().ok_or("missing partition selection")?;
    let partitions = if count < 0 {
        None
    } else {
        let count = usize::try_from(count).map_err(text)?;
        if count > opts.len() {
            return Err("invalid partition selection".into());
        }
        Some(
            values
                .by_ref()
                .take(count)
                .map(|v| u32::try_from(v).map_err(text))
                .collect::<Result<Vec<_>, _>>()?,
        )
    };
    let start = match kind {
        0 => ReaderStart::Earliest,
        1 => ReaderStart::Latest,
        2 => {
            let hi = values.next().ok_or("missing checkpoint topic")? as u64;
            let lo = values.next().ok_or("missing checkpoint topic")? as u64;
            let remaining: Vec<_> = values.collect();
            if !remaining.len().is_multiple_of(2) {
                return Err("invalid checkpoint".into());
            }
            let positions = remaining
                .as_chunks::<2>()
                .0
                .iter()
                .map(|p| Ok((u32::try_from(p[0]).map_err(text)?, Offset::new(p[1] as u64))))
                .collect::<Result<Vec<_>, String>>()?;
            ReaderStart::Checkpoint(TopicCheckpoint {
                topic: TopicId::from_bytes(id(hi, lo)),
                positions,
            })
        }
        _ => return Err("unknown reader start".into()),
    };
    Ok((start, partitions))
}

/// Hold `record` until `due`, an absolute Unix time in milliseconds; a
/// negative one means none.
pub(crate) fn due(record: RecordInput, due: i64) -> RecordInput {
    match u64::try_from(due) {
        Ok(due) => record.with_due_millis(due),
        Err(_) => record,
    }
}

fn send(env: &mut JNIEnv<'_>, input: &Inputs<'_>, opts: &[i64]) -> Result<Request, String> {
    let [route, held] = *opts else {
        return Err("missing route or due time".into());
    };
    let ids = longs(env, &input.id)?;
    let id = match ids.as_slice() {
        [] => MessageId::new(),
        [hi, lo] if *hi != 0 || *lo != 0 => MessageId::from_bytes(id(*hi as u64, *lo as u64)),
        _ => return Err("message ID must be a nonzero UUID".into()),
    };
    let count = env.get_array_length(&input.parts).map_err(text)?;
    if count <= 0 {
        return Err("record needs at least one part".into());
    }
    let mut parts = Vec::new();
    for i in 0..count {
        let part: JByteArray<'_> = env
            .get_object_array_element(&input.parts, i)
            .map_err(text)?
            .into();
        parts.push(bytes::Bytes::from(
            env.convert_byte_array(&part).map_err(text)?,
        ));
        env.delete_local_ref(part).map_err(text)?;
    }
    let record = due(RecordInput::multipart(id, parts), held);
    let key = if route == -2 {
        Some(env.convert_byte_array(&input.key).map_err(text)?)
    } else {
        None
    };
    Ok(Request::Send(
        record,
        key,
        (route >= 0).then_some(route as u32),
    ))
}

/// Group open from `[start, member high, member low]`; start 0 is earliest,
/// 1 latest. The broker applies the start only when this join creates the group.
pub(crate) fn group(
    env: &mut JNIEnv<'_>,
    open: Open,
    topic: &JString<'_>,
    group: &JString<'_>,
    options: &JLongArray<'_>,
) -> Result<Request, String> {
    let [start, hi, lo] = *longs(env, options)? else {
        return Err("invalid group options".into());
    };
    let member = ConsumerMemberId::from_bytes(id(hi.cast_unsigned(), lo.cast_unsigned()));
    let mut config = GroupReaderConfig::new(member);
    config.start = match start {
        0 => GroupStart::Earliest,
        1 => GroupStart::Latest,
        _ => return Err("unknown group start".into()),
    };
    Ok(Request::Group(
        open,
        env.get_string(topic).map_err(text)?.into(),
        env.get_string(group).map_err(text)?.into(),
        Box::new(config),
    ))
}
