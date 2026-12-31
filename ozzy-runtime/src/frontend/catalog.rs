//! Checked topic metadata served by the broker dispatcher. Partitions join
//! and leave one page at a time. A topic is served while all of its
//! partitions are present. One that gets more is served with those it had
//! until all the new ones are present too.

use std::collections::{BTreeMap, BTreeSet};

use ozzy_proto::{GroupId, PartitionIncarnation, TopicId, directory};

/// One topic and the partitions present so far.
#[derive(Debug)]
struct Topic {
    /// What every page of the topic repeats: a page without partitions.
    header: directory::TopicPage,
    /// Present partitions by number.
    partitions: BTreeMap<u32, directory::TopicPartition>,
    /// Partitions present from number 0 on without a gap.
    present: u32,
    /// The partition counts that pages of the topic named. It is served with
    /// the largest one that is present.
    totals: BTreeSet<u32>,
    /// Largest metadata of a page that holds one of the partitions.
    single: usize,
}

impl Topic {
    /// How many partitions the topic is served with, if it is.
    fn served(&self) -> Option<u32> {
        self.totals.range(..=self.present).next_back().copied()
    }

    /// Add `partition` of a topic that has `total` of them.
    fn insert(&mut self, partition: directory::TopicPartition, total: u32) {
        self.partitions.insert(partition.number, partition);
        self.totals.insert(total);
        while self.partitions.contains_key(&self.present) {
            self.present += 1;
        }
    }

    /// Take partition `number` out. A topic that loses one goes, so it is not
    /// served with fewer either.
    fn remove(&mut self, number: u32) -> Option<directory::TopicPartition> {
        self.present = self.present.min(number);
        self.totals = self.totals.last().copied().into_iter().collect();
        self.partitions.remove(&number)
    }

    /// Whether `page` repeats this topic's header, whatever its total.
    fn repeated_by(&self, page: &directory::TopicPage) -> bool {
        let header = &self.header;
        header.id == page.id
            && header.partitioner_seed == page.partitioner_seed
            && header.coordinators == page.coordinators
            && header.policy == page.policy
            && header.max_delay_millis == page.max_delay_millis
            && header.brokers == page.brokers
    }
}

/// Topic catalog of one broker, within fixed topic and partition bounds.
#[derive(Debug)]
pub struct TopicCatalog {
    topics: BTreeMap<String, Topic>,
    ids: BTreeSet<TopicId>,
    /// Topic and number of every present partition.
    groups: BTreeMap<GroupId, (String, u32)>,
    incarnations: BTreeSet<PartitionIncarnation>,
    max_topics: usize,
    max_partitions: usize,
    /// Partitions one served page holds at most.
    page_partitions: usize,
    /// Whether the broker still brings back topics it recorded.
    loading: super::Loading,
}

/// A malformed catalog, unknown request, or reply too small for one partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CatalogError {
    /// The checked identity and deployment produced an inconsistent catalog.
    #[error("invalid topic catalog")]
    Invalid,
    /// The requested topic or numeric partition does not exist.
    #[error("unknown topic or partition")]
    Unknown,
    /// One partition and its broker endpoints exceed the reply limit.
    #[error("topic metadata reply limit too small")]
    Size,
    /// The topic or partition bound is reached.
    #[error("topic catalog is full")]
    Full,
}

impl TopicCatalog {
    /// A catalog without topics that holds at most `max_topics` topics and
    /// `max_partitions` partitions.
    pub fn empty(max_topics: usize, max_partitions: usize) -> Result<Self, CatalogError> {
        if max_topics == 0 || max_partitions == 0 {
            return Err(CatalogError::Invalid);
        }
        Ok(Self {
            topics: BTreeMap::new(),
            ids: BTreeSet::new(),
            groups: BTreeMap::new(),
            incarnations: BTreeSet::new(),
            max_topics,
            max_partitions,
            page_partitions: directory::Limits::default().partitions,
            loading: super::Loading::default(),
        })
    }

    /// Take a missing topic as late, not absent, while `loading` is
    /// pending.
    #[must_use]
    pub fn with_loading(mut self, loading: super::Loading) -> Self {
        self.loading = loading;
        self
    }

    /// Whether a topic this catalog does not hold may only be late: the
    /// broker still brings back topics it recorded.
    pub fn loading(&self) -> bool {
        self.loading.pending()
    }

    /// Serve at most `partitions` per page, within the directory limit.
    #[must_use]
    pub fn with_page_partitions(mut self, partitions: usize) -> Self {
        self.page_partitions = partitions.clamp(1, directory::Limits::default().partitions);
        self
    }

    /// Build from bounded pages that cover each topic without gaps. This
    /// repeats immutable topic headers but never stores shard-local
    /// placement in SDK metadata.
    pub fn new(
        pages: impl IntoIterator<Item = directory::TopicPage>,
        max_topics: usize,
        max_partitions: usize,
    ) -> Result<Self, CatalogError> {
        let mut catalog = Self::empty(max_topics, max_partitions)?;
        for page in pages {
            catalog.insert(&page).map_err(|_| CatalogError::Invalid)?;
        }
        if catalog.topics.is_empty()
            || catalog
                .topics
                .values()
                .any(|topic| topic.served().is_none())
        {
            return Err(CatalogError::Invalid);
        }
        Ok(catalog)
    }

    /// How many partitions the topic of partition `group` is served with.
    pub(super) fn partitions(&self, group: GroupId) -> Option<u32> {
        self.topics.get(self.topic(group)?)?.served()
    }

    /// Add the partitions of `page` to its topic, which the page starts if
    /// the catalog does not hold it. A refused page changes nothing. Returns
    /// whether the topic was served with fewer partitions until now.
    pub fn insert(&mut self, page: &directory::TopicPage) -> Result<bool, CatalogError> {
        if !page.valid(directory::Limits::default())
            || !usize::try_from(page.total).is_ok_and(|total| total <= self.max_partitions)
        {
            return Err(CatalogError::Invalid);
        }
        let topic = self.topics.get(&page.name);
        match topic {
            Some(topic) if !topic.repeated_by(page) => return Err(CatalogError::Invalid),
            None if self.ids.contains(&page.id) => return Err(CatalogError::Invalid),
            None if self.topics.len() == self.max_topics => return Err(CatalogError::Full),
            Some(_) | None => {}
        }
        if page.partitions.iter().any(|partition| {
            self.groups.contains_key(&partition.group)
                || self.incarnations.contains(&partition.incarnation)
                || topic.is_some_and(|topic| topic.partitions.contains_key(&partition.number))
        }) {
            return Err(CatalogError::Invalid);
        }
        if self.groups.len() + page.partitions.len() > self.max_partitions {
            return Err(CatalogError::Full);
        }
        let mut probe = page.clone();
        probe.partitions.truncate(1);
        let mut single = 0;
        for partition in &page.partitions {
            probe.partitions[0].clone_from(partition);
            probe.first = partition.number;
            single = single.max(probe.metadata_bytes().map_err(|_| CatalogError::Invalid)?);
        }
        let topic = self.topics.entry(page.name.clone()).or_insert_with(|| {
            probe.first = 0;
            probe.partitions.clear();
            Topic {
                header: probe,
                partitions: BTreeMap::new(),
                present: 0,
                totals: BTreeSet::new(),
                single: 0,
            }
        });
        let before = topic.served();
        topic.single = topic.single.max(single);
        self.ids.insert(page.id);
        for partition in &page.partitions {
            self.groups
                .insert(partition.group, (page.name.clone(), partition.number));
            self.incarnations.insert(partition.incarnation);
            topic.insert(partition.clone(), page.total);
        }
        Ok(before.is_some() && topic.served() != before)
    }

    /// Take the partition of `group` out. Its topic is not served until the
    /// partition returns, and is forgotten with its last partition.
    pub fn remove(&mut self, group: GroupId) -> bool {
        let Some((name, number)) = self.groups.remove(&group) else {
            return false;
        };
        let Some(topic) = self.topics.get_mut(&name) else {
            return false;
        };
        if let Some(partition) = topic.remove(number) {
            self.incarnations.remove(&partition.incarnation);
        }
        if topic.partitions.is_empty() {
            self.ids.remove(&topic.header.id);
            self.topics.remove(&name);
        }
        true
    }

    /// The topic of the partition `group`.
    pub fn topic(&self, group: GroupId) -> Option<&str> {
        self.groups.get(&group).map(|(name, _)| name.as_str())
    }

    /// Largest reply metadata needed for a single partition on any topic.
    pub fn largest_single_bytes(&self) -> usize {
        let topics = self.topics.values();
        topics.map(|topic| topic.single).max().unwrap_or(0)
    }

    /// Select a contiguous subpage that fits both negotiated frame and queue.
    pub fn page(
        &self,
        request: &directory::TopicRequest,
        max_metadata: usize,
    ) -> Result<directory::TopicPage, CatalogError> {
        let topic = self.topics.get(&request.name);
        let (topic, total) = topic
            .and_then(|topic| Some((topic, topic.served()?)))
            .filter(|(_, total)| request.first < *total)
            .ok_or(CatalogError::Unknown)?;
        if request.maximum == 0 {
            return Err(CatalogError::Invalid);
        }
        let maximum = usize::from(request.maximum).min(self.page_partitions);
        let mut page = topic.header.clone();
        (page.total, page.first) = (total, request.first);
        page.partitions = topic
            .partitions
            .range(request.first..total)
            .take(maximum)
            .map(|(_, partition)| partition.clone())
            .collect();
        while page.metadata_bytes().map_err(|_| CatalogError::Invalid)? > max_metadata {
            if page.partitions.len() == 1 {
                return Err(CatalogError::Size);
            }
            page.partitions.pop();
        }
        Ok(page)
    }
}

#[cfg(test)]
mod tests;
