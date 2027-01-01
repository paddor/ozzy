//! Validate control operations against current fences, in operation order.

use super::{
    AssignmentKey, AssignmentState, CanonicalPartition, CanonicalState, IdentityClaim,
    IdentityIndex, Mutation, PartitionAddress, PartitionIncarnation, StateError, TransitionPlan,
    TrimFloors, progress_key, require_id, require_progress_owner,
};
use ahash::AHashMap as HashMap;
use ozzy_journal::operation::{
    Assign, Barrier, CreatePartition, DedupWatermark, OpenProducer, OperationBody, PartitionPolicy,
    ProducerResultFloor, Progress, ProgressOwner, RetireProducer, Trim,
};
use ozzy_proto::Offset;

impl CanonicalState {
    /// Validate one decoded operation and freeze its deterministic mutation.
    ///
    /// Every replica validates against the same ordered prefix. Consumer
    /// progress may cover records accepted before it: it commits only after
    /// them. The leader separately admits only cursors over confirmed records.
    pub fn prepare(
        &self,
        op_number: u64,
        body: &OperationBody<'_>,
        identities: &impl IdentityIndex,
    ) -> Result<TransitionPlan, StateError> {
        self.require_next_operation(op_number)?;
        let (mutation, claims) = match body {
            OperationBody::CreatePartition(value) => self.prepare_create(value)?,
            OperationBody::OpenProducer(value) => {
                self.prepare_open(*value, op_number, identities)?
            }
            OperationBody::Append(value) => (self.prepare_append(value)?, Vec::new()),
            OperationBody::ResolvedAppend(value) => {
                return self.prepare_resolved_append(op_number, value);
            }
            OperationBody::Progress(value) => self.prepare_progress(*value)?,
            OperationBody::Assign(value) => self.prepare_assign(*value, op_number, identities)?,
            OperationBody::Trim(value) => self.prepare_trim(*value, op_number, identities)?,
            OperationBody::PartitionPolicy(value) => {
                self.prepare_policy(*value, op_number, identities)?
            }
            OperationBody::Barrier(value) => self.prepare_barrier(*value, op_number, identities)?,
            OperationBody::ProducerResultFloor(value) => {
                self.prepare_producer_result_floor(*value, op_number, identities)?
            }
            OperationBody::DedupWatermark(value) => self.prepare_dedup_watermark(*value)?,
            OperationBody::RetireProducer(value) => self.prepare_retire_producer(*value)?,
            OperationBody::Schedule(value) => self.prepare_schedule(op_number, value)?,
            OperationBody::Release(value) => self.prepare_release(value)?,
            OperationBody::Carry(value) => self.prepare_carry(op_number, value)?,
            OperationBody::GroupPlan(value) => {
                self.prepare_group_plan(value, op_number, identities)?
            }
            OperationBody::GroupDelete(value) => {
                self.prepare_group_delete(*value, op_number, identities)?
            }
        };
        Ok(TransitionPlan {
            expected_revision: self.revision,
            op_number,
            mutation,
            claims,
        })
    }

    fn prepare_create(
        &self,
        value: &CreatePartition<'_>,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        require_id("partition", value.partition.as_bytes())?;
        if value.stream.is_empty() || value.topic.is_empty() {
            return Err(StateError::MalformedBody(
                "partition names must not be empty",
            ));
        }
        if value.owner_epoch.get() == 0 {
            return Err(StateError::ZeroValue("owner epoch"));
        }
        if self.partitions.contains_key(&value.partition) {
            return Err(StateError::PartitionExists);
        }
        if self.partitions.len() >= self.limits.max_partitions {
            return Err(StateError::LimitExceeded("partitions"));
        }
        let address = PartitionAddress {
            stream: value.stream.to_owned(),
            topic: value.topic.to_owned(),
            partition_id: value.partition_id,
        };
        if self.addresses.contains_key(&address) {
            return Err(StateError::PartitionAddressExists);
        }
        if value.delay_max_millis.is_some() && value.dedup_window_millis.is_some() {
            return Err(StateError::DelayWithDeduplication);
        }
        Ok((
            Mutation::Create {
                partition: value.partition,
                state: CanonicalPartition {
                    address,
                    owner_epoch: value.owner_epoch,
                    producers: HashMap::new(),
                    next_offset: Offset::ZERO,
                    retained_from: Offset::ZERO,
                    policy_revision: value.policy_revision.map_or(1, std::num::NonZeroU64::get),
                    retention: value.retention,
                    dedup_window_millis: value.dedup_window_millis,
                    dedup_time: 0,
                    retired_epoch: 0,
                    delay: value.delay_max_millis.map(super::DelayState::new),
                },
            },
            Vec::new(),
        ))
    }

    fn prepare_dedup_watermark(
        &self,
        value: DedupWatermark,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        if value.owner_epoch != partition.owner_epoch {
            return Err(StateError::OwnerEpochMismatch);
        }
        if value.logical_time <= partition.dedup_time {
            return Err(StateError::DedupTimeNotAdvanced);
        }
        Ok((
            Mutation::DedupTime {
                partition: value.partition,
                time: value.logical_time,
            },
            Vec::new(),
        ))
    }

    /// Open a session or raise its epoch. `expected_epoch` is `None` exactly
    /// when the producer has no session here. An epoch above `retired_epoch` is
    /// the leader's choice, which this does not check.
    fn prepare_open(
        &self,
        value: OpenProducer,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        require_id("producer", value.producer_id.as_bytes())?;
        let producer = partition.producer(value.producer_id);
        if producer.is_none() && self.producer_count >= self.limits.max_producers {
            return Err(StateError::LimitExceeded("producers"));
        }
        let current_epoch = producer.map(|producer| producer.producer_epoch);
        if value.expected_epoch != current_epoch {
            return Err(StateError::ProducerEpochMismatch);
        }
        if value.new_epoch.get() == 0 || current_epoch.is_some_and(|epoch| value.new_epoch <= epoch)
        {
            return Err(StateError::ProducerEpochNotAdvanced);
        }
        let claims = self.operation_claim(value.operation_id, op_number, identities)?;
        Ok((
            Mutation::OpenProducer {
                partition: value.partition,
                producer: value.producer_id,
                new_epoch: value.new_epoch,
                transition: super::ProducerTransition {
                    operation_id: value.operation_id,
                    expected_epoch: value.expected_epoch,
                },
            },
            claims,
        ))
    }

    /// Progress claims no control identity. A retry either finds its cursor
    /// already covered or fails the expected-progress and assignment fences.
    fn prepare_progress(
        &self,
        value: Progress,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        let key = progress_key(value.owner, value.partition);
        require_progress_owner(value.owner)?;
        match (value.owner, value.assignment) {
            (ProgressOwner::Subscription(_), None) => {}
            (ProgressOwner::ConsumerGroup(group), Some(fence)) => {
                require_id("consumer member", fence.member.as_bytes())?;
                let assignment = self
                    .assignments
                    .get(&AssignmentKey(group, value.partition))
                    .ok_or(StateError::MissingAssignment)?;
                if fence.epoch != assignment.epoch {
                    return Err(StateError::AssignmentEpochMismatch);
                }
                if assignment.member != Some(fence.member) {
                    return Err(StateError::AssignmentMemberMismatch);
                }
            }
            (ProgressOwner::Subscription(_), Some(_)) => {
                return Err(StateError::MalformedBody(
                    "subscription progress cannot carry an assignment epoch",
                ));
            }
            (ProgressOwner::ConsumerGroup(_), None) => {
                return Err(StateError::MalformedBody(
                    "consumer-group progress requires a member and assignment epoch",
                ));
            }
        }
        let current = self.progress.get(&key).copied();
        if current != value.expected_progress {
            return Err(StateError::ProgressMismatch);
        }
        if current.is_some_and(|offset| value.new_progress <= offset) {
            return Err(StateError::ProgressNotAdvanced);
        }
        if value.new_progress > partition.next_offset {
            return Err(StateError::ProgressBeyondRecords);
        }
        if current.is_none() && self.progress.len() >= self.limits.max_progress {
            return Err(StateError::LimitExceeded("progress owners"));
        }
        Ok((
            Mutation::Progress {
                key,
                value: value.new_progress,
            },
            Vec::new(),
        ))
    }

    fn prepare_assign(
        &self,
        value: Assign,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        require_id("consumer group", value.consumer_group_id.as_bytes())?;
        if let Some(member) = value.new_member {
            require_id("consumer member", member.as_bytes())?;
        }
        let key = AssignmentKey(value.consumer_group_id, value.partition);
        let current = self
            .assignments
            .get(&key)
            .copied()
            .unwrap_or(AssignmentState {
                epoch: 0,
                plan_revision: 0,
                resume_cursor: Offset::ZERO,
                member: None,
            });
        if value.expected_assignment_epoch != current.epoch {
            return Err(StateError::AssignmentEpochMismatch);
        }
        if value.expected_assignment_epoch.checked_add(1) != Some(value.new_assignment_epoch) {
            return Err(StateError::AssignmentEpochNotAdvanced);
        }
        if value.reset && value.new_member.is_some() {
            return Err(StateError::MalformedBody("a group reset names a member"));
        }
        // The plan that left a source without an owner can reset it more than
        // once; the next owner's plan is newer.
        let repeats = value.reset && current.member.is_none();
        if value.plan_revision < current.plan_revision
            || value.plan_revision == current.plan_revision && !repeats
        {
            return Err(StateError::AssignmentPlanNotAdvanced);
        }
        self.check_resume_cursor(&value, partition)?;
        if !self.assignments.contains_key(&key)
            && self.assignments.len() >= self.limits.max_assignments
        {
            return Err(StateError::LimitExceeded("assignments"));
        }
        let claims = self.operation_claim(value.operation_id, op_number, identities)?;
        Ok((
            Mutation::Assign {
                key,
                value: AssignmentState {
                    epoch: value.new_assignment_epoch,
                    plan_revision: value.plan_revision,
                    resume_cursor: value.resume_cursor,
                    member: value.new_member,
                },
            },
            claims,
        ))
    }

    /// A group's resume cursor must equal its committed progress. That of a
    /// reset or of a new progress owner lies inside the partition's retained
    /// records.
    fn check_resume_cursor(
        &self,
        value: &Assign,
        partition: &CanonicalPartition,
    ) -> Result<(), StateError> {
        let progress = progress_key(
            ProgressOwner::ConsumerGroup(value.consumer_group_id),
            value.partition,
        );
        let prior = self.progress.get(&progress);
        if let Some(prior) = prior.filter(|_| !value.reset) {
            if value.resume_cursor != *prior {
                return Err(StateError::AssignmentProgressMismatch);
            }
            return Ok(());
        }
        if value.resume_cursor < partition.retained_from
            || value.resume_cursor > partition.next_offset
        {
            return Err(StateError::InvalidAssignmentCursor);
        }
        if prior.is_none() && self.progress.len() >= self.limits.max_progress {
            return Err(StateError::LimitExceeded("progress owners"));
        }
        Ok(())
    }

    fn prepare_trim(
        &self,
        value: Trim,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        if value.expected_floor != partition.retained_from
            || value.expected_operation_floor != self.operation_floor
        {
            return Err(StateError::TrimFloorMismatch);
        }
        // Either floor may stay; one must advance. An operation floor never
        // passes the trim itself, so no claim it makes is forgotten at once.
        let records = value.new_floor > value.expected_floor;
        let operations = value.new_operation_floor > value.expected_operation_floor;
        if value.new_floor < value.expected_floor
            || value.new_floor > partition.next_offset
            || value.new_operation_floor < value.expected_operation_floor
            || value.new_operation_floor > op_number
            || !(records || operations)
        {
            return Err(StateError::InvalidTrimFloor);
        }
        if records
            && partition
                .producer_result_offset_floor()
                .is_none_or(|retry_floor| value.new_floor > retry_floor)
        {
            return Err(StateError::TrimBeyondProducerResults);
        }
        let claims = self.operation_claim(value.operation_id, op_number, identities)?;
        Ok((
            Mutation::Trim(TrimFloors {
                partition: value.partition,
                retained_from: value.new_floor,
                operation_floor: value.new_operation_floor,
            }),
            claims,
        ))
    }

    fn prepare_policy(
        &self,
        value: PartitionPolicy,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        if value.expected_revision != partition.policy_revision {
            return Err(StateError::PolicyRevisionMismatch);
        }
        if value.new_revision <= value.expected_revision {
            return Err(StateError::PolicyRevisionNotAdvanced);
        }
        let claims = self.operation_claim(value.operation_id, op_number, identities)?;
        Ok((
            Mutation::Policy {
                partition: value.partition,
                revision: value.new_revision,
                retention: value.retention,
            },
            claims,
        ))
    }

    fn prepare_producer_result_floor(
        &self,
        value: ProducerResultFloor,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let partition = self.require_partition(value.partition)?;
        let producer = partition
            .producer(value.producer_id)
            .ok_or(StateError::ProducerMismatch)?;
        if value.producer_epoch != producer.producer_epoch {
            return Err(StateError::ProducerEpochMismatch);
        }
        if value.expected_floor != producer.producer_result_floor {
            return Err(StateError::ProducerResultFloorMismatch);
        }
        if value.new_floor <= value.expected_floor
            || value.new_floor > producer.next_producer_sequence
        {
            return Err(StateError::InvalidProducerResultFloor);
        }
        let claims = self.operation_claim(value.operation_id, op_number, identities)?;
        Ok((
            Mutation::ProducerResultFloor {
                partition: value.partition,
                producer: value.producer_id,
                floor: value.new_floor,
            },
            claims,
        ))
    }

    /// Retirement needs the exact session the primary saw idle. An open or
    /// append ordered before it changes the epoch or the next sequence.
    fn prepare_retire_producer(
        &self,
        value: RetireProducer,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        let producer = self
            .require_partition(value.partition)?
            .producer(value.producer_id)
            .ok_or(StateError::ProducerMismatch)?;
        if value.producer_epoch != producer.producer_epoch {
            return Err(StateError::ProducerEpochMismatch);
        }
        if value.next_sequence != producer.next_producer_sequence {
            return Err(StateError::ProducerSequenceMismatch);
        }
        Ok((
            Mutation::RetireProducer {
                partition: value.partition,
                producer: value.producer_id,
            },
            Vec::new(),
        ))
    }

    fn prepare_barrier(
        &self,
        value: Barrier,
        op_number: u64,
        identities: &impl IdentityIndex,
    ) -> Result<(Mutation, Vec<IdentityClaim>), StateError> {
        Ok((
            Mutation::Barrier,
            self.operation_claim(value.operation_id, op_number, identities)?,
        ))
    }

    pub(super) fn require_partition(
        &self,
        partition: PartitionIncarnation,
    ) -> Result<&CanonicalPartition, StateError> {
        self.partitions
            .get(&partition)
            .ok_or(StateError::UnknownPartition)
    }
}
