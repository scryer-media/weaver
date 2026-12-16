// SPDX-License-Identifier: GPL-3.0-or-later

//! The finished jobs the queue keeps in memory, newest first, with each
//! job's place by id beside them. Rows are shared: a change copies
//! pointers, never a row, and a lookup by id is one map read.

use std::collections::HashMap;
use std::sync::Arc;

use crate::jobs::JobId;
use crate::jobs::handle::JobInfo;

/// The finished jobs, newest first, and where each id sits among them.
#[derive(Clone, Default)]
pub struct HistoryList {
    rows: Arc<[Arc<JobInfo>]>,
    // Each id's first place in `rows`.
    at: Arc<HashMap<JobId, usize>>,
}

impl HistoryList {
    /// The list of `rows`, in their order.
    pub fn of(rows: Vec<JobInfo>) -> Self {
        Self::from_shared(rows.into_iter().map(Arc::new).collect())
    }

    fn from_shared(rows: Vec<Arc<JobInfo>>) -> Self {
        let mut at = HashMap::with_capacity(rows.len());
        for (place, row) in rows.iter().enumerate() {
            at.entry(row.job_id).or_insert(place);
        }
        Self {
            rows: rows.into(),
            at: Arc::new(at),
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The rows, newest first.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &JobInfo> + ExactSizeIterator {
        self.rows.iter().map(|row| &**row)
    }

    /// The row of `id`, if it is in the list.
    pub fn get(&self, id: JobId) -> Option<&JobInfo> {
        self.place(id).map(|place| &*self.rows[place])
    }

    /// Where `id` sits, counted from the newest.
    pub fn place(&self, id: JobId) -> Option<usize> {
        self.at.get(&id).copied()
    }

    pub fn contains(&self, id: JobId) -> bool {
        self.at.contains_key(&id)
    }

    /// The list with `id`'s row changed by `edit`; none when `id` is not in
    /// it. Only that row is copied; the places are shared.
    pub fn edited(&self, id: JobId, edit: impl FnOnce(&mut JobInfo)) -> Option<Self> {
        let place = self.place(id)?;
        let mut row = JobInfo::clone(&self.rows[place]);
        edit(&mut row);
        let mut rows = self.rows.to_vec();
        rows[place] = Arc::new(row);
        Some(Self {
            rows: rows.into(),
            at: Arc::clone(&self.at),
        })
    }

    /// The list without the rows whose id `gone` names.
    pub fn without(&self, gone: impl Fn(JobId) -> bool) -> Self {
        Self::from_shared(
            self.rows
                .iter()
                .filter(|row| !gone(row.job_id))
                .cloned()
                .collect(),
        )
    }

    /// The list with `job` first, any older row of its id taken out, and
    /// at most `cap` rows.
    pub fn with_newest(&self, job: JobInfo, cap: usize) -> Self {
        let id = job.job_id;
        Self::from_shared(
            std::iter::once(Arc::new(job))
                .chain(self.rows.iter().filter(|row| row.job_id != id).cloned())
                .take(cap)
                .collect(),
        )
    }
}
