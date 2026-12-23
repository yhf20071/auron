// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    any::Any,
    io::{Read, Write},
    sync::Arc,
};

use arrow::{array::*, datatypes::*};
use auron_memmgr::spill::{SpillCompressedReader, SpillCompressedWriter};
use bitvec::{bitvec, vec::BitVec};
use datafusion::common::{Result, cast::as_boolean_array};
use datafusion_ext_commons::spark_decimal::decimal_fits_precision;

use crate::agg::{
    acc::{AccColumn, AccColumnRef, AccPrimColumn},
    agg::IdxSelection,
};

/// Spark compatible decimal `Sum` accumulator.
///
/// Spark's aggregation buffer for decimal `Sum` is `(sum, isEmpty)` (`Sum.scala:76-100`):
/// - `isEmpty = true`: no non-null input has been seen; Spark keeps `0` in the sum slot.
/// - `isEmpty = false && sum = null`: an overflow happened and must stay null forever
///   (non-ANSI; ANSI is handled by the JVM fallback).
/// - `isEmpty = false && sum != null`: normal accumulated sum.
///
/// Both columns are required. A plain nullable value cannot distinguish "no input yet" from
/// "overflowed": `AccPrimColumn::update_value` re-initializes a null accumulator, so an
/// overflowed group would be revived by a later partial merge, and an empty partial could not be
/// told apart from an overflowed one (turning a `sum` over all-null inputs into `0`).
pub struct AccDecimalSumColumn {
    sum: AccPrimColumn<i128>,
    non_empty: BitVec,
    precision: u8,
    scale: i8,
}

impl AccDecimalSumColumn {
    pub fn new(num_records: usize, precision: u8, scale: i8) -> Self {
        Self {
            sum: AccPrimColumn::new(num_records, DataType::Decimal128(precision, scale)),
            non_empty: bitvec![0; num_records],
            precision,
            scale,
        }
    }

    /// Accumulate one (already rescaled) value, checking both `i128` overflow and the target
    /// precision; a failed check marks the whole group as overflowed.
    pub fn add_value(&mut self, idx: usize, value: i128) {
        if self.non_empty[idx] && self.sum.value(idx).is_none() {
            // already overflowed: sticky
            return;
        }
        let next = if self.non_empty[idx] {
            self.sum.value(idx).and_then(|acc| acc.checked_add(value))
        } else {
            Some(value)
        };
        match next {
            Some(v) if decimal_fits_precision(v, self.precision) => {
                self.sum.set_value(idx, Some(v));
            }
            _ => self.sum.set_value(idx, None),
        }
        self.non_empty.set(idx, true);
    }

    /// Merge one partial sum. `value == None` (`is_empty == false`) means the incoming partial
    /// overflowed, which is sticky.
    pub fn merge_value(&mut self, idx: usize, value: Option<i128>) {
        if self.non_empty[idx] && self.sum.value(idx).is_none() {
            // already overflowed: sticky
            return;
        }
        match value {
            None => {
                self.sum.set_value(idx, None);
                self.non_empty.set(idx, true);
            }
            Some(value) => self.add_value(idx, value),
        }
    }

    pub fn sum_value(&self, idx: usize) -> Option<i128> {
        self.sum.value(idx)
    }

    pub fn is_empty(&self, idx: usize) -> bool {
        !self.non_empty[idx]
    }

    /// Final value of the group: `null` for both "no input" and "overflowed".
    pub fn final_value(&self, idx: usize) -> Option<i128> {
        if self.non_empty[idx] {
            self.sum.value(idx)
        } else {
            None
        }
    }
}

impl AccColumn for AccDecimalSumColumn {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn resize(&mut self, len: usize) {
        self.sum.resize(len);
        self.non_empty.resize(len, false);
    }

    fn shrink_to_fit(&mut self) {
        self.sum.shrink_to_fit();
        self.non_empty.shrink_to_fit();
    }

    fn num_records(&self) -> usize {
        self.sum.num_records()
    }

    fn mem_used(&self) -> usize {
        self.sum.mem_used() + self.non_empty.capacity().div_ceil(8)
    }

    fn freeze_to_arrays(&mut self, idx: IdxSelection<'_>) -> Result<Vec<ArrayRef>> {
        let mut sums = Decimal128Builder::new();
        let mut empty = BooleanBuilder::new();
        crate::idx_for! {
            (i in idx) => {
                if self.non_empty[i] {
                    sums.append_option(self.sum.value(i));
                    empty.append_value(false);
                } else {
                    // Spark's buffer keeps `Literal.default(sumType)` == 0 for an empty group.
                    sums.append_value(0);
                    empty.append_value(true);
                }
            }
        }
        Ok(vec![
            Arc::new(
                sums.finish()
                    .with_precision_and_scale(self.precision, self.scale)?,
            ),
            Arc::new(empty.finish()),
        ])
    }

    fn unfreeze_from_arrays(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let empty = as_boolean_array(arrays.get(1).ok_or_else(|| {
            datafusion::common::DataFusionError::Execution(
                "decimal sum accumulator expects (sum, isEmpty) arrays".to_string(),
            )
        })?)?;
        self.sum.unfreeze_from_arrays(&arrays[0..1])?;
        self.non_empty.clear();
        for i in 0..empty.len() {
            self.non_empty.push(!empty.value(i));
        }
        Ok(())
    }

    fn spill(&mut self, idx: IdxSelection<'_>, w: &mut SpillCompressedWriter) -> Result<()> {
        self.sum.spill(idx, w)?;
        let mut bits: BitVec<u8> = BitVec::with_capacity(idx.len());
        crate::idx_for! {
            (i in idx) => {
                bits.push(self.non_empty[i]);
            }
        }
        let num_bytes = idx.len().div_ceil(8);
        w.write_all(&bits.as_raw_slice()[..num_bytes])?;
        Ok(())
    }

    fn unspill(&mut self, num_rows: usize, r: &mut SpillCompressedReader) -> Result<()> {
        self.sum.unspill(num_rows, r)?;
        let num_bytes = num_rows.div_ceil(8);
        let mut buf = vec![0u8; num_bytes];
        r.read_exact(&mut buf)?;
        self.non_empty.clear();
        for i in 0..num_rows {
            self.non_empty.push((buf[i / 8] >> (i % 8)) & 1 == 1);
        }
        Ok(())
    }
}

pub fn create_decimal_sum_acc_column(num_rows: usize, precision: u8, scale: i8) -> AccColumnRef {
    Box::new(AccDecimalSumColumn::new(num_rows, precision, scale))
}
