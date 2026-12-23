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
    fmt::{Debug, Formatter},
    sync::Arc,
};

use arrow::{array::*, datatypes::*};
use auron_memmgr::spill::{SpillCompressedReader, SpillCompressedWriter};
use datafusion::{
    common::{
        Result,
        cast::{as_decimal128_array, as_int64_array},
    },
    physical_expr::PhysicalExprRef,
};
use datafusion_ext_commons::{downcast_any, spark_decimal::decimal_fits_precision};

use crate::agg::{
    Agg,
    acc::{AccColumn, AccColumnRef, AccPrimColumn},
    agg::IdxSelection,
    count::{AccCountColumn, AggCount},
    sum::AggSum,
};

/// `avg` aggregate.
///
/// For decimal inputs Spark's `Average` keeps a `(sum, count)` buffer where `sum` is stored with
/// `Average.sumDataType = DecimalType.bounded(p + 10, s)` (`Average.scala:66-75`), **not** with the
/// final result type `bounded(p + 4, s + 4)`. The final value is
/// `DecimalDivideWithOverflowCheck` (`Decimal.scala:498-500`: divide with scale 39 and
/// `RoundingMode.DOWN`, then `toPrecision(result, HALF_UP)`).
///
/// The `(p, s)` used to derive the sum type is the *original* input type of the aggregate, which
/// is also what the native plan sees for Final/PartialMerge modes because Spark keeps
/// `Average.child` untouched (`AggUtils` only copies the mode).
pub struct AggAvg {
    child: PhysicalExprRef,
    /// final result type: `bounded(p + 4, s + 4)` for decimal
    data_type: DataType,
    /// sum buffer type: `bounded(p + 10, s)` for decimal, same as `data_type` otherwise
    sum_data_type: DataType,
    /// only used for non-decimal inputs; decimal sums are accumulated directly so that
    /// `(sum, count)` matches Spark's buffer layout
    agg_sum: Option<AggSum>,
    agg_count: AggCount,
    acc_array_data_types: Vec<DataType>,
}

impl AggAvg {
    pub fn try_new(
        child: PhysicalExprRef,
        data_type: DataType,
        sum_data_type: Option<DataType>,
    ) -> Result<Self> {
        let sum_data_type = sum_data_type.unwrap_or_else(|| data_type.clone());
        match &data_type {
            DataType::Decimal128(..) => Ok(Self {
                acc_array_data_types: vec![sum_data_type.clone(), DataType::Int64],
                child,
                data_type,
                sum_data_type,
                agg_sum: None,
                agg_count: AggCount::try_new(vec![], DataType::Int64)?,
            }),
            _ => {
                let agg_sum = AggSum::try_new(child.clone(), data_type.clone())?;
                let agg_count = AggCount::try_new(vec![child.clone()], DataType::Int64)?;
                Ok(Self {
                    acc_array_data_types: vec![data_type.clone(), DataType::Int64],
                    child,
                    data_type,
                    sum_data_type,
                    agg_sum: Some(agg_sum),
                    agg_count,
                })
            }
        }
    }

    fn decimal_types(&self) -> Option<(u8, i8, u8, i8)> {
        match (&self.sum_data_type, &self.data_type) {
            (
                DataType::Decimal128(sum_precision, sum_scale),
                DataType::Decimal128(precision, scale),
            ) => Some((*sum_precision, *sum_scale, *precision, *scale)),
            _ => None,
        }
    }
}

impl Debug for AggAvg {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Avg({:?})", self.child)
    }
}

impl Agg for AggAvg {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn exprs(&self) -> Vec<PhysicalExprRef> {
        vec![self.child.clone()]
    }

    fn with_new_exprs(&self, exprs: Vec<PhysicalExprRef>) -> Result<Arc<dyn Agg>> {
        Ok(Arc::new(Self::try_new(
            exprs[0].clone(),
            self.data_type.clone(),
            self.decimal_types().map(|_| self.sum_data_type.clone()),
        )?))
    }

    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        true
    }

    fn prepare_partial_args(&self, partial_inputs: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
        // cast arg1 to the sum buffer type: `(p + 10, s)` for decimals, the result type otherwise
        Ok(vec![datafusion_ext_commons::arrow::cast::cast(
            &partial_inputs[0],
            &self.sum_data_type,
        )?])
    }

    fn create_acc_column(&self, num_rows: usize) -> AccColumnRef {
        let sum: AccColumnRef = match &self.agg_sum {
            None => match self.sum_data_type {
                DataType::Decimal128(precision, scale) => Box::new(AccPrimColumn::<i128>::new(
                    num_rows,
                    DataType::Decimal128(precision, scale),
                )),
                _ => unreachable!("decimal average must have a decimal sum type"),
            },
            Some(agg_sum) => agg_sum.create_acc_column(num_rows),
        };
        Box::new(AccAvgColumn {
            sum,
            count: self.agg_count.create_acc_column(num_rows),
            is_decimal: self.agg_sum.is_none(),
        })
    }

    fn acc_array_data_types(&self) -> &[DataType] {
        &self.acc_array_data_types
    }

    fn partial_update(
        &self,
        accs: &mut AccColumnRef,
        acc_idx: IdxSelection<'_>,
        partial_args: &[ArrayRef],
        partial_arg_idx: IdxSelection<'_>,
    ) -> Result<()> {
        accs.ensure_size(acc_idx);
        let accs = downcast_any!(accs, mut AccAvgColumn)?;

        let Some((sum_precision, _, _, _)) = self.decimal_types() else {
            let agg_sum = self
                .agg_sum
                .as_ref()
                .expect("non-decimal average must have a sum aggregate");
            agg_sum.partial_update(&mut accs.sum, acc_idx, partial_args, partial_arg_idx)?;
            self.agg_count.partial_update(
                &mut accs.count,
                acc_idx,
                partial_args,
                partial_arg_idx,
            )?;
            return Ok(());
        };

        let partial_arg = as_decimal128_array(&partial_args[0])?;
        let count = downcast_any!(&mut accs.count, mut AccCountColumn)?;
        let sum = downcast_any!(&mut accs.sum, mut AccPrimColumn<i128>)?;
        crate::idx_for_zipped! {
            ((acc_idx, partial_arg_idx) in (acc_idx, partial_arg_idx)) => {
                if partial_arg.is_valid(partial_arg_idx) {
                    // A null sum with `count > 0` means the group already overflowed: keep it
                    // null instead of restarting the accumulation.
                    let overflowed = count.values[acc_idx] > 0 && sum.value(acc_idx).is_none();
                    if !overflowed {
                        add_decimal_sum(sum, acc_idx, partial_arg.value(partial_arg_idx), sum_precision);
                    }
                    // keep `count` in sync inside the same loop so the overflow state can be told
                    // apart from "no input yet" during this very batch
                    count.values[acc_idx] += 1;
                }
            }
        }
        Ok(())
    }

    fn partial_merge(
        &self,
        accs: &mut AccColumnRef,
        acc_idx: IdxSelection<'_>,
        merging_accs: &mut AccColumnRef,
        merging_acc_idx: IdxSelection<'_>,
    ) -> Result<()> {
        accs.ensure_size(acc_idx);
        let accs = downcast_any!(accs, mut AccAvgColumn)?;
        let merging_accs = downcast_any!(merging_accs, mut AccAvgColumn)?;

        let Some((sum_precision, _, _, _)) = self.decimal_types() else {
            let agg_sum = self
                .agg_sum
                .as_ref()
                .expect("non-decimal average must have a sum aggregate");
            agg_sum.partial_merge(
                &mut accs.sum,
                acc_idx,
                &mut merging_accs.sum,
                merging_acc_idx,
            )?;
            self.agg_count.partial_merge(
                &mut accs.count,
                acc_idx,
                &mut merging_accs.count,
                merging_acc_idx,
            )?;
            return Ok(());
        };

        let merging_sum = downcast_any!(&merging_accs.sum, AccPrimColumn<i128>)?;
        let merging_count = downcast_any!(&merging_accs.count, AccCountColumn)?;
        let sum = downcast_any!(&mut accs.sum, mut AccPrimColumn<i128>)?;
        let count = downcast_any!(&mut accs.count, mut AccCountColumn)?;
        crate::idx_for_zipped! {
            ((acc_idx, merging_acc_idx) in (acc_idx, merging_acc_idx)) => {
                let merging_values = merging_count.values[merging_acc_idx];
                if merging_values > 0 {
                    let overflowed = count.values[acc_idx] > 0 && sum.value(acc_idx).is_none();
                    if !overflowed {
                        match merging_sum.value(merging_acc_idx) {
                            // the incoming partial overflowed: sticky
                            None => sum.set_value(acc_idx, None),
                            Some(value) => {
                                add_decimal_sum(sum, acc_idx, value, sum_precision)
                            }
                        }
                    }
                }
                count.values[acc_idx] += merging_values;
            }
        }
        Ok(())
    }

    fn final_merge(&self, accs: &mut AccColumnRef, acc_idx: IdxSelection<'_>) -> Result<ArrayRef> {
        let accs = downcast_any!(accs, mut AccAvgColumn)?;
        let sums = accs.sum.freeze_to_arrays(acc_idx)?[0].clone();
        let counts = accs.count.freeze_to_arrays(acc_idx)?[0].clone();

        if let Some((_, sum_scale, precision, scale)) = self.decimal_types() {
            let sums = as_decimal128_array(&sums)?;
            let counts = as_int64_array(&counts)?;
            let mut avgs = Decimal128Builder::new();
            for i in 0..counts.len() {
                if counts.is_null(i) || counts.value(i) == 0 || sums.is_null(i) {
                    // `If(count == 0, null, ...)`; a null sum with `count > 0` is an overflow
                    // (`DecimalDivideWithOverflowCheck` returns null for a null dividend).
                    avgs.append_null();
                    continue;
                }
                avgs.append_option(
                    datafusion_ext_commons::spark_decimal::divide_decimal_half_up(
                        sums.value(i),
                        sum_scale,
                        counts.value(i) as i128,
                        0,
                        precision,
                        scale,
                    ),
                );
            }
            return Ok(Arc::new(
                avgs.finish().with_precision_and_scale(precision, scale)?,
            ));
        }

        let counts_zero_free: Int64Array = as_int64_array(&counts)?.unary_opt(|count| {
            let not_zero = !count.is_zero();
            not_zero.then_some(count)
        });
        Ok(arrow::compute::cast(
            &arrow::compute::kernels::numeric::div(
                &arrow::compute::cast(&sums, &DataType::Float64)?,
                &arrow::compute::cast(&counts_zero_free, &DataType::Float64)?,
            )?,
            &self.data_type,
        )?)
    }
}

/// Accumulate `value` into an `i128` decimal sum, marking the slot as overflowed (null) when
/// either the `i128` addition or the sum-type precision check fails.
fn add_decimal_sum(sum: &mut AccPrimColumn<i128>, idx: usize, value: i128, precision: u8) {
    let next = sum
        .value(idx)
        .map_or(Some(value), |acc| acc.checked_add(value));
    match next {
        Some(v) if decimal_fits_precision(v, precision) => sum.set_value(idx, Some(v)),
        _ => sum.set_value(idx, None),
    }
}

struct AccAvgColumn {
    sum: AccColumnRef,
    count: AccColumnRef,
    is_decimal: bool,
}

impl AccColumn for AccAvgColumn {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn resize(&mut self, len: usize) {
        self.sum.resize(len);
        self.count.resize(len);
    }

    fn shrink_to_fit(&mut self) {
        self.sum.shrink_to_fit();
        self.count.shrink_to_fit();
    }

    fn num_records(&self) -> usize {
        self.sum.num_records()
    }

    fn mem_used(&self) -> usize {
        self.sum.mem_used() + self.count.mem_used()
    }

    fn freeze_to_arrays(&mut self, idx: IdxSelection<'_>) -> Result<Vec<ArrayRef>> {
        let sum_array = self.sum.freeze_to_arrays(idx)?[0].clone();
        let count_array = self.count.freeze_to_arrays(idx)?[0].clone();
        if !self.is_decimal {
            return Ok(vec![sum_array, count_array]);
        }
        // Spark's average buffer starts from `Literal.default(sumDataType)` == 0, so a partition
        // without non-null inputs must publish a `0` sum (with `count == 0`) instead of a null.
        // A JVM consumer of the native partial output relies on that layout.
        let sums = as_decimal128_array(&sum_array)?;
        let counts = as_int64_array(&count_array)?;
        let (precision, scale) = match sums.data_type() {
            DataType::Decimal128(precision, scale) => (*precision, *scale),
            _ => unreachable!("decimal average sum must be a decimal"),
        };
        let mut normalized = Decimal128Builder::new();
        for i in 0..sums.len() {
            if counts.value(i) == 0 {
                normalized.append_value(0);
            } else {
                normalized.append_option((!sums.is_null(i)).then_some(sums.value(i)));
            }
        }
        Ok(vec![
            Arc::new(
                normalized
                    .finish()
                    .with_precision_and_scale(precision, scale)?,
            ),
            count_array,
        ])
    }

    fn unfreeze_from_arrays(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        self.sum.unfreeze_from_arrays(&arrays[0..1])?;
        self.count.unfreeze_from_arrays(&arrays[1..2])?;
        Ok(())
    }

    fn spill(&mut self, idx: IdxSelection<'_>, buf: &mut SpillCompressedWriter) -> Result<()> {
        self.sum.spill(idx, buf)?;
        self.count.spill(idx, buf)?;
        Ok(())
    }

    fn unspill(&mut self, num_rows: usize, r: &mut SpillCompressedReader) -> Result<()> {
        self.sum.unspill(num_rows, r)?;
        self.count.unspill(num_rows, r)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, sync::Arc};

    use arrow::{
        array::{Array, ArrayRef, Decimal128Array, Int64Array},
        datatypes::{DataType, Field, Schema},
    };
    use datafusion::physical_expr::expressions::Column;

    use crate::agg::{
        Agg, AggFunction,
        acc::AccColumn,
        agg::{IdxSelection, create_agg},
        avg::AggAvg,
    };

    fn decimal_array(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .expect("valid decimal precision and scale"),
        )
    }

    fn single_group_indices(len: usize) -> Vec<usize> {
        vec![0usize; len]
    }

    fn agg_avg(result_type: DataType, sum_type: DataType) -> Result<AggAvg, Box<dyn Error>> {
        Ok(AggAvg::try_new(
            Arc::new(Column::new("v", 0)),
            result_type,
            Some(sum_type),
        )?)
    }

    #[test]
    fn test_create_agg_derives_sum_type() -> Result<(), Box<dyn Error>> {
        // decimal(10, 2) avg: result (14, 6), sum type (20, 2)
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Decimal128(10, 2),
            true,
        )]));
        let agg = create_agg(
            AggFunction::Avg,
            &[Arc::new(Column::new("v", 0))],
            &input_schema,
            DataType::Decimal128(14, 6),
        )?;
        assert_eq!(
            agg.acc_array_data_types(),
            &[DataType::Decimal128(20, 2), DataType::Int64],
            "the avg buffer must use bounded(p + 10, s), not the result type"
        );
        assert_eq!(agg.data_type(), &DataType::Decimal128(14, 6));

        // decimal(38, 18) avg: sum type is bounded(48, 18) = (38, 18)
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Decimal128(38, 18),
            true,
        )]));
        let agg = create_agg(
            AggFunction::Avg,
            &[Arc::new(Column::new("v", 0))],
            &input_schema,
            DataType::Decimal128(38, 22),
        )?;
        assert_eq!(
            agg.acc_array_data_types(),
            &[DataType::Decimal128(38, 18), DataType::Int64]
        );

        // non-decimal avg keeps the old layout
        let input_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let agg = create_agg(
            AggFunction::Avg,
            &[Arc::new(Column::new("v", 0))],
            &input_schema,
            DataType::Float64,
        )?;
        assert_eq!(
            agg.acc_array_data_types(),
            &[DataType::Float64, DataType::Int64]
        );
        Ok(())
    }

    #[test]
    fn test_avg_buffer_uses_sum_type() -> Result<(), Box<dyn Error>> {
        let avg = agg_avg(DataType::Decimal128(14, 6), DataType::Decimal128(20, 2))?;
        // 10 rows of 99,999,999.99 sum up to 999,999,999.90, which does not fit into the result
        // type (14, 6) (only 8 integer digits) but does fit into the sum type (20, 2).
        let mut accs = avg.create_acc_column(0);
        let value = 9_999_999_999i128; // 99,999,999.99 at scale 2
        let values = decimal_array(vec![Some(value); 10], 10, 2);
        let acc_idx = single_group_indices(10);
        avg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 10),
        )?;
        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.data_type(), &DataType::Decimal128(14, 6));
        assert_eq!(
            result.value(0),
            99_999_999_990_000_i128,
            "avg(99,999,999.99) repeated 10 times must stay 99,999,999.99"
        );
        Ok(())
    }

    #[test]
    fn test_avg_division_rounding() -> Result<(), Box<dyn Error>> {
        // avg(decimal(10, 6)) of 1.000001 / 3 -> result type (14, 10) -> 0.3333336667
        let avg = agg_avg(DataType::Decimal128(14, 10), DataType::Decimal128(20, 6))?;
        let mut accs = avg.create_acc_column(0);
        let values = decimal_array(vec![Some(1_000_001), Some(0), Some(0)], 10, 6);
        let acc_idx = single_group_indices(3);
        avg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 3),
        )?;
        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.value(0), 3_333_336_667i128);

        // negative dividend truncates towards zero before the HALF_UP rescale
        let mut accs = avg.create_acc_column(0);
        let values = decimal_array(vec![Some(-1_000_001), Some(0), Some(0)], 10, 6);
        let acc_idx = single_group_indices(3);
        avg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 3),
        )?;
        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.value(0), -3_333_336_667i128);
        Ok(())
    }

    #[test]
    fn test_avg_all_null_inputs_is_null() -> Result<(), Box<dyn Error>> {
        let avg = agg_avg(DataType::Decimal128(14, 6), DataType::Decimal128(20, 2))?;
        let mut accs = avg.create_acc_column(0);
        let values = decimal_array(vec![None, None], 10, 2);
        let acc_idx = single_group_indices(2);
        avg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        // partial output must be (0, 0): Spark's buffer initializes the sum to zero
        let arrays = accs.freeze_to_arrays(IdxSelection::Single(0))?;
        let sums = arrays[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        let counts = arrays[1]
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64 array");
        assert_eq!(sums.value(0), 0);
        assert_eq!(counts.value(0), 0);

        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(result.is_null(0));
        Ok(())
    }

    #[test]
    fn test_avg_sum_overflow_is_sticky() -> Result<(), Box<dyn Error>> {
        // decimal(38, 0): 9.9e37 + 9.9e37 overflows both i128 and the sum precision
        let avg = agg_avg(DataType::Decimal128(38, 4), DataType::Decimal128(38, 0))?;
        let mut accs = avg.create_acc_column(0);
        let big = 99_000_000_000_000_000_000_000_000_000_000_000_000i128;
        let values = decimal_array(vec![Some(big), Some(big)], 38, 0);
        let acc_idx = single_group_indices(2);
        avg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        // a later, small value must not revive the overflowed sum
        let values = decimal_array(vec![Some(1)], 38, 0);
        avg.partial_update(
            &mut accs,
            IdxSelection::Single(0),
            &[values],
            IdxSelection::Single(0),
        )?;
        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(result.is_null(0));
        Ok(())
    }

    #[test]
    fn test_avg_partial_merge_with_empty_partition() -> Result<(), Box<dyn Error>> {
        let avg = agg_avg(DataType::Decimal128(14, 6), DataType::Decimal128(20, 2))?;

        // final accumulator with a single group
        let mut accs = avg.create_acc_column(1);

        // input partials: partition A has one row (sum 99,999,999.99, count 1),
        // partition B is empty (sum 0, count 0) as produced by `freeze_to_arrays`
        let merged_sums = decimal_array(vec![Some(9_999_999_999), Some(0)], 20, 2);
        let merged_counts = Arc::new(Int64Array::from(vec![1i64, 0])) as ArrayRef;
        let mut merging = avg.create_acc_column(0);
        merging.unfreeze_from_arrays(&[merged_sums, merged_counts])?;

        let acc_idx = vec![0usize, 0usize];
        avg.partial_merge(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &mut merging,
            IdxSelection::Range(0, 2),
        )?;

        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(
            result.value(0),
            99_999_999_990_000_i128,
            "an empty partial must not turn a valid average into null"
        );
        Ok(())
    }

    #[test]
    fn test_avg_merge_overflowed_partial_is_null() -> Result<(), Box<dyn Error>> {
        let avg = agg_avg(DataType::Decimal128(14, 6), DataType::Decimal128(20, 2))?;
        let mut accs = avg.create_acc_column(1);
        let values = decimal_array(vec![Some(1_000_000)], 10, 2);
        avg.partial_update(
            &mut accs,
            IdxSelection::Single(0),
            &[values],
            IdxSelection::Single(0),
        )?;

        // merged partial: count 3 but a null sum means overflow
        let merged_sums = decimal_array(vec![None], 20, 2);
        let merged_counts = Arc::new(Int64Array::from(vec![3i64])) as ArrayRef;
        let mut merging = avg.create_acc_column(0);
        merging.unfreeze_from_arrays(&[merged_sums, merged_counts])?;
        avg.partial_merge(
            &mut accs,
            IdxSelection::Single(0),
            &mut merging,
            IdxSelection::Single(0),
        )?;
        let result = avg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(result.is_null(0));
        Ok(())
    }
}
