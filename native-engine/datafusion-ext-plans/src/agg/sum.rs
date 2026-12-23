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
use datafusion::{
    common::{Result, cast::as_decimal128_array},
    physical_expr::PhysicalExprRef,
};
use datafusion_ext_commons::{df_unimplemented_err, downcast_any};

use crate::{
    agg::{
        Agg,
        acc::{AccColumnRef, AccPrimColumn, create_acc_generic_column},
        agg::IdxSelection,
        decimal_sum::{AccDecimalSumColumn, create_decimal_sum_acc_column},
    },
    idx_for_zipped,
};

pub struct AggSum {
    child: PhysicalExprRef,
    data_type: DataType,
    acc_array_data_types: Vec<DataType>,
}

impl AggSum {
    pub fn try_new(child: PhysicalExprRef, data_type: DataType) -> Result<Self> {
        // Spark's decimal `Sum` buffer is `(sum, isEmpty)`; see `AccDecimalSumColumn`.
        let acc_array_data_types = match &data_type {
            DataType::Decimal128(..) => vec![data_type.clone(), DataType::Boolean],
            _ => vec![data_type.clone()],
        };
        Ok(Self {
            child,
            data_type,
            acc_array_data_types,
        })
    }

    fn decimal_type(&self) -> Option<(u8, i8)> {
        match self.data_type {
            DataType::Decimal128(precision, scale) => Some((precision, scale)),
            _ => None,
        }
    }
}

impl Debug for AggSum {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Sum({:?})", self.child)
    }
}

impl Agg for AggSum {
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
        )?))
    }

    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        true
    }

    fn prepare_partial_args(&self, partial_inputs: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
        // cast arg1 to target data type
        Ok(vec![datafusion_ext_commons::arrow::cast::cast(
            &partial_inputs[0],
            &self.data_type,
        )?])
    }

    fn create_acc_column(&self, num_rows: usize) -> AccColumnRef {
        match self.decimal_type() {
            Some((precision, scale)) => create_decimal_sum_acc_column(num_rows, precision, scale),
            None => create_acc_generic_column(self.data_type.clone(), num_rows),
        }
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
        let partial_arg = &partial_args[0];
        accs.ensure_size(acc_idx);

        if self.decimal_type().is_some() {
            let partial_arg = as_decimal128_array(partial_arg)?;
            let accs = downcast_any!(accs, mut AccDecimalSumColumn)?;
            idx_for_zipped! {
                ((acc_idx, partial_arg_idx) in (acc_idx, partial_arg_idx)) => {
                    if partial_arg.is_valid(partial_arg_idx) {
                        accs.add_value(acc_idx, partial_arg.value(partial_arg_idx));
                    }
                }
            }
            return Ok(());
        }

        downcast_primitive_array! {
            partial_arg => {
                let accs = downcast_any!(accs, mut AccPrimColumn<_>)?;
                idx_for_zipped! {
                    ((acc_idx, partial_arg_idx) in (acc_idx, partial_arg_idx)) => {
                        if partial_arg.is_valid(partial_arg_idx) {
                            let partial_value = partial_arg.value(partial_arg_idx);
                            accs.update_value(acc_idx, partial_value, |v| v + partial_value);
                        }
                    }
                }
            }
            other => df_unimplemented_err!("unsupported data type in sum(): {other}")?,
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

        if self.decimal_type().is_some() {
            let accs = downcast_any!(accs, mut AccDecimalSumColumn)?;
            let merging_accs = downcast_any!(merging_accs, mut AccDecimalSumColumn)?;
            idx_for_zipped! {
                ((acc_idx, merging_acc_idx) in (acc_idx, merging_acc_idx)) => {
                    // A null sum with `isEmpty == false` means the partial overflowed; merging an
                    // overflowed partial must keep the result null.
                    if !merging_accs.is_empty(merging_acc_idx) {
                        accs.merge_value(acc_idx, merging_accs.sum_value(merging_acc_idx));
                    }
                }
            }
            return Ok(());
        }

        macro_rules! handle_primitive {
            ($ty:ty) => {{
                type TNative = <$ty as ArrowPrimitiveType>::Native;
                let accs = downcast_any!(accs, mut AccPrimColumn<TNative>)?;
                let merging_accs = downcast_any!(merging_accs, mut AccPrimColumn<_>)?;
                idx_for_zipped! {
                    ((acc_idx, merging_acc_idx) in (acc_idx, merging_acc_idx)) => {
                        if let Some(merging_value) = merging_accs.value(merging_acc_idx) {
                            accs.update_value(acc_idx, merging_value, |v| v + merging_value);
                        }
                    }
                }
            }};
        }
        downcast_primitive! {
            (&self.data_type) => (handle_primitive),
            other => df_unimplemented_err!("unsupported data type in sum(): {other}")?,
        }
        Ok(())
    }

    fn final_merge(&self, accs: &mut AccColumnRef, acc_idx: IdxSelection<'_>) -> Result<ArrayRef> {
        if let Some((precision, scale)) = self.decimal_type() {
            let accs = downcast_any!(accs, AccDecimalSumColumn)?;
            let mut values = Decimal128Builder::new();
            crate::idx_for! {
                (i in acc_idx) => {
                    // both "no input" and "overflowed" produce null (`CheckOverflowInSum`)
                    values.append_option(accs.final_value(i));
                }
            }
            return Ok(Arc::new(
                values.finish().with_precision_and_scale(precision, scale)?,
            ));
        }
        Ok(accs.freeze_to_arrays(acc_idx)?[0].clone())
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, sync::Arc};

    use arrow::{
        array::{Array, ArrayRef, BooleanArray, Decimal128Array, Int64Array},
        datatypes::DataType,
    };
    use auron_memmgr::spill::Spill;
    use datafusion::physical_expr::expressions::Column;

    use crate::agg::{Agg, acc::AccColumn, agg::IdxSelection, sum::AggSum};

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

    #[test]
    fn test_sum_precision_overflow_beyond_i128() -> Result<(), Box<dyn Error>> {
        // SPARK-28067: 14 rows of 1e19 at decimal(38, 18) sum up to 1.4e38, which is larger than
        // 10^38 but still smaller than i128::MAX. A plain checked_add would silently accept it.
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(38, 18))?;
        assert_eq!(
            agg.acc_array_data_types(),
            &[DataType::Decimal128(38, 18), DataType::Boolean]
        );
        // The value 1e19 at scale 18 has unscaled value 1e37.
        let one_e19 = i128::pow(10, 37);
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![Some(one_e19); 14], 38, 18);
        let acc_idx = single_group_indices(14);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 14),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.len(), 1);
        assert!(result.is_null(0), "1.4e38 must be a precision overflow");

        // A sum within 10^38 is valid.
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![Some(one_e19); 9], 38, 18);
        let acc_idx = single_group_indices(9);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 9),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.value(0), 9 * one_e19);
        Ok(())
    }

    #[test]
    fn test_sum_i128_overflow() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(38, 0))?;
        let mut accs = agg.create_acc_column(0);
        // 9.9e37 + 9.9e37 exceeds i128::MAX
        let values = decimal_array(
            vec![Some(99_000000000000000000000000000000000000i128); 2],
            38,
            0,
        );
        let acc_idx = single_group_indices(2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(result.is_null(0));
        Ok(())
    }

    #[test]
    fn test_sum_all_null_inputs_is_null() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(10, 2))?;
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![None, None], 10, 2);
        let acc_idx = single_group_indices(2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        // partial output is (0, isEmpty = true), like Spark's on-heap buffer
        let arrays = accs.freeze_to_arrays(IdxSelection::Single(0))?;
        assert_eq!(arrays.len(), 2);
        let sums = arrays[0]
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        let empty = arrays[1]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("expected Boolean array");
        assert_eq!(sums.value(0), 0);
        assert!(empty.value(0));

        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(result.is_null(0), "sum over all-null inputs must be null");
        Ok(())
    }

    #[test]
    fn test_sum_merge_overflowed_partial_stays_null() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(10, 2))?;
        // destination accumulator already holds a valid value
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![Some(100)], 10, 2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Single(0),
            &[values],
            IdxSelection::Single(0),
        )?;

        // merging partial: overflowed => sum null with isEmpty = false
        let mut merging = agg.create_acc_column(0);
        let partial_sums = decimal_array(vec![None], 20, 2);
        let partial_empty = Arc::new(BooleanArray::from(vec![false])) as ArrayRef;
        merging.unfreeze_from_arrays(&[partial_sums, partial_empty])?;
        agg.partial_merge(
            &mut accs,
            IdxSelection::Single(0),
            &mut merging,
            IdxSelection::Single(0),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(
            result.is_null(0),
            "merging an overflowed partial must keep the sum null"
        );
        Ok(())
    }

    #[test]
    fn test_sum_merge_empty_partial_does_not_overflow() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(10, 2))?;
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![Some(100)], 10, 2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Single(0),
            &[values],
            IdxSelection::Single(0),
        )?;

        // merging partial with no values: (0, isEmpty = true)
        let mut merging = agg.create_acc_column(0);
        let partial_sums = decimal_array(vec![Some(0)], 20, 2);
        let partial_empty = Arc::new(BooleanArray::from(vec![true])) as ArrayRef;
        merging.unfreeze_from_arrays(&[partial_sums, partial_empty])?;
        agg.partial_merge(
            &mut accs,
            IdxSelection::Single(0),
            &mut merging,
            IdxSelection::Single(0),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert_eq!(result.value(0), 100);
        Ok(())
    }

    #[test]
    fn test_sum_not_revived_by_later_input() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(10, 0))?;
        let mut accs = agg.create_acc_column(0);
        // fill the accumulator beyond its precision in a single batch, then add one more value
        let values = decimal_array(vec![Some(60_000_000_000i128), Some(60_000_000_000)], 10, 0);
        let acc_idx = single_group_indices(2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        let more = decimal_array(vec![Some(-60_000_000_000)], 10, 0);
        agg.partial_update(
            &mut accs,
            IdxSelection::Single(0),
            &[more],
            IdxSelection::Single(0),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(
            result.is_null(0),
            "an overflowed group must never be revived by later input"
        );
        Ok(())
    }

    #[test]
    fn test_sum_spill_preserves_overflow_state() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Decimal128(10, 0))?;
        let mut accs = agg.create_acc_column(0);
        let values = decimal_array(vec![Some(60_000_000_000i128); 2], 10, 0);
        let acc_idx = single_group_indices(2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;

        let mut spilled: Vec<u8> = Vec::new();
        {
            let mut writer = spilled.get_compressed_writer();
            accs.spill(IdxSelection::Single(0), &mut writer)?;
            writer.finish()?;
        }

        let mut restored = agg.create_acc_column(0);
        {
            let mut reader = spilled.get_compressed_reader();
            restored.unspill(1, &mut reader)?;
        }

        // overflow must survive the spill: the restored sum stays null and is not revived
        let more = decimal_array(vec![Some(-1)], 10, 0);
        agg.partial_update(
            &mut restored,
            IdxSelection::Single(0),
            &[more],
            IdxSelection::Single(0),
        )?;
        let result = agg.final_merge(&mut restored, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("expected Decimal128 array");
        assert!(
            result.is_null(0),
            "spilled overflow state must be preserved"
        );
        Ok(())
    }

    #[test]
    fn test_sum_non_decimal_is_unaffected() -> Result<(), Box<dyn Error>> {
        let agg = AggSum::try_new(Arc::new(Column::new("v", 0)), DataType::Int64)?;
        assert_eq!(agg.acc_array_data_types(), &[DataType::Int64]);
        let mut accs = agg.create_acc_column(0);
        let values = Arc::new(Int64Array::from(vec![Some(1i64), Some(2)])) as ArrayRef;
        let acc_idx = single_group_indices(2);
        agg.partial_update(
            &mut accs,
            IdxSelection::Indices(&acc_idx),
            &[values],
            IdxSelection::Range(0, 2),
        )?;
        let result = agg.final_merge(&mut accs, IdxSelection::Single(0))?;
        let result = result
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64 array");
        assert_eq!(result.value(0), 3);
        Ok(())
    }
}
