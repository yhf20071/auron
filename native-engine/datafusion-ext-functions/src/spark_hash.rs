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

use std::sync::Arc;

use arrow::array::*;
use datafusion::{
    common::{Result, ScalarValue},
    physical_plan::ColumnarValue,
};
use datafusion_ext_commons::spark_hash::create_murmur3_hashes;

/// implements org.apache.spark.sql.catalyst.expressions.Murmur3Hash
pub fn spark_murmur3_hash(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    spark_hash(args, |len, is_scalar, arrays| {
        // use identical seed as spark hash partition
        let spark_murmur3_default_seed = 42i32;
        let hash_buffer = create_murmur3_hashes(len, arrays, spark_murmur3_default_seed);
        if is_scalar {
            ColumnarValue::Scalar(ScalarValue::from(hash_buffer[0]))
        } else {
            ColumnarValue::Array(Arc::new(Int32Array::from(hash_buffer)))
        }
    })
}

pub fn spark_hash(
    args: &[ColumnarValue],
    hash_impl: impl Fn(usize, bool, &[ArrayRef]) -> ColumnarValue,
) -> Result<ColumnarValue> {
    let is_scalar = args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    // The output length is defined by the array arguments; scalars are
    // broadcast to that length. Counting a scalar as one row would make
    // `(empty array, literal)` produce `len == 1`, which `hash_array`
    // rejects with its length assertion.
    let len = args
        .iter()
        .filter_map(|arg| match arg {
            ColumnarValue::Array(array) => Some(array.len()),
            ColumnarValue::Scalar(_) => None,
        })
        .max()
        .unwrap_or(1);

    let arrays = args
        .iter()
        .map(|arg| {
            Ok(match arg {
                ColumnarValue::Array(array) => array.clone(),
                ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(len)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(hash_impl(len, is_scalar, &arrays))
}

#[cfg(test)]
mod test {
    use std::{error::Error, sync::Arc};

    use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray};
    use datafusion::{common::ScalarValue, logical_expr::ColumnarValue};

    use super::*;

    #[test]
    fn test_hash_empty_array_with_scalar() -> Result<(), Box<dyn Error>> {
        // Broadcasting a scalar must not turn a zero-row batch into one row:
        // the empty array would otherwise trip the length assertion in
        // `hash_array`.
        let args = || {
            vec![
                ColumnarValue::Array(Arc::new(Int32Array::from(Vec::<i32>::new()))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            ]
        };
        assert_eq!(spark_murmur3_hash(&args())?.into_array(0)?.len(), 0);
        Ok(())
    }

    #[test]
    fn test_murmur3_hash_int64() -> Result<(), Box<dyn Error>> {
        let result = spark_murmur3_hash(&vec![ColumnarValue::Array(Arc::new(Int64Array::from(
            vec![Some(1), Some(0), Some(-1), Some(i64::MAX), Some(i64::MIN)],
        )))])?
        .into_array(5)?;

        let expected = Int32Array::from(vec![
            Some(-1712319331),
            Some(-1670924195),
            Some(-939490007),
            Some(-1604625029),
            Some(-853646085),
        ]);
        let expected: ArrayRef = Arc::new(expected);

        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_murmur3_hash_string() -> Result<(), Box<dyn Error>> {
        let result = spark_murmur3_hash(&vec![ColumnarValue::Array(Arc::new(
            StringArray::from_iter_values(["hello", "bar", "", "😁", "天地"]),
        ))])?
        .into_array(5)?;

        let expected = Int32Array::from(vec![
            Some(-1008564952),
            Some(-1808790533),
            Some(142593372),
            Some(885025535),
            Some(-1899966402),
        ]);
        let expected: ArrayRef = Arc::new(expected);

        assert_eq!(&result, &expected);
        Ok(())
    }
}
