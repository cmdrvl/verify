use std::cmp::Ordering;

use serde_json::{Number, Value};

/// From this magnitude up, a fraction-form number may be a different integer that loading
/// rounded to it.
const FRACTION_LIMIT: f64 = 9_007_199_254_740_992.0;

/// What a refusal says when two numbers cannot be compared.
pub const WIDE_FRACTION: &str = "an integer is not compared with a fraction-form number of \
     magnitude 2^53 or more that it rounds to, as that number may already be rounded \
     (interim limit)";

/// The order of two numbers as received, never rounding an integer to `f64`. `-0.0` equals
/// `0.0`. This reads the numbers exactly as given, wide fraction-form numbers included.
pub(crate) fn received_number_order(left: &Number, right: &Number) -> Option<Ordering> {
    match (integer_value(left), integer_value(right)) {
        (Some(left), Some(right)) => Some(left.cmp(&right)),
        (Some(left), None) => integer_float_order(left, right.as_f64()?),
        (None, Some(right)) => integer_float_order(right, left.as_f64()?).map(Ordering::reverse),
        (None, None) => left.as_f64()?.partial_cmp(&right.as_f64()?),
    }
}

/// The order a rule may decide a verdict by: [`received_number_order`], except where
/// loading's rounding could have changed it. Rounding to the nearest `f64` never reverses an
/// order, so an integer that rounds to another `f64` than a fraction-form number is on the same
/// side of the number as written. Only an integer that rounds to a fraction-form number of
/// magnitude 2^53 or more has no order with it. Interim, until numbers are loaded exactly
/// (bd-1t5).
pub fn number_order(left: &Number, right: &Number) -> Option<Ordering> {
    let unsure = |integer: &Number, fraction: &Number| {
        integer_value(fraction).is_none()
            && fraction.as_f64().is_some_and(|float| {
                float.abs() >= FRACTION_LIMIT
                    // The cast rounds to nearest, as loading does.
                    && integer_value(integer).is_some_and(|integer| integer as f64 == float)
            })
    };
    if unsure(left, right) || unsure(right, left) {
        return None;
    }
    received_number_order(left, right)
}

fn integer_value(number: &Number) -> Option<i128> {
    number
        .as_i64()
        .map(i128::from)
        .or_else(|| number.as_u64().map(i128::from))
}

/// `integer` against a finite `float`: whole parts first, then the float's fraction.
fn integer_float_order(integer: i128, float: f64) -> Option<Ordering> {
    let whole = float.trunc();
    let fraction_order = 0.0_f64.partial_cmp(&(float - whole))?;
    // The cast saturates beyond i128, which no i64 or u64 reaches, so the order holds.
    Some(integer.cmp(&(whole as i128)).then(fraction_order))
}

/// Scalar categories admitted by the verify predicate protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ScalarCategory {
    Null,
    Boolean,
    Number,
    String,
    Array,
    Object,
}

impl ScalarCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Boolean => "boolean",
            Self::Number => "number",
            Self::String => "string",
            Self::Array => "array",
            Self::Object => "object",
        }
    }

    pub const fn is_protocol_scalar(self) -> bool {
        matches!(
            self,
            Self::Null | Self::Boolean | Self::Number | Self::String
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScalarComparisonError {
    pub left_type: ScalarCategory,
    pub right_type: ScalarCategory,
}

pub const fn value_category(value: &Value) -> ScalarCategory {
    match value {
        Value::Null => ScalarCategory::Null,
        Value::Bool(_) => ScalarCategory::Boolean,
        Value::Number(_) => ScalarCategory::Number,
        Value::String(_) => ScalarCategory::String,
        Value::Array(_) => ScalarCategory::Array,
        Value::Object(_) => ScalarCategory::Object,
    }
}

pub const fn value_type(value: &Value) -> &'static str {
    value_category(value).as_str()
}

/// Protocol equality. Null equals null, null differs from every other scalar,
/// and non-null values compare only within their scalar category.
pub fn values_equal(left: &Value, right: &Value) -> Result<bool, ScalarComparisonError> {
    match (left, right) {
        (Value::Number(left_number), Value::Number(right_number)) => {
            number_order(left_number, right_number)
                .map(Ordering::is_eq)
                .ok_or_else(|| comparison_error(left, right))
        }
        (Value::String(left), Value::String(right)) => Ok(left == right),
        (Value::Bool(left), Value::Bool(right)) => Ok(left == right),
        (Value::Null, Value::Null) => Ok(true),
        (Value::Null, _) | (_, Value::Null) => Ok(false),
        _ => Err(comparison_error(left, right)),
    }
}

/// Protocol ordering. Only non-null values in the same scalar category have an
/// ordering. Numbers order exactly as received ([`number_order`]), so `-0.0` and
/// `0.0` are equal here as they are in `values_equal`; a pair with no order is
/// incomparable.
pub fn compare_values(left: &Value, right: &Value) -> Result<Ordering, ScalarComparisonError> {
    match (left, right) {
        (Value::Number(left_number), Value::Number(right_number)) => {
            number_order(left_number, right_number).ok_or_else(|| comparison_error(left, right))
        }
        (Value::String(left), Value::String(right)) => Ok(left.cmp(right)),
        (Value::Bool(left), Value::Bool(right)) => Ok(left.cmp(right)),
        _ => Err(comparison_error(left, right)),
    }
}

/// V0 missingness: null, empty string, and whitespace-only string are blank.
pub fn is_blank(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(value) => value.is_empty() || value.chars().all(char::is_whitespace),
        _ => false,
    }
}

fn comparison_error(left: &Value, right: &Value) -> ScalarComparisonError {
    ScalarComparisonError {
        left_type: value_category(left),
        right_type: value_category(right),
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use serde_json::{Value, json};

    use super::{
        ScalarCategory, compare_values, is_blank, value_category, value_type, values_equal,
    };

    #[test]
    fn classifies_every_json_value_category() {
        for (value, expected) in [
            (Value::Null, ScalarCategory::Null),
            (json!(true), ScalarCategory::Boolean),
            (json!(1.5), ScalarCategory::Number),
            (json!("value"), ScalarCategory::String),
            (json!([]), ScalarCategory::Array),
            (json!({}), ScalarCategory::Object),
        ] {
            assert_eq!(value_category(&value), expected);
            assert_eq!(value_type(&value), expected.as_str());
        }
    }

    #[test]
    fn equality_truth_table_covers_every_category_pair() {
        let representatives = [
            Value::Null,
            json!(true),
            json!(1),
            json!("1"),
            json!([]),
            json!({}),
        ];

        for left in &representatives {
            for right in &representatives {
                let left_category = value_category(left);
                let right_category = value_category(right);
                let result = values_equal(left, right);
                let defined = (left_category == right_category
                    && left_category.is_protocol_scalar())
                    || left_category == ScalarCategory::Null
                    || right_category == ScalarCategory::Null;
                assert_eq!(
                    result.is_ok(),
                    defined,
                    "unexpected equality result for {left_category:?}/{right_category:?}"
                );
            }
        }

        assert!(values_equal(&Value::Null, &Value::Null).expect("null equality is defined"));
        assert!(!values_equal(&Value::Null, &json!(0)).expect("mixed null equality is defined"));
        assert!(values_equal(&json!(1), &json!(1.0)).expect("numeric equality is defined"));
    }

    #[test]
    fn ordering_truth_table_rejects_null_and_mixed_categories() {
        let representatives = [Value::Null, json!(false), json!(1), json!("1")];

        for left in &representatives {
            for right in &representatives {
                let left_category = value_category(left);
                let right_category = value_category(right);
                let defined = left_category == right_category
                    && matches!(
                        left_category,
                        ScalarCategory::Boolean | ScalarCategory::Number | ScalarCategory::String
                    );
                assert_eq!(
                    compare_values(left, right).is_ok(),
                    defined,
                    "unexpected ordering result for {left_category:?}/{right_category:?}"
                );
            }
        }

        assert_eq!(
            compare_values(&json!(1), &json!(2)).expect("numbers are ordered"),
            Ordering::Less
        );
    }

    #[test]
    fn signed_zeros_are_equal_and_ordered_as_equal() {
        let zeros = [json!(-0.0), json!(0.0), json!(0)];
        for left in &zeros {
            for right in &zeros {
                assert!(
                    values_equal(left, right).expect("numbers have equality"),
                    "{left} == {right}"
                );
                assert_eq!(
                    compare_values(left, right).expect("numbers are ordered"),
                    Ordering::Equal,
                    "{left} against {right}"
                );
            }
            // The smallest magnitudes still order around zero.
            for (other, expected) in [
                (json!(-5e-324), Ordering::Greater),
                (json!(5e-324), Ordering::Less),
            ] {
                assert_eq!(
                    compare_values(left, &other).expect("numbers are ordered"),
                    expected,
                    "{left} against {other}"
                );
                assert_eq!(
                    compare_values(&other, left).expect("numbers are ordered"),
                    expected.reverse(),
                    "{other} against {left}"
                );
            }
        }
    }

    #[test]
    fn blank_semantics_match_the_portable_contract() {
        assert!(is_blank(&Value::Null));
        assert!(is_blank(&json!("")));
        assert!(is_blank(&json!(" \t\n")));
        assert!(!is_blank(&json!(false)));
        assert!(!is_blank(&json!(0)));
        assert!(!is_blank(&json!("present")));
    }
}
