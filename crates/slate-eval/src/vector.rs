//! The vector distance/similarity math, shared by the `VECTORDISTANCE` scalar
//! function and the flat-vector-index top-k node.
//!
//! Both must agree on the *exact* arithmetic — the index is only ever consulted
//! when its query's metric matches the index's, and a flat top-k must return the
//! same rows the function would over a full scan. Keeping one definition here
//! (rather than one in the function and one in the executor) is what guarantees
//! they can't drift, the same single-definition discipline the comparison and
//! arithmetic rules follow.
//!
//! Following Cosmos's `VectorDistance` semantics, the returned value's *sense*
//! depends on the metric: **`cosine` and `dotproduct` are similarities** (higher
//! is closer → `ORDER BY … DESC`), while **`euclidean` is a distance** (lower is
//! closer → `ORDER BY … ASC`). [`VectorMetric::higher_is_closer`] reports which.

use bson::Bson;
use bson::raw::RawBsonRef;

use crate::eval::decimal_to_f64;

/// Read a vector element as `f64`: `Int32`, `Int64`, `Double`, or a
/// `Decimal128` by its f64 value (as every other number-reading function does).
/// `None` for anything else, which makes the whole vector unusable.
///
/// The scalar `VECTORDISTANCE` and the flat-index top-k both read vectors
/// through here (or [`raw_element_f64`]), so a query vector reads the same on a
/// full scan and on an index seek.
pub fn element_f64(b: &Bson) -> Option<f64> {
    match b {
        Bson::Int32(i) => Some(f64::from(*i)),
        Bson::Int64(i) => Some(*i as f64),
        Bson::Double(f) => Some(*f),
        Bson::Decimal128(d) => decimal_to_f64(d),
        _ => None,
    }
}

/// [`element_f64`] for a raw BSON element.
pub fn raw_element_f64(b: RawBsonRef<'_>) -> Option<f64> {
    match b {
        RawBsonRef::Int32(i) => Some(f64::from(i)),
        RawBsonRef::Int64(i) => Some(i as f64),
        RawBsonRef::Double(f) => Some(f),
        RawBsonRef::Decimal128(d) => decimal_to_f64(&d),
        _ => None,
    }
}

/// A BSON array read as a vector: every element through [`element_f64`], or
/// `None` if any element isn't a number.
pub fn vector_f64(arr: &[Bson]) -> Option<Vec<f64>> {
    arr.iter().map(element_f64).collect()
}

/// The distance/similarity function `VECTORDISTANCE` (and a flat vector index)
/// can be built for — Cosmos's three metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
    /// Cosine similarity — higher is closer.
    Cosine,
    /// Inner (dot) product — higher is closer.
    DotProduct,
    /// Euclidean (L2) distance — lower is closer.
    Euclidean,
}

impl VectorMetric {
    /// Parse the case-insensitive metric name accepted as `VECTORDISTANCE`'s
    /// optional third argument. `None` for an unknown name (the caller decides
    /// whether that is an error).
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "cosine" => Some(VectorMetric::Cosine),
            "dotproduct" => Some(VectorMetric::DotProduct),
            "euclidean" => Some(VectorMetric::Euclidean),
            _ => None,
        }
    }

    /// Whether a *larger* score means *nearer* — true for the similarity metrics
    /// (`cosine`/`dotproduct`), false for the `euclidean` distance. The flat
    /// top-k keeps the k largest scores when true and the k smallest when false,
    /// and the planner only seeks the index when the `ORDER BY` direction matches
    /// this sense (DESC for true, ASC for false).
    pub fn higher_is_closer(self) -> bool {
        match self {
            VectorMetric::Cosine | VectorMetric::DotProduct => true,
            VectorMetric::Euclidean => false,
        }
    }

    /// The metric's value between two equal-length, non-empty vectors (the caller
    /// guarantees the shapes match). The single definition both the scalar
    /// function and the index top-k call.
    pub fn measure(self, a: &[f64], b: &[f64]) -> f64 {
        match self {
            VectorMetric::DotProduct => dot(a, b),
            VectorMetric::Euclidean => a
                .iter()
                .zip(b)
                .map(|(x, y)| (x - y) * (x - y))
                .sum::<f64>()
                .sqrt(),
            VectorMetric::Cosine => {
                let denom = norm(a) * norm(b);
                // A zero-magnitude vector has no direction; define its cosine
                // similarity as 0 rather than NaN.
                if denom == 0.0 { 0.0 } else { dot(a, b) / denom }
            }
        }
    }

    /// [`measure`](Self::measure) over `f32` vectors — the stored flat-index
    /// layout — widening to `f64` so the arithmetic is bit-identical to the
    /// scalar function's (which always works in `f64`). Equal-length, non-empty
    /// vectors (the caller guarantees the shapes match).
    pub fn measure_f32(self, a: &[f32], b: &[f32]) -> f64 {
        let af: Vec<f64> = a.iter().map(|&x| x as f64).collect();
        let bf: Vec<f64> = b.iter().map(|&x| x as f64).collect();
        self.measure(&af, &bf)
    }
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn norm(a: &[f64]) -> f64 {
    dot(a, a).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotproduct_is_the_inner_product() {
        // [1,2,3]·[4,5,6] = 4 + 10 + 18 = 32
        let d = VectorMetric::DotProduct.measure(&[1.0, 2.0, 3.0], &[4.0, 5.0, 6.0]);
        assert!((d - 32.0).abs() < 1e-9, "got {d}");
    }

    #[test]
    fn euclidean_is_l2_distance() {
        let d = VectorMetric::Euclidean.measure(&[0.0, 0.0, 0.0], &[3.0, 4.0, 0.0]);
        assert!((d - 5.0).abs() < 1e-9, "got {d}");
    }

    #[test]
    fn cosine_identical_direction_is_one() {
        let d = VectorMetric::Cosine.measure(&[1.0, 0.0, 0.0], &[2.0, 0.0, 0.0]);
        assert!((d - 1.0).abs() < 1e-9, "got {d}");
    }

    #[test]
    fn cosine_zero_vector_is_zero_not_nan() {
        let d = VectorMetric::Cosine.measure(&[0.0, 0.0], &[1.0, 1.0]);
        assert_eq!(d, 0.0);
    }

    #[test]
    fn measure_f32_matches_f64() {
        // The f32 path must give the same number as widening by hand.
        let a32 = [1.0_f32, 2.0, 3.0];
        let b32 = [4.0_f32, 5.0, 6.0];
        let a64 = [1.0_f64, 2.0, 3.0];
        let b64 = [4.0_f64, 5.0, 6.0];
        for m in [
            VectorMetric::Cosine,
            VectorMetric::DotProduct,
            VectorMetric::Euclidean,
        ] {
            assert_eq!(m.measure_f32(&a32, &b32), m.measure(&a64, &b64));
        }
    }

    #[test]
    fn parse_is_case_insensitive() {
        assert_eq!(VectorMetric::parse("CoSiNe"), Some(VectorMetric::Cosine));
        assert_eq!(
            VectorMetric::parse("dotproduct"),
            Some(VectorMetric::DotProduct)
        );
        assert_eq!(
            VectorMetric::parse("EUCLIDEAN"),
            Some(VectorMetric::Euclidean)
        );
        assert_eq!(VectorMetric::parse("manhattan"), None);
    }

    #[test]
    fn higher_is_closer_matches_metric_sense() {
        assert!(VectorMetric::Cosine.higher_is_closer());
        assert!(VectorMetric::DotProduct.higher_is_closer());
        assert!(!VectorMetric::Euclidean.higher_is_closer());
    }

    #[test]
    fn elements_read_every_number_type_including_decimal() {
        use bson::Bson;
        use bson::raw::RawBsonRef;
        let dec = |s: &str| s.parse::<bson::Decimal128>().unwrap();
        assert_eq!(element_f64(&Bson::Int32(-3)), Some(-3.0));
        assert_eq!(
            element_f64(&Bson::Int64(1 << 40)),
            Some((1_i64 << 40) as f64)
        );
        assert_eq!(element_f64(&Bson::Double(0.5)), Some(0.5));
        assert_eq!(element_f64(&Bson::Decimal128(dec("-2.25"))), Some(-2.25));
        assert_eq!(
            element_f64(&Bson::Decimal128(dec("-Infinity"))),
            Some(f64::NEG_INFINITY)
        );
        assert!(element_f64(&Bson::Decimal128(dec("NaN"))).is_some_and(f64::is_nan));
        assert_eq!(element_f64(&Bson::String("1".into())), None);
        assert_eq!(element_f64(&Bson::Null), None);

        assert_eq!(raw_element_f64(RawBsonRef::Int32(-3)), Some(-3.0));
        assert_eq!(raw_element_f64(RawBsonRef::Int64(7)), Some(7.0));
        assert_eq!(raw_element_f64(RawBsonRef::Double(0.5)), Some(0.5));
        assert_eq!(
            raw_element_f64(RawBsonRef::Decimal128(dec("1E+2"))),
            Some(100.0)
        );
        assert_eq!(raw_element_f64(RawBsonRef::String("1")), None);

        assert_eq!(
            vector_f64(&[
                Bson::Int32(1),
                Bson::Decimal128(dec("2")),
                Bson::Double(3.0)
            ]),
            Some(vec![1.0, 2.0, 3.0])
        );
        assert_eq!(vector_f64(&[Bson::Int32(1), Bson::Boolean(true)]), None);
    }
}
