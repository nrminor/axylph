//! Independent pinned sylph CLI oracle shared by integration tests.
//!
//! `default.json` is a lossless YAML-to-JSON conversion of the sylph fork's pinned
//! `default.yaml` (SHA-256 8af09a9fbabe124676d25ae9d00a24e0e59bde756b28d16ab506b37617fef966).
//! The reference database is copied byte-for-byte. Neither oracle was regenerated.

#![cfg(test)]

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
pub struct Fixture {
    pub(super) revision: String,
    pub(super) c: usize,
    pub(super) k: usize,
    pub(super) no_dedup: bool,
    pub(super) reads: Vec<String>,
    pub(super) prefixes: Vec<Prefix>,
}

#[derive(Deserialize)]
pub struct Prefix {
    pub(super) end: usize,
    pub(super) rows: Vec<BTreeMap<String, String>>,
}

#[track_caller]
pub fn pinned_field<'a>(row: &'a BTreeMap<String, String>, field: &str) -> &'a str {
    row.get(field)
        .ok_or(field)
        .expect("pinned CLI row must contain the requested column")
}

#[track_caller]
pub fn wire_field<'a>(object: &'a Value, field: &str) -> &'a Value {
    object
        .get(field)
        .ok_or(field)
        .expect("wire JSON must contain the requested field")
}

#[track_caller]
fn wire_number(object: &Value, field: &str) -> f64 {
    number(wire_field(object, field))
}

#[track_caller]
fn number(value: &Value) -> f64 {
    let number = value
        .as_f64()
        .expect("wire scientific value must be a JSON number");
    assert!(number.is_finite(), "wire scientific value must be finite");
    number
}

#[track_caller]
pub fn assert_wire_profile(profile: &Value, expected: &Prefix) {
    assert_eq!(wire_field(profile, "sample_name"), "synthetic-sample");
    assert_eq!(
        wire_field(profile, "options"),
        &json!({
            "minimum_ani_percent": 95.0, "min_contain": 7, "min_number_kmers": 10.0,
            "confidence_intervals": true, "mode": "relative_abundance", "read_identity_percent": null
        })
    );
    let rows = wire_field(profile, "rows")
        .as_array()
        .expect("profile rows must be an array");
    assert_eq!(rows.len(), expected.rows.len());
    for expected in &expected.rows {
        let genome = pinned_field(expected, "Genome_file");
        let contig = pinned_field(expected, "Contig_name");
        let row = rows
            .iter()
            .find(|row| {
                row.get("genome_name").and_then(Value::as_str) == Some(genome)
                    && row.get("contig_name").and_then(Value::as_str) == Some(contig)
            })
            .expect("wire profile must contain every independently pinned row");
        // The independent CLI oracle pins precision, not every unrounded digit.
        for (name, actual, exponent) in [
            (
                "Adjusted_ANI",
                wire_number(row, "adjusted_ani_fraction").min(1.0) * 100.0,
                -2,
            ),
            (
                "Naive_ANI",
                wire_number(row, "naive_ani_fraction") * 100.0,
                -2,
            ),
            ("Eff_cov", wire_number(row, "effective_coverage"), -3),
            ("Mean_cov_geq1", wire_number(row, "mean_coverage"), -3),
            (
                "Taxonomic_abundance",
                wire_number(row, "taxonomic_abundance_percent"),
                -4,
            ),
        ] {
            let pinned: f64 = pinned_field(expected, name)
                .parse()
                .expect("the pinned profile value must be numeric");
            let tolerance = 0.5_f64.mul_add(10_f64.powi(exponent), 1e-12);
            assert!(
                (actual - pinned).abs() <= tolerance,
                "{name}: actual {actual}, pinned {pinned}"
            );
        }
        assert_eq!(
            wire_number(row, "median_coverage"),
            pinned_field(expected, "Median_cov")
                .parse::<f64>()
                .expect("the pinned median coverage must be numeric")
        );
        let (contained, sampled) = pinned_field(expected, "Containment_ind")
            .split_once('/')
            .expect("the pinned containment must be a contained/sampled pair");
        assert_eq!(
            wire_field(row, "containment"),
            &json!({"contained": contained, "sampled": sampled})
        );
        assert_eq!(
            wire_field(row, "kmers_reassigned"),
            pinned_field(expected, "kmers_reassigned")
        );
        let adjustment = wire_field(row, "adjustment");
        assert_eq!(wire_field(adjustment, "kind"), "lambda");
        assert_eq!(
            format!("{:.3}", wire_number(adjustment, "value")),
            pinned_field(expected, "Eff_lambda")
        );
        let sequence_estimate = wire_field(row, "sequence_estimate");
        assert_eq!(wire_field(sequence_estimate, "kind"), "percent");
        assert_eq!(
            format!("{:.4}", wire_number(sequence_estimate, "value")),
            pinned_field(expected, "Sequence_abundance")
        );
        for (field, name, scale) in [
            ("ani_interval_fraction", "ANI_5-95_percentile", 100.0),
            ("lambda_interval", "Lambda_5-95_percentile", 1.0),
        ] {
            let interval = wire_field(row, field)
                .as_array()
                .expect("prefix-23 oracle has confidence intervals");
            let [low, high]: &[Value; 2] = interval
                .as_slice()
                .try_into()
                .expect("the wire confidence interval must have two bounds");
            assert_eq!(
                format!("{:.2}-{:.2}", number(low) * scale, number(high) * scale),
                pinned_field(expected, name)
            );
        }
    }
}
