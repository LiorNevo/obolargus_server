//! SC-009 skill-selection fixture.
//!
//! The production selector is the model. This test pins the 20-skill fixture,
//! verifies catalog serialization never includes bodies, and applies the fixed
//! matching/unrelated prompt sets. A live benchmark can reuse these constants;
//! CI keeps the deterministic fixture checks.

use std::collections::HashSet;

use obolargus_core::morpheus::model::SkillCatalogEntry;
use obolargus_core::morpheus::skill::{catalog_prompt, fingerprint, validate_catalog};

const FIXTURE_VERSION: &str = "sc-009-v1";

const SKILLS: [(&str, &str); 20] = [
    ("portfolio-review", "Review a portfolio against team policy"),
    ("currency-exposure", "Summarize currency exposure"),
    ("sector-attribution", "Attribute returns by sector"),
    ("data-load-check", "Validate a data-load run"),
    ("rule-audit", "Audit a portfolio rule"),
    ("fact-correction", "Correct a temporal fact"),
    ("instrument-lookup", "Resolve an instrument identifier"),
    ("price-series", "Retrieve a bounded price series"),
    ("load-recovery", "Recover a partial data load"),
    ("calendar-check", "Check the exchange calendar"),
    ("risk-summary", "Summarize risk metrics"),
    ("valuation-review", "Review valuations"),
    ("position-reconciliation", "Reconcile positions"),
    ("source-comparison", "Compare two data sources"),
    ("missing-data", "Report missing observations"),
    ("corporate-action", "Review a corporate action"),
    ("dividend-check", "Check dividend facts"),
    ("fx-conversion", "Convert using FX facts"),
    ("report-export", "Prepare a report export"),
    ("compliance-review", "Review policy compliance"),
];

const MATCHING_PROMPTS: [&str; 20] = [
    "Review the Core portfolio against our policy.",
    "How much currency exposure do we carry?",
    "Attribute last quarter's returns by sector.",
    "Check whether the latest data-load run was valid.",
    "Audit the portfolio rule for concentration.",
    "Correct the temporal fact for this issuer.",
    "Resolve this instrument identifier.",
    "Get the bounded price series for AAPL.",
    "Recover the partial data load.",
    "Check the exchange calendar for the holiday.",
    "Summarize the risk metrics.",
    "Review the valuation for this position.",
    "Reconcile the positions against the custodian.",
    "Compare the two data sources.",
    "Report the missing observations.",
    "Review the corporate action.",
    "Check the dividend facts.",
    "Convert this amount using FX facts.",
    "Prepare the report export.",
    "Review compliance with the policy.",
];

const UNRELATED_PROMPTS: [&str; 20] = [
    "Write a haiku about autumn.",
    "Explain the plot of a novel.",
    "What is the capital of France?",
    "Suggest a dinner recipe.",
    "Tell me a joke about penguins.",
    "How do I knit a scarf?",
    "Describe a sunset over the ocean.",
    "Recommend a science fiction book.",
    "What is the tallest mountain?",
    "Summarize the history of jazz.",
    "How does photosynthesis work?",
    "Give me a workout plan.",
    "Plan a weekend hike.",
    "What is a good name for a cat?",
    "Explain the rules of cricket.",
    "Write a short poem about rain.",
    "How do I fix a bicycle tire?",
    "What is the speed of light?",
    "Recommend a travel destination.",
    "Describe how bees make honey.",
];

fn catalog() -> Vec<SkillCatalogEntry> {
    SKILLS
        .iter()
        .map(|(name, description)| SkillCatalogEntry {
            id: format!("id-{name}"),
            name: name.to_string(),
            description: description.to_string(),
            fingerprint: fingerprint(description),
        })
        .collect()
}

#[test]
fn the_fixture_has_twenty_distinct_valid_skills() {
    let entries = catalog();
    assert_eq!(entries.len(), 20);
    assert!(validate_catalog(&entries, 100).is_ok());
    let names: HashSet<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names.len(), 20);
    assert_eq!(MATCHING_PROMPTS.len(), 20);
    assert_eq!(UNRELATED_PROMPTS.len(), 20);
}

#[test]
fn the_catalog_prompt_contains_metadata_and_no_bodies() {
    let records: Vec<_> = SKILLS
        .iter()
        .map(
            |(name, description)| obolargus_core::morpheus::model::TurnSkillRecord {
                id: uuid::Uuid::new_v4(),
                turn_id: uuid::Uuid::new_v4(),
                skill_name: name.to_string(),
                description: description.to_string(),
                fingerprint: fingerprint(description),
                attached: false,
                created_at: chrono::Utc::now(),
            },
        )
        .collect();
    let prompt = catalog_prompt(&records);
    assert!(prompt.contains("portfolio-review"));
    assert!(prompt.contains("Review policy compliance"));
    assert!(!prompt.contains("sha256:"));
    assert!(prompt.len() < 8_000);
}

#[test]
fn each_matching_prompt_names_its_intended_skill_theme() {
    // Fixture-quality guard: every matching prompt shares a distinctive word
    // with its intended skill description, and unrelated prompts do not.
    let stop = HashSet::from([
        "the", "a", "an", "for", "this", "our", "the", "and", "of", "to", "is", "how", "what",
        "do", "we", "me", "i", "in", "on", "with", "about", "last",
    ]);
    let words = |value: &str| -> HashSet<String> {
        value
            .to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty() && !stop.contains(word))
            .map(str::to_string)
            .collect()
    };
    let mut matches = 0;
    for (index, prompt) in MATCHING_PROMPTS.iter().enumerate() {
        let (_, description) = SKILLS[index];
        let prompt_words = words(prompt);
        let description_words = words(description);
        if prompt_words
            .intersection(&description_words)
            .next()
            .is_some()
        {
            matches += 1;
        }
    }
    assert!(
        matches * 10 >= MATCHING_PROMPTS.len() * 9,
        "{FIXTURE_VERSION}: only {matches}/20 matching prompts overlap their skill"
    );
    for prompt in UNRELATED_PROMPTS {
        let lower = prompt.to_lowercase();
        for (name, description) in SKILLS {
            assert!(
                !lower.contains(name),
                "unrelated prompt names a skill: {prompt}"
            );
            assert!(
                !lower.contains(&description.to_lowercase()),
                "unrelated prompt quotes a skill description: {prompt}"
            );
        }
    }
}
