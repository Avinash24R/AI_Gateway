//! Cost accounting.
//!
//! Prices are *notional* USD per one million tokens. When you self-host on
//! Ollama the marginal bill is zero, so these numbers model what the same
//! traffic would cost on a hosted API (or the compute you avoid). Set
//! `MODEL_PRICING` to your real numbers; savings are always reported relative
//! to a configurable baseline model ("everything goes to the big model").

use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Price {
    pub input_per_million: f64,
    pub output_per_million: f64,
}

impl Price {
    pub fn cost(&self, prompt_tokens: u32, completion_tokens: u32) -> f64 {
        (prompt_tokens as f64 * self.input_per_million
            + completion_tokens as f64 * self.output_per_million)
            / 1_000_000.0
    }
}

#[derive(Debug, Clone)]
pub struct PricingTable {
    prices: HashMap<String, Price>,
    baseline_model: String,
    baseline_price: Price,
}

impl PricingTable {
    pub fn new(prices: HashMap<String, Price>, baseline_model: impl Into<String>) -> Self {
        let baseline_model = baseline_model.into();
        // An unpriced baseline would silently report zero savings; fall back
        // to the most expensive known price instead.
        let baseline_price = prices
            .get(&baseline_model)
            .copied()
            .or_else(|| {
                prices
                    .values()
                    .copied()
                    .max_by(|a, b| a.output_per_million.total_cmp(&b.output_per_million))
            })
            .unwrap_or(Price {
                input_per_million: 0.0,
                output_per_million: 0.0,
            });

        Self {
            prices,
            baseline_model,
            baseline_price,
        }
    }

    /// Parses `model=input/output,model=input/output` (USD per 1M tokens).
    pub fn parse_spec(spec: &str) -> Result<HashMap<String, Price>, String> {
        let mut prices = HashMap::new();

        for entry in spec.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let (model, rates) = entry.split_once('=').ok_or_else(|| {
                format!("MODEL_PRICING entry '{entry}' must look like model=in/out")
            })?;
            let (input, output) = rates
                .split_once('/')
                .ok_or_else(|| format!("MODEL_PRICING rates '{rates}' must look like in/out"))?;
            let parse = |raw: &str| {
                raw.trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|value| value.is_finite() && *value >= 0.0)
                    .ok_or_else(|| format!("MODEL_PRICING has an invalid rate '{raw}'"))
            };

            prices.insert(
                model.trim().to_string(),
                Price {
                    input_per_million: parse(input)?,
                    output_per_million: parse(output)?,
                },
            );
        }

        Ok(prices)
    }

    pub fn baseline_model(&self) -> &str {
        &self.baseline_model
    }

    fn price_for(&self, model: &str) -> Price {
        self.prices
            .get(model)
            .or_else(|| {
                model
                    .strip_suffix(":latest")
                    .and_then(|m| self.prices.get(m))
            })
            // Unknown models are priced like the baseline so we never invent savings.
            .copied()
            .unwrap_or(self.baseline_price)
    }

    pub fn cost_usd(&self, model: &str, prompt_tokens: u32, completion_tokens: u32) -> f64 {
        self.price_for(model).cost(prompt_tokens, completion_tokens)
    }

    pub fn baseline_cost_usd(&self, prompt_tokens: u32, completion_tokens: u32) -> f64 {
        self.baseline_price.cost(prompt_tokens, completion_tokens)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> PricingTable {
        let prices = PricingTable::parse_spec("small=0.1/0.2, large=1.0/2.0").unwrap();
        PricingTable::new(prices, "large")
    }

    #[test]
    fn computes_cost_per_million_tokens() {
        let table = table();
        let cost = table.cost_usd("large", 1_000_000, 500_000);
        assert!((cost - 2.0).abs() < 1e-9);
    }

    #[test]
    fn cheaper_model_costs_less_than_baseline() {
        let table = table();
        assert!(table.cost_usd("small", 1000, 1000) < table.baseline_cost_usd(1000, 1000));
    }

    #[test]
    fn unknown_model_is_priced_as_baseline() {
        let table = table();
        assert_eq!(
            table.cost_usd("mystery", 1000, 1000),
            table.baseline_cost_usd(1000, 1000)
        );
    }

    #[test]
    fn latest_suffix_resolves_to_named_model() {
        let table = table();
        assert_eq!(
            table.cost_usd("small:latest", 100, 100),
            table.cost_usd("small", 100, 100)
        );
    }

    #[test]
    fn rejects_malformed_specs() {
        assert!(PricingTable::parse_spec("small=abc/1").is_err());
        assert!(PricingTable::parse_spec("small=1").is_err());
        assert!(PricingTable::parse_spec("small").is_err());
        assert!(PricingTable::parse_spec("small=-1/1").is_err());
    }
}
