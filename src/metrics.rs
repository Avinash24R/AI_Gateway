//! Dependency-free Prometheus metrics (text exposition format 0.0.4).
//!
//! Labels come only from fixed, small sets (route templates, status classes,
//! cache layers, error codes). Request ids, client ids and prompts are never
//! used as labels, so cardinality cannot grow with traffic.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

const BOUNDS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
];

pub struct Histogram {
    buckets: [AtomicU64; BOUNDS.len()],
    count: AtomicU64,
    sum_micros: AtomicU64,
}

impl Histogram {
    const fn new() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; BOUNDS.len()],
            count: AtomicU64::new(0),
            sum_micros: AtomicU64::new(0),
        }
    }

    pub fn observe(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        for (i, bound) in BOUNDS.iter().enumerate() {
            if seconds <= *bound {
                self.buckets[i].fetch_add(1, Relaxed);
            }
        }
        self.count.fetch_add(1, Relaxed);
        self.sum_micros
            .fetch_add(elapsed.as_micros() as u64, Relaxed);
    }

    #[allow(dead_code)]
    pub fn count(&self) -> u64 {
        self.count.load(Relaxed)
    }

    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        for (i, bound) in BOUNDS.iter().enumerate() {
            let _ = writeln!(
                out,
                "{name}_bucket{{le=\"{bound}\"}} {}",
                self.buckets[i].load(Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "{name}_bucket{{le=\"+Inf\"}} {}",
            self.count.load(Relaxed)
        );
        let _ = writeln!(
            out,
            "{name}_sum {}",
            self.sum_micros.load(Relaxed) as f64 / 1e6
        );
        let _ = writeln!(out, "{name}_count {}", self.count.load(Relaxed));
    }
}

pub struct Metrics {
    pub http_in_flight: AtomicI64,
    pub inference_in_flight: AtomicI64,
    pub http_duration: Histogram,
    pub completion_duration: Histogram,
    pub upstream_duration: Histogram,
    pub db_write_duration: Histogram,
    pub upstream_retries: AtomicU64,
    pub db_write_errors: AtomicU64,
    pub overload_rejections: AtomicU64,
    pub auth_failures: AtomicU64,
    pub auth_throttled: AtomicU64,
    pub batch_rows_purged: AtomicU64,
    labelled: Mutex<BTreeMap<(&'static str, String), u64>>,
}

static METRICS: OnceLock<Metrics> = OnceLock::new();

pub fn global() -> &'static Metrics {
    METRICS.get_or_init(|| Metrics {
        http_in_flight: AtomicI64::new(0),
        inference_in_flight: AtomicI64::new(0),
        http_duration: Histogram::new(),
        completion_duration: Histogram::new(),
        upstream_duration: Histogram::new(),
        db_write_duration: Histogram::new(),
        upstream_retries: AtomicU64::new(0),
        db_write_errors: AtomicU64::new(0),
        overload_rejections: AtomicU64::new(0),
        auth_failures: AtomicU64::new(0),
        auth_throttled: AtomicU64::new(0),
        batch_rows_purged: AtomicU64::new(0),
        labelled: Mutex::new(BTreeMap::new()),
    })
}

/// Routes the HTTP middleware may report. Anything else is "other".
const ROUTES: [&str; 10] = [
    "/v1/chat/completions",
    "/v1/batches",
    "/v1/batches/{batch_id}",
    "/v1/usage",
    "/v1/cache/invalidate",
    "/v1/admin/usage",
    "/v1/admin/keys",
    "/v1/admin/keys/{key_id}/revoke",
    "/health",
    "/metrics",
];

pub fn route_label(matched: Option<&str>) -> &'static str {
    matched
        .and_then(|m| ROUTES.iter().copied().find(|r| *r == m))
        .unwrap_or("other")
}

impl Metrics {
    /// Increments a labelled counter. `label` must come from a fixed set.
    pub fn inc(&self, family: &'static str, label: &str) {
        if let Ok(mut map) = self.labelled.lock() {
            *map.entry((family, label.to_string())).or_insert(0) += 1;
        }
    }

    #[allow(dead_code)]
    pub fn labelled_value(&self, family: &'static str, label: &str) -> u64 {
        self.labelled
            .lock()
            .ok()
            .and_then(|m| m.get(&(family, label.to_string())).copied())
            .unwrap_or(0)
    }

    pub fn render(&self) -> String {
        let mut out = String::with_capacity(4096);
        let gauge = |out: &mut String, name: &str, help: &str, v: i64| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {v}");
        };
        let counter = |out: &mut String, name: &str, help: &str, v: u64| {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {v}"
            );
        };
        gauge(
            &mut out,
            "gateway_http_requests_in_flight",
            "HTTP requests being handled.",
            self.http_in_flight.load(Relaxed),
        );
        gauge(
            &mut out,
            "gateway_inference_in_flight",
            "Upstream inferences running now.",
            self.inference_in_flight.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_upstream_retries_total",
            "Upstream attempts that were retried.",
            self.upstream_retries.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_db_write_errors_total",
            "Failed cost-row writes.",
            self.db_write_errors.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_overload_rejections_total",
            "Requests rejected because the inference queue was full.",
            self.overload_rejections.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_auth_failures_total",
            "Rejected API keys.",
            self.auth_failures.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_auth_throttled_total",
            "Requests refused by the failed-login throttle.",
            self.auth_throttled.load(Relaxed),
        );
        counter(
            &mut out,
            "gateway_batch_rows_purged_total",
            "Finished batch rows deleted by retention.",
            self.batch_rows_purged.load(Relaxed),
        );
        self.http_duration.render(
            &mut out,
            "gateway_http_request_duration_seconds",
            "HTTP request latency.",
        );
        self.completion_duration.render(
            &mut out,
            "gateway_completion_duration_seconds",
            "Completion pipeline latency (cache or model).",
        );
        self.upstream_duration.render(
            &mut out,
            "gateway_upstream_duration_seconds",
            "Upstream model call latency including retries.",
        );
        self.db_write_duration.render(
            &mut out,
            "gateway_db_write_duration_seconds",
            "Cost-row insert latency.",
        );

        if let Ok(map) = self.labelled.lock() {
            let mut last = "";
            for ((family, label), value) in map.iter() {
                if *family != last {
                    let _ = writeln!(out, "# TYPE {family} counter");
                    last = family;
                }
                let key = match *family {
                    "gateway_http_requests_total" => {
                        let (route, class) = label.split_once('|').unwrap_or((label.as_str(), ""));
                        format!("route=\"{route}\",status=\"{class}\"")
                    }
                    "gateway_cache_requests_total" => format!("layer=\"{label}\""),
                    _ => format!("code=\"{label}\""),
                };
                let _ = writeln!(out, "{family}{{{key}}} {value}");
            }
        }
        out
    }
}

/// RAII gauge increment.
pub struct InFlight(&'static AtomicI64);

impl InFlight {
    pub fn new(gauge: &'static AtomicI64) -> Self {
        gauge.fetch_add(1, Relaxed);
        Self(gauge)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_buckets_are_cumulative_and_render() {
        let h = Histogram::new();
        h.observe(Duration::from_millis(3));
        h.observe(Duration::from_millis(80));
        let mut out = String::new();
        h.render(&mut out, "x", "help");
        assert!(out.contains("x_bucket{le=\"0.005\"} 1"));
        assert!(out.contains("x_bucket{le=\"0.1\"} 2"));
        assert!(out.contains("x_count 2"));
    }

    #[test]
    fn route_labels_are_a_closed_set() {
        assert_eq!(
            route_label(Some("/v1/chat/completions")),
            "/v1/chat/completions"
        );
        assert_eq!(route_label(Some("/v1/batches/abc-123")), "other");
        assert_eq!(route_label(None), "other");
    }

    #[test]
    fn labelled_counters_render_without_request_data() {
        let m = global();
        m.inc("gateway_cache_requests_total", "exact");
        assert!(
            m.render()
                .contains("gateway_cache_requests_total{layer=\"exact\"}")
        );
    }
}
