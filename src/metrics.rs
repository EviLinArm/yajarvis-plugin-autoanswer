use std::{
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    time::Duration,
};

#[derive(Default)]
pub struct Metrics {
    active: AtomicU32,
    peak: AtomicU32,
    search: Latency,
    ask: Latency,
}

#[derive(Default)]
pub struct Latency {
    last_ms: AtomicU32,
    max_ms: AtomicU32,
}

impl Latency {
    fn record(&self, elapsed: Duration) {
        let elapsed = u32::try_from(elapsed.as_millis()).unwrap_or(u32::MAX);
        self.last_ms.store(elapsed, Relaxed);
        self.max_ms.fetch_max(elapsed, Relaxed);
    }
}

pub struct Network<'a>(&'a Metrics);

impl Drop for Network<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

impl Metrics {
    pub fn enter(&self) -> Network<'_> {
        let total = self.active.fetch_add(1, Relaxed) + 1;
        self.peak.fetch_max(total, Relaxed);
        Network(self)
    }

    pub fn search(&self, elapsed: Duration) {
        self.search.record(elapsed);
    }

    pub fn ask(&self, elapsed: Duration) {
        self.ask.record(elapsed);
    }

    pub fn sample(&self) -> String {
        format!(
            "сеть {}/{} · поиск посл./макс. {} / {} мс · ask посл./макс. {} / {} мс",
            self.active.load(Relaxed),
            self.peak.load(Relaxed),
            self.search.last_ms.load(Relaxed),
            self.search.max_ms.load(Relaxed),
            self.ask.last_ms.load(Relaxed),
            self.ask.max_ms.load(Relaxed)
        )
    }
}
