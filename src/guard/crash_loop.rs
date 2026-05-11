use std::time::Instant;

pub struct CrashLoopDetector {
    window_secs: u64,
    max_restarts: u32,
    restarts: Vec<Instant>,
}

impl CrashLoopDetector {
    pub fn new(window_secs: u64, max_restarts: u32) -> Self {
        Self { window_secs, max_restarts, restarts: Vec::new() }
    }

    /// Returns true if crash loop detected (too many restarts in window)
    pub fn record_restart(&mut self) -> bool {
        let now = Instant::now();
        let window = std::time::Duration::from_secs(self.window_secs);
        self.restarts.retain(|t| now - *t < window);
        self.restarts.push(now);
        self.restarts.len() > self.max_restarts as usize
    }
}
