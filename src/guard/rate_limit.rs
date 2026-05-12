//! # 令牌桶限流器（Token Bucket）
//!
//! ## 什么是令牌桶？
//!
//! 想象一个水桶，以固定速率往里面加水（令牌），
//! 每个请求需要消耗一个令牌才能通过。
//! 如果桶里没令牌了，请求就被拒绝。
//!
//!
//! 令牌补充速率 = rate/秒
//! 桶最大容量 = max_tokens
//! 请求到达 => 如果有令牌则通过（消耗1个），否则拒绝
//!
//! ## 为什么不用固定窗口？
//!
//! 固定窗口（如"每秒最多100个请求"）会在窗口边界出现**突发尖刺**：
//! 第 0.99 秒来了 100 个请求，第 1.01 秒又来了 100 个请求，
//! 实际上 0.02 秒内处理了 200 个请求，超出了限制。
//!
//! 令牌桶能平滑限流：如果长时间空闲，桶会积累令牌（支持突发），
//! 但长期平均速率不会超过设定的 rate。

use std::time::Instant;

/// 令牌桶限流器
///
/// ## 核心参数
///
/// - `max_tokens`: 桶的最大容量（= 最多能积累多少令牌，支持突发流量）
/// - `rate`: 令牌补充速率（个/秒）
///
/// ## 使用示例
///
/// ```rust,ignore
/// // 创建限流器：最大 100 QPS，桶容量 = 100（允许瞬间突发 100 个请求）
/// let mut bucket = TokenBucket::new(100, 100.0);
///
/// // 每个请求前调用
/// if bucket.try_acquire() {
///     // 放行
/// } else {
///     // 限流拒绝
/// }
/// ```
pub struct TokenBucket {
    /// 当前可用令牌数
    tokens: f64,
    /// 桶的最大容量（令牌数上限）
    max_tokens: f64,
    /// 令牌补充速率（个/秒）
    rate: f64,
    /// 上次补充令牌的时间
    last_refill: Instant,
}

impl TokenBucket {
    /// 创建一个新的令牌桶
    ///
    /// 参数：
    /// - `max_tokens`: 桶容量（同时也就是最大 QPS）
    /// - `rate`: 补充速率，通常等于 max_tokens（如 100 QPS 对应 rate=100.0）
    ///
    /// ⚠️ `max_tokens` 和 `rate` 可以不同——
    /// 比如 max_tokens=200, rate=100.0 表示支持 2 倍突发，
    /// 但长期平均 QPS 不超过 100。
    pub fn new(max_tokens: u32, rate: f64) -> Self {
        Self {
            tokens: max_tokens as f64, // 初始满桶，允许启动时的小突发
            max_tokens: max_tokens as f64,
            rate,
            last_refill: Instant::now(),
        }
    }

    /// 补充令牌（内部方法）
    ///
    /// 根据距离上次补充的时间差，计算应补充的令牌数：
    /// `补充量 = 经过的秒数 × 速率`
    ///
    /// 不能超过 `max_tokens`（桶会满）。
    fn refill(&mut self) {
        let now = Instant::now();
        let elapsed = (now - self.last_refill).as_secs_f64();
        // 补充令牌，但不超过桶容量
        self.tokens = (self.tokens + elapsed * self.rate).min(self.max_tokens);
        self.last_refill = now;
    }

    /// 尝试获取一个令牌
    ///
    /// 每次调用先补充令牌，再检查是否有足够的令牌。
    /// 返回 `true` 表示获取成功（消耗 1 个令牌），
    /// 返回 `false` 表示当前没有令牌可用（需要限流）。
    pub fn try_acquire(&mut self) -> bool {
        self.refill();
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}
