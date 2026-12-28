# Win wall

| Day | Date | Headline | Build win committed | Number recorded | Teach-back written | Cards added | Reviews done | DSA | Boss? | Streak 🔥 |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 23–24 Dec | Hello, queue | ✅ | 202 jobs/s (100K in 494 s); COPY 286K rows/s | ✅ | ✅ 7 | – | skipped (optional) | | 🔥 |
| 2 | 25 Dec | Many hands | ✅ | 281 jobs/s @64 (200 ms latency), ~1,030 @256; queue 8 vs 600: p50 wait 0.1 vs 102 ms | ✅ | ✅ 8 | ✅ 2.5/3 | ☐ /3 | | 🔥 |
| 3 | 25 Dec | Crash-proof leases | ✅ | 20 kills, 0 lost / 100K; orphan recovery max 11.0 s (lease 10 + reap 1); claim 0.067 ms vs 103 ms at 1M rows | ✅ | ✅ 7 | ✅ 3/3 | ☐ /3 | | 🔥 |
| 4 | 26 Dec | Retries without storms | ✅ | DLQ 14/3000 (expected ~19); storm: 900 req/s vs 200 limit with or without jitter (jitter smooths, doesn't cap) | ✅ | ✅ 7 | ✅ 3/3 | ☐ /3 | | 🔥 |
| 5 | 27 Dec | **BOSS 1: Relay v0.1** | ✅ | 10K jobs: 426 jobs/s, e2e p50 7.7 s / p99 14.5 s, 1,899 retries, 0 DLQ, 0 lost; bottleneck = mock (96% CPU) | ✅ | ✅ 8 | ✅ 3/3 | ☐ /3 | ⭐ | 🔥 |
| 6 | 29 Dec | Never charge twice | ✅ | 100 kills: 0 duplicate charges, 0 lost / 20K; provider double-billed 993 → 9 with keys; mutant caught (85 unbilled) | ✅ | ✅ 5 | ✅ 3/3 | ☐ /3 | | 🔥 |
