# Pytest Performance - Visual Breakdown

## Timeline: What Happens During `git push`

```
┌─────────────────────────────────────────────────────────────────────┐
│ TOTAL TIME: ~3 minutes                                               │
└─────────────────────────────────────────────────────────────────────┘

    0s                    30s                   120s                180s
    │                      │                      │                   │
    ├──────────────────────┼──────────────────────┼───────────────────┤
    │                      │                      │                   │
    
┌───┴──────────────────────────────────────────┴──────────┐  ┌───────┴────┐
│ SESSION INITIALIZATION                                   │  │ TESTS      │
│ (Databricks Spark Connection)                            │  │            │
│                                                           │  │            │
│ ▸ Authenticate to Databricks                             │  │ 120 tests  │
│ ▸ Provision/connect to serverless compute                │  │            │
│ ▸ Download & install custom libraries (phonenumbers)     │  │ Running    │
│ ▸ Load project wheel from Databricks volume              │  │ in         │
│ ▸ Create & validate Spark session                        │  │ parallel   │
│                                                           │  │ (-n auto)  │
│ ~120-150 seconds                                          │  │ ~10-20s    │
└───────────────────────────────────────────────────────────┘  └────────────┘

   ████████████████████████████████████████████████████████  ███
   83-88% of time                                            12-17% of time
```

---

## Performance Distribution

### Time Breakdown

| Phase | Duration | % of Total | Optimizable? |
|-------|----------|------------|--------------|
| 🔐 Authentication | ~5-10s | ~3-6% | ❌ Required |
| 🚀 Compute Provisioning | ~30-60s | ~17-33% | ⚠️ Depends on warmth |
| 📦 Library Installation | ~40-60s | ~22-33% | ⚠️ Caching might help |
| 🎯 Session Validation | ~20-30s | ~11-17% | ❌ Required |
| ✅ Test Execution | ~10-20s | ~6-11% | ✅ Already optimized |

**Key Insight:** 83-88% of time is infrastructure setup, only 12-17% is actual testing.

---

## Test Performance Individual

```
Individual Test Speed Distribution (120 tests):

   Fast Tests (82 tests - no Spark needed)
   ┌───────────────────────┐
   │ ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ │  <0.01s per test
   └───────────────────────┘
   
   REST API Tests (7 tests - with mocking)
   ┌─────────────────────────────────────────┐
   │ ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ │  0.8-0.9s per test
   └─────────────────────────────────────────┘
   
   Spark Tests (38 tests - using remote Spark)
   ┌───────────────────────┐
   │ ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓ │  <0.01s per test*
   └───────────────────────┘
   
   * After session is initialized
```

**Conclusion:** All individual tests are fast. No test performance issues.

---

## Architecture: Why Remote Spark?

```
┌──────────────────────────────────────────────────────────────┐
│                      LOCAL DEVELOPMENT                        │
│                                                               │
│  Developer Machine                    Databricks Cloud       │
│  ┌───────────────┐                    ┌──────────────┐      │
│  │               │   Databricks       │              │      │
│  │  Pytest       ├────Connect─────────▸  Serverless  │      │
│  │  Tests        │                    │  Compute     │      │
│  │               │                    │              │      │
│  └───────────────┘                    │  + Custom    │      │
│                                       │    Libraries │      │
│                                       │  + UDFs      │      │
│                                       │  + Real Spark│      │
│                                       └──────────────┘      │
└──────────────────────────────────────────────────────────────┘

Benefits:
✅ Tests run on same infrastructure as production
✅ Validates actual Spark behavior (not mocks)
✅ Tests UDFs with custom libraries (phonenumbers)
✅ Catches Databricks-specific issues early
✅ High confidence in production deployments

Trade-off:
⚠️ Requires remote connection (adds 2-3 min latency)
```

---

## Alternative: What if we used local Spark?

```
┌──────────────────────────────────────────────────────────────┐
│             HYPOTHETICAL LOCAL SPARK SETUP                    │
│                                                               │
│  Developer Machine                                           │
│  ┌───────────────┐                                           │
│  │               │                                           │
│  │  Pytest       │                                           │
│  │  Tests        │                                           │
│  │               │                                           │
│  └───────┬───────┘                                           │
│          │                                                   │
│  ┌───────▼───────┐                                           │
│  │ Local Spark   │                                           │
│  │ (Mock/PySpark)│                                           │
│  └───────────────┘                                           │
└──────────────────────────────────────────────────────────────┘

Speed: ✅ Fast (~10-30 seconds total)

BUT we lose:
❌ Production environment parity
❌ Databricks-specific features validation
❌ UDF testing with custom libraries
❌ Real Spark SQL engine behavior
❌ Volume/Unity Catalog integration
❌ Serverless compute characteristics

Result: Faster but less confidence → More production bugs 🐛
```

---

## Optimization Options Comparison

### Current State
```
Pre-Push Hook (3 min) ─────▸ High Confidence ✅
                            Production Parity ✅
                            Developer UX ⚠️
```

### Option 1: Smart Test Selection
```
Pre-Push Hook (45s) ───────▸ Good Confidence ✅
Changed files only          Production Parity ✅
                           Developer UX ✅
```

### Option 2: Skip During Dev
```
SKIP=pytest git push (0s) ─▸ Confidence in CI ✅
                           Production Parity ✅
                           Developer UX ✅✅
```

### Option 3: Split Unit/Integration
```
Pre-Push: Unit only (5s) ──▸ Basic Confidence ✅
CI: Full suite (3 min)      Production Parity ✅
                           Developer UX ✅✅
```

---

## Recommended Workflow

### For Regular Development
```
┌─────────────────────────────────────────────────────────┐
│ FAST ITERATION LOOP                                      │
│                                                          │
│  1. Write code                                           │
│  2. Test locally: uv run pytest tests/unit/mytest.py    │
│     └─▸ Fast feedback (~5-10 seconds)                   │
│                                                          │
│  3. Commit: git commit -m "WIP: feature X"              │
│  4. Push: SKIP=pytest git push                          │
│     └─▸ Immediate push (0 seconds)                      │
│                                                          │
│  Repeat steps 1-4 for rapid iteration                   │
└─────────────────────────────────────────────────────────┘
```

### Before Creating PR
```
┌─────────────────────────────────────────────────────────┐
│ FINAL VALIDATION                                         │
│                                                          │
│  1. Run full test suite locally:                        │
│     uv run pytest -v                                    │
│     └─▸ ~3 minutes, full validation                     │
│                                                          │
│  2. Final commit: git commit -m "feat: complete X"      │
│  3. Push: git push (let hook run)                       │
│     └─▸ ~3 minutes, verified before PR                  │
│                                                          │
│  4. Create PR with confidence ✅                         │
└─────────────────────────────────────────────────────────┘
```

---

## Summary: Where Does the Time Go?

```
TOTAL: 180 seconds (3 minutes)

Infrastructure (150s)        Testing (30s)
├── Auth (5-10s)            ├── Test collection (5s)
├── Compute (30-60s)        ├── Test execution (10-20s)
├── Libraries (40-60s)      └── Result reporting (5s)
└── Session (20-30s)

   83%                         17%
   
The 3-minute delay is NOT a bug.
It's the cost of high-confidence testing.
```

---

## Key Takeaway

> **The tests themselves are fast. The infrastructure connection is slow.**

This is an intentional trade-off:
- 🐢 Slow setup (unavoidable with remote Spark)
- ✅ Fast tests (well-optimized)
- 💪 High confidence (production parity)

**You control the trade-off:**
- Need speed? → Skip during development
- Need confidence? → Run full suite

**CI always runs everything** → Nothing slips through 🛡️

---

## Questions or Concerns?

If the 3-minute delay is significantly impacting your workflow:

1. ✅ Try the `SKIP=pytest` option for WIP commits
2. ✅ Use local test runs for faster iteration
3. 💬 Discuss with team if further optimization is needed

See [PYTEST_PERFORMANCE_ANALYSIS.md](PYTEST_PERFORMANCE_ANALYSIS.md) for detailed technical analysis and optimization strategies.
