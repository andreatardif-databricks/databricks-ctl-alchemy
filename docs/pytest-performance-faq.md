# Pytest Performance - Quick Reference

## TL;DR

**Q: Why do my commits take 3 minutes?**  
A: The pre-push hook runs pytest, which initializes a Databricks Spark session. This is intentional for high-quality testing.

**Q: Can I skip it during development?**  
A: Yes! Use `SKIP=pytest git push` for WIP commits. CI will still test everything.

---

## Common Scenarios

### Scenario 1: Quick fixes / WIP commits
```bash
# Skip pytest, push immediately
SKIP=pytest git push
```

### Scenario 2: Final commit before PR
```bash
# Run full test suite
git push
# Wait ~3 minutes for tests to complete
```

### Scenario 3: Test locally before commit
```bash
# Run tests manually first
uv run pytest tests/unit -v

# Then push (tests won't re-run if nothing changed)
git push
```

### Scenario 4: Testing specific files
```bash
# Test only what you changed
uv run pytest tests/unit/my_test.py -v

# Faster feedback loop for development
```

---

## Performance Expectations

| Operation | Time | Why? |
|-----------|------|------|
| Individual test | <1 sec | Tests are well-written ✅ |
| Full test suite (local) | ~3 min | Databricks session init |
| Pre-commit hook | ~3 min | Same as full suite |
| CI pipeline | ~5 min | Includes setup + deployment |

---

## Understanding the 3-Minute Delay

The delay is **NOT** due to slow tests. It's the price we pay for high-quality testing:

1. **Connects to real Databricks** (not mocks)
2. **Provisions serverless compute** (if needed)
3. **Loads custom libraries** (phonenumbers, project wheel)
4. **Creates Spark session** (~2-3 minutes)
5. **Runs tests** (~10-20 seconds)

**Why do this?** Because our tests validate actual Spark behavior, UDFs with custom libraries, and Databricks-specific features. This catches real bugs that mocks would miss.

---

## Skip Options Reference

### Option 1: Skip specific hook (recommended)
```bash
SKIP=pytest git push
```

### Option 2: Skip all hooks (use sparingly)
```bash
git push --no-verify
```

### Option 3: Skip in environment variable
```bash
# Add to ~/.bashrc for persistent skip during dev
export SKIP=pytest

# Push without waiting
git push

# Re-enable when needed
unset SKIP
```

---

## When to Skip vs When to Run

### ✅ Safe to skip:
- Typo fixes in code
- Documentation updates
- Multiple small commits in rapid succession
- WIP/checkpoint commits
- You already ran tests manually

### ⚠️ Should NOT skip:
- Final commit before PR
- Changing critical business logic
- Refactoring transformers or loaders
- Modifying config validation
- Anything going directly to main/dev

**Remember:** CI will catch issues, but earlier detection = faster feedback!

---

## Optimization Tips

### 1. Test Locally First
```bash
# Faster feedback loop
uv run pytest tests/unit/relevant_test.py -v

# Then commit when passing
git commit -m "Fix: issue description"
git push  # Already confident it passes
```

### 2. Batch Your Commits
```bash
# Multiple changes?
git add file1.py
git commit -m "Change 1"

git add file2.py  
git commit -m "Change 2"

# Push once at the end (tests run once)
git push
```

### 3. Use Git Aliases
```bash
# Add to ~/.gitconfig
[alias]
    pushfast = !git push --no-verify
    pushtest = !git push

# Usage:
git pushfast  # Skip tests
git pushtest  # Run tests (explicit)
```

---

## For More Details

See [PYTEST_PERFORMANCE_ANALYSIS.md](../PYTEST_PERFORMANCE_ANALYSIS.md) for:
- Detailed technical analysis
- Alternative optimization strategies
- Long-term improvement recommendations
- Session initialization breakdown

---

## Questions?

If you feel the 3-minute delay is blocking your productivity:
1. Review the detailed analysis
2. Try the skip options during development
3. Discuss with the team if further optimization is needed

The current approach balances **testing quality** with **developer experience**. We can optimize further if needed, but we want to maintain our high confidence in production deployments.
