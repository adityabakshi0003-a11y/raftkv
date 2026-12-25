# Contribution checklist

## Summary

<!-- One or two sentences: what does this PR change, and why? -->

## Type

Conventional-commit prefix (see CONTRIBUTING.md): `feat:` / `fix:` / `ci:` / `docs:` / `test:` / `chore:`

## Checklist

- [ ] `make check` passes locally (fmt-check + vet + unit + race)
- [ ] `gofmt` and `gofumpt` clean (`gofmt -l .` prints nothing)
- [ ] New exported symbols have doc comments starting with the symbol name
- [ ] Error strings are lowercase, unpunctuated, and wrapped with `%w`
- [ ] Tests use tick-driven determinism or bounded polling (no bare `time.Sleep`)
- [ ] docs/SPEC.md updated if this changes a pinned contract (rare)
- [ ] All 20 CI checks are green
