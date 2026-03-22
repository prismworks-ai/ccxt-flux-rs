## Summary

- what changed
- why it changed

## Verification

- [ ] `cargo fmt --all`
- [ ] `cargo test --workspace`
- [ ] `cargo llvm-cov --workspace --summary-only`

If client code changed:

- [ ] `python3 -m compileall clients/python/src`
- [ ] `npx -y -p typescript@5.8.2 tsc -p clients/typescript/tsconfig.json --noEmit`

## Notes

- exchange or component affected
- new replay fixture or failure mode covered
- docs updated if public behavior changed
