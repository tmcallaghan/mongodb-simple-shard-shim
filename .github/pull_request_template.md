## Summary

<!-- What does this change and why? Link the issue it addresses ("Fixes #N"). -->

## Checklist

- [ ] `make lint` passes
- [ ] `make cover` passes (coverage stays at 100%)
- [ ] `make test-race` passes
- [ ] New behaviour is covered by unit tests **and** an end-to-end test in `test/e2e`
- [ ] New or extended supported operations (commands, options, operators, filter shapes) have differential cases in `test/differential`, listed in `coveredCommands`
- [ ] User-visible behaviour changes are documented in `README.md`
- [ ] If routing changed: `internal/shardkey` hash pins are unchanged (changing them moves existing data)
