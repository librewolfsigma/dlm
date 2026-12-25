# Rules for Coding Assistants

1. Read `ARCHITECTURE.md` and `DESIGN.md` before proposing or editing code.
2. Do NOT add new Cargo dependencies without explicit justification.
3. Do NOT bypass `clippy.toml` (no unbounded channels, no `unwrap()`/`expect()`/`panic!()` in libraries, no `Url::origin()`).
4. Do NOT leave `todo!()`, `unimplemented!()`, or fake stub implementations.
5. Do NOT create pass-through wrapper abstractions that only forward calls.
6. Preserve `dlm-proto` enum string representations verbatim with `dlm-storage` SQLite CHECK constraints.
7. Never log `Cookie`, `Authorization`, `Proxy-Authorization`, or IPC session tokens.
8. For any UI change, obey `DESIGN.md` strictly (no blur, no gradients, no purple neon, no oversized empty cards, strict RTL/BiDi isolation).
9. Make minimal, focused edits. Do not rewrite unrelated files.
