# Agent guidance: `@gbol/workflows`

## Scope and design

- This is the framework-agnostic core package. Keep it independent of Angular and other UI frameworks.
- Workflow execution and operation progress use RxJS observables. Preserve the existing observable-based contract and one-shot execution lifecycle.
- The builder currently creates operation steps. Do not document or rely on unsupported step kinds or nested workflow execution unless implementing that capability explicitly.
- Keep public API types in `src/public-types.ts` and export intended public symbols through `src/index.ts`. Keep implementation-only types and helpers internal.
- TypeScript uses NodeNext module resolution. Use `.js` extensions in relative imports from TypeScript source files.

## Changes and tests

- Make source changes under `src/`; do not edit generated `dist/` output by hand. The build regenerates it.
- Add or update public behavior tests in `test/`, following the existing `node:test` style. Prefer testing observable events and resulting execution status, including error and rollback cases when relevant.
- From the repository root, validate with:

  ```sh
  npm test --workspace=@gbol/workflows
  ```

- For documentation-only changes, keep examples consistent with the actual exported API and verify Markdown formatting with `npx prettier --check packages/workflows/README.md` (or the changed Markdown file).
