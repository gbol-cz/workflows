# GBOL Workflows

A TypeScript monorepo for a framework-agnostic workflow library and its Angular integration.

## Packages

- [`@gbol/workflows`](packages/workflows) — workflow contracts and framework-independent helpers.
- [`@gbol/workflows-ngx`](packages/workflows-ngx) — Angular provider and injection token for registering a workflow.

## Development

Requires Node.js 20.19 or later (or 22.12 or later) and npm.

```sh
npm install
npm run build
npm run lint
npm run format:check
```

The Angular package currently targets Angular 21 and is built as a partially compiled Angular Package Format library. The core package builds first because the workspace is ordered accordingly. Its publishable Angular Package Format output is generated at `dist/workflows-ngx`; publish that directory rather than the source workspace package.

## Quick start

```ts
import { defineWorkflow } from "@gbol/workflows";

const greet = defineWorkflow({
  id: "greet",
  execute: async (name: string) => `Hello, ${name}!`,
});
```

In an Angular application, provide a workflow at application or route scope:

```ts
import { provideWorkflow } from "@gbol/workflows-ngx";

bootstrapApplication(AppComponent, {
  providers: [provideWorkflow(greet)],
});
```

Inject the `WORKFLOW` token from `@gbol/workflows-ngx` to access the registered workflow. Consumers should install compatible Angular `core` and `common` packages (21.x) and RxJS 7.
