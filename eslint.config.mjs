import tseslint from "typescript-eslint";

export default tseslint.config(
  {
    ignores: ["**/dist/**", "**/node_modules/**", "**/.angular/**"],
  },
  ...tseslint.configs.recommended,
  {
    files: ["**/*.ts"],
    rules: {
      quotes: ["error", "double", { avoidEscape: true }],
      "no-tabs": "error",
      "@typescript-eslint/member-ordering": [
        "error",
        {
          default: [
            ["signature", "call-signature"],
            ["public-field", "public-accessor", "public-get", "public-set"],
            [
              "protected-field",
              "protected-accessor",
              "protected-get",
              "protected-set",
            ],
            [
              "private-field",
              "#private-field",
              "private-accessor",
              "#private-accessor",
              "private-get",
              "#private-get",
              "private-set",
              "#private-set",
            ],
            "static-initialization",
            ["public-constructor", "constructor"],
            "protected-constructor",
            "private-constructor",
            "public-method",
            "protected-method",
            ["private-method", "#private-method"],
          ],
        },
      ],
    },
  },
);
