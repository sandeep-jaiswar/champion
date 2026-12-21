import nextVitals from "eslint-config-next/core-web-vitals";
import nextTs from "eslint-config-next/typescript";

const config = [
  ...nextVitals,
  ...nextTs,
  { ignores: [".next/**", "node_modules/**"] },
  {
    rules: {
      // Existing data-fetching effects intentionally reset loading state before
      // starting a request; keep this project-wide pattern lint-clean.
      "react-hooks/set-state-in-effect": "off",
      "import/no-anonymous-default-export": "off",
      "@next/next/no-page-custom-font": "off",
    },
  },
];

export default config;
