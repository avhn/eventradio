import type { NextConfig } from "next";

const config: NextConfig = {
  // Both options are needed to keep next dev from writing AGENTS.md.
  agentRules: false,
  experimental: { agentUpgrade: false, cpus: 1 },
  // Hide the idle badge, not diagnostics. It covers the reply box on small screens.
  devIndicators: false,
  turbopack: { root: import.meta.dirname },
};

export default config;
