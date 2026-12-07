type ProcessLike = {
  env?: Record<string, string | undefined>;
};

type ViteEnvLike = Record<string, string | boolean | undefined>;

const getDefaultViteEnv = (): ViteEnvLike | undefined => {
  try {
    if (typeof import.meta === "undefined" || !import.meta.env) {
      return undefined;
    }

    return import.meta.env as ViteEnvLike;
  } catch (error) {
    if (isMissingRuntimeEnv(error)) {
      return undefined;
    }

    throw error;
  }
};

const isMissingRuntimeEnv = (error: unknown): boolean =>
  error instanceof ReferenceError || error instanceof TypeError;

const getStringEnvValue = (
  envValue: string | boolean | undefined,
): string | undefined => {
  if (typeof envValue !== "string") {
    return undefined;
  }

  return envValue;
};

const getViteEnvValue = (
  envVarName: string,
  viteEnv: ViteEnvLike | undefined,
): string | undefined => {
  if (!viteEnv) {
    return undefined;
  }

  if (envVarName === "PUBLIC_URL") {
    return (
      getStringEnvValue(viteEnv.BASE_URL) ??
      getStringEnvValue(viteEnv.VITE_PUBLIC_URL)
    );
  }

  return (
    getStringEnvValue(viteEnv[`VITE_${envVarName}`]) ??
    getStringEnvValue(viteEnv[envVarName])
  );
};

const readStaticProcessEnv = (
  read: () => string | undefined,
): string | undefined => {
  try {
    return getStringEnvValue(read());
  } catch (error) {
    if (isMissingRuntimeEnv(error)) {
      return undefined;
    }

    throw error;
  }
};

// Direct `process.env.NAME` reads are required. CRA's DefinePlugin
// (`ui/config/env.js`, applied in `ui/config/webpack.config.js`) replaces those
// expressions and does not provide a browser `process` object. Each key is
// read separately so a key that was not inlined cannot hide one that was.
const readCompileTimeProcessEnv = (envVarName: string): string | undefined => {
  switch (envVarName) {
    case "PUBLIC_URL":
      return readStaticProcessEnv(() => process.env.PUBLIC_URL);
    case "REACT_APP_FEAST_FEATURE_SERVER_URL":
      return readStaticProcessEnv(
        () => process.env.REACT_APP_FEAST_FEATURE_SERVER_URL,
      );
    default:
      return undefined;
  }
};

const readDynamicProcessEnv = (
  envVarName: string,
  processLike: ProcessLike | undefined,
): string | undefined => {
  if (!processLike?.env) {
    return undefined;
  }

  return getStringEnvValue(processLike.env[envVarName]);
};

export function getProcessEnv(
  envVarName: string,
  ...overrides: [ProcessLike?, ViteEnvLike?]
): string | undefined {
  const viteEnv = overrides.length >= 2 ? overrides[1] : getDefaultViteEnv();
  const viteEnvValue = getViteEnvValue(envVarName, viteEnv);
  if (viteEnvValue !== undefined) {
    return viteEnvValue;
  }

  // An explicit process map is for callers and tests. The default path has to
  // stay on the static reads above so a production bundle with no `process`
  // global still sees the values DefinePlugin inlined.
  if (overrides.length >= 1) {
    return readDynamicProcessEnv(envVarName, overrides[0]);
  }

  return readCompileTimeProcessEnv(envVarName);
}
