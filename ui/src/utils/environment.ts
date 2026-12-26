type ProcessLike = {
  env?: Record<string, string | undefined>;
};

type ViteEnvLike = Record<string, string | boolean | undefined>;

const getDefaultViteEnv = (): ViteEnvLike | undefined => {
  try {
    if (typeof import.meta === "undefined" || !import.meta.env) {
      return undefined;
    }

    // Static member reads so Vite and webpack can inline each key. Copying
    // `import.meta.env` and indexing it later is not replaced.
    return {
      BASE_URL: import.meta.env.BASE_URL,
      VITE_PUBLIC_URL: import.meta.env.VITE_PUBLIC_URL,
      VITE_REACT_APP_FEAST_FEATURE_SERVER_URL: import.meta.env
        .VITE_REACT_APP_FEAST_FEATURE_SERVER_URL,
      REACT_APP_FEAST_FEATURE_SERVER_URL: import.meta.env
        .REACT_APP_FEAST_FEATURE_SERVER_URL,
    };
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

const readExplicitViteValue = (
  envVarName: string,
  viteEnv: ViteEnvLike | undefined,
): string | undefined => {
  if (!viteEnv) {
    return undefined;
  }

  if (envVarName === "PUBLIC_URL") {
    return getStringEnvValue(viteEnv.VITE_PUBLIC_URL);
  }

  return getStringEnvValue(viteEnv[`VITE_${envVarName}`]);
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
  // Callers and tests pass an explicit env object. An omitted argument uses
  // the build-time sources below.
  if (overrides.length >= 2) {
    const explicitViteValue = getViteEnvValue(envVarName, overrides[1]);
    if (explicitViteValue !== undefined) {
      return explicitViteValue;
    }
  }

  if (overrides.length >= 1) {
    return readDynamicProcessEnv(envVarName, overrides[0]);
  }

  const viteEnv = getDefaultViteEnv();
  // VITE_* is opt-in. Webpack 5.113 also defines import.meta.env.BASE_URL as
  // "/" when publicPath is unset, and that default must not hide a PUBLIC_URL
  // that CRA's DefinePlugin inlined.
  const explicitViteValue = readExplicitViteValue(envVarName, viteEnv);
  if (explicitViteValue !== undefined) {
    return explicitViteValue;
  }

  const compileTimeValue = readCompileTimeProcessEnv(envVarName);
  if (compileTimeValue !== undefined) {
    return compileTimeValue;
  }

  return getViteEnvValue(envVarName, viteEnv);
}
