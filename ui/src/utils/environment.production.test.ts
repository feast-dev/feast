import fs from "fs";
import path from "path";
import vm from "vm";
import { createRequire } from "module";
import TerserPlugin from "terser-webpack-plugin";
import webpack from "webpack";

const requireFromHere = createRequire(__filename);
const getClientEnvironment = requireFromHere("../../config/env") as (
  publicUrl: string,
) => {
  stringified: Record<string, Record<string, string>>;
};

const publicUrl = "/feast-ui-custom";
const featureServerUrl = "https://feature-server.example:6566";

const compileProductionBundle = async (
  entryPath: string,
  outputDir: string,
  definitions: Record<string, Record<string, string>>,
): Promise<string> => {
  const config: webpack.Configuration = {
    mode: "production",
    target: "web",
    context: path.resolve(__dirname, "../.."),
    entry: entryPath,
    output: {
      path: outputDir,
      filename: "bundle.js",
    },
    bail: true,
    devtool: false,
    infrastructureLogging: { level: "error" },
    performance: { hints: false },
    optimization: {
      minimize: true,
      minimizer: [
        new TerserPlugin({
          terserOptions: {
            compress: {
              comparisons: false,
              inline: 2,
            },
            mangle: {
              safari10: true,
            },
            output: {
              comments: false,
            },
          },
        }),
      ],
    },
    resolve: {
      extensions: [".ts", ".tsx", ".js", ".jsx"],
    },
    module: {
      rules: [
        {
          test: /\.(js|ts|tsx)$/,
          exclude: /node_modules/,
          use: {
            loader: requireFromHere.resolve("babel-loader"),
            options: {
              babelrc: false,
              configFile: false,
              compact: true,
              cacheDirectory: false,
              presets: [
                [
                  requireFromHere.resolve("babel-preset-react-app"),
                  { runtime: "automatic" },
                ],
              ],
            },
          },
        },
      ],
    },
    plugins: [
      new webpack.DefinePlugin({
        ...definitions,
        // Webpack 5.113 injects this when publicPath is unset.
        "import.meta.env.BASE_URL": JSON.stringify("/"),
      }),
    ],
  };

  await new Promise<void>((resolve, reject) => {
    webpack(config, (error, stats) => {
      if (error) {
        reject(error);
        return;
      }

      if (!stats || stats.hasErrors()) {
        reject(
          new Error(
            stats?.toString({ colors: false, errors: true, warnings: true }) ??
              "webpack failed",
          ),
        );
        return;
      }

      resolve();
    });
  });

  return fs.readFileSync(path.join(outputDir, "bundle.js"), "utf8");
};

test("production browser bundle keeps CRA env values without a process global", async () => {
  const previousFeatureServerUrl =
    process.env.REACT_APP_FEAST_FEATURE_SERVER_URL;
  const cacheDir = path.resolve(__dirname, "../../.cache");
  fs.mkdirSync(cacheDir, { recursive: true });
  const outputDir = fs.mkdtempSync(path.join(cacheDir, "feast-env-"));

  process.env.REACT_APP_FEAST_FEATURE_SERVER_URL = featureServerUrl;

  try {
    const env = getClientEnvironment(publicUrl);
    // Jest leaves NODE_ENV=test. The production UI build inlines "production".
    env.stringified["process.env"].NODE_ENV = JSON.stringify("production");
    expect(env.stringified["process.env"].PUBLIC_URL).toBe(
      JSON.stringify(publicUrl),
    );
    expect(
      env.stringified["process.env"].REACT_APP_FEAST_FEATURE_SERVER_URL,
    ).toBe(JSON.stringify(featureServerUrl));

    const entryPath = path.join(outputDir, "entry.js");
    fs.writeFileSync(
      entryPath,
      `import { getProcessEnv } from ${JSON.stringify(
        path.resolve(__dirname, "environment.ts"),
      )};

const root =
  typeof globalThis === "object"
    ? globalThis
    : typeof window === "object"
      ? window
      : self;

root.feastEnvProbe = {
  basename: getProcessEnv("PUBLIC_URL") ?? "",
  featureServerUrl:
    getProcessEnv("REACT_APP_FEAST_FEATURE_SERVER_URL") ||
    "http://localhost:6566",
};
`,
    );

    const bundle = await compileProductionBundle(
      entryPath,
      outputDir,
      env.stringified,
    );
    const sandbox: {
      feastEnvProbe?: { basename?: string; featureServerUrl?: string };
      globalThis?: object;
      window?: object;
      self?: object;
      process?: unknown;
    } = {};
    sandbox.globalThis = sandbox;
    sandbox.window = sandbox;
    sandbox.self = sandbox;
    vm.createContext(sandbox);
    vm.runInContext(bundle, sandbox, { filename: "bundle.js" });

    expect(sandbox.process).toBeUndefined();
    expect(sandbox.feastEnvProbe).toEqual({
      basename: publicUrl,
      featureServerUrl,
    });
  } finally {
    if (previousFeatureServerUrl === undefined) {
      delete process.env.REACT_APP_FEAST_FEATURE_SERVER_URL;
    } else {
      process.env.REACT_APP_FEAST_FEATURE_SERVER_URL = previousFeatureServerUrl;
    }

    fs.rmSync(outputDir, { recursive: true, force: true });
  }
}, 60000);
