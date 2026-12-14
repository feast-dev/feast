import { useContext } from "react";
import { useQuery } from "react-query";
import RegistryPathContext from "../contexts/RegistryPathContext";
import { useDataMode } from "../contexts/DataModeContext";
import restFetch, { RestApiError } from "./restApiClient";

export interface ComputeEngineConfig {
  type: string;
  [key: string]: any;
}

export interface ComputeEngineInfo {
  engineType: string;
  engineClass: string;
  config: ComputeEngineConfig;
  featureViewCount: number;
}

export interface FeatureViewEngineInfo {
  name: string;
  type: string;
  online: boolean;
  lastMaterialized?: string;
  hasOverride: boolean;
  overrides?: Record<string, any>;
  // Feature view lifecycle state, e.g. "MATERIALIZING" while a run is in progress.
  state?: string;
  // Number of saved materialization intervals. The full list is intentionally
  // not shipped here (it can be tens of thousands per view); the paginated
  // /materialization_jobs endpoint serves the per-interval detail.
  materializationIntervalCount: number;
}

export type MaterializationJobStatus =
  "SUCCEEDED" | "RUNNING" | "ERROR" | "WAITING";

export interface MaterializationJob {
  id: string;
  featureView: string;
  status: MaterializationJobStatus;
  startTime?: string | null;
  endTime?: string | null;
}

export interface MaterializationJobCounts {
  SUCCEEDED: number;
  RUNNING: number;
  ERROR: number;
  WAITING: number;
}

export interface MaterializationJobsResponse {
  jobs: MaterializationJob[];
  counts: MaterializationJobCounts;
  pagination: { page: number; limit: number; total: number };
}

const ENGINE_TYPE_TO_CLASS: Record<string, string> = {
  local: "LocalComputeEngine",
  "spark.engine": "SparkComputeEngine",
  "ray.engine": "RayComputeEngine",
  "flink.engine": "FlinkComputeEngine",
  "snowflake.engine": "SnowflakeComputeEngine",
  lambda: "LambdaComputeEngine",
  k8s: "KubernetesComputeEngine",
};

function extractFeatureViewInfos(featureViews: any[]): FeatureViewEngineInfo[] {
  return featureViews.map((fv: any) => ({
    name: fv.name,
    type: fv.type || "Batch",
    online: fv.online ?? true,
    lastMaterialized: fv.lastMaterialized,
    hasOverride: fv.hasOverride ?? false,
    overrides: fv.overrides,
    state: fv.state ?? undefined,
    materializationIntervalCount: fv.materializationIntervalCount ?? 0,
  }));
}

export function useLoadComputeEngine(projectName?: string) {
  const registryUrl = useContext(RegistryPathContext);
  const { fetchOptions } = useDataMode();

  const enginePath =
    projectName && projectName !== "all"
      ? `/compute_engines?project=${encodeURIComponent(projectName)}`
      : "/compute_engines/all?limit=100";

  const engineQuery = useQuery<any, Error>(
    ["rest", "compute-engine", registryUrl, projectName || "all"],
    () => restFetch<any>(registryUrl, enginePath, fetchOptions),
    {
      enabled: !!registryUrl,
      staleTime: 30_000,
      retry: (failureCount, error) => {
        if (error instanceof RestApiError && error.status === 403) return false;
        return failureCount < 3;
      },
    },
  );

  const isPermissionDenied =
    engineQuery.isError &&
    engineQuery.error instanceof RestApiError &&
    engineQuery.error.status === 403;

  let engineInfo: ComputeEngineInfo | null = null;
  let featureViewInfos: FeatureViewEngineInfo[] = [];

  if (engineQuery.isSuccess && engineQuery.data) {
    const engine = engineQuery.data.engine || engineQuery.data.engines?.[0];
    if (engine) {
      engineInfo = {
        engineType: engine.engineType || "local",
        engineClass:
          engine.engineClass ||
          ENGINE_TYPE_TO_CLASS[engine.engineType] ||
          "LocalComputeEngine",
        config: engine.config || { type: engine.engineType || "local" },
        featureViewCount: engine.featureViewCount || 0,
      };
    }

    const rawFvs = engineQuery.data.featureViews || [];
    featureViewInfos = extractFeatureViewInfos(rawFvs);
  }

  if (!engineInfo) {
    engineInfo = {
      engineType: "local",
      engineClass: "LocalComputeEngine",
      config: { type: "local" },
      featureViewCount: featureViewInfos.length,
    };
  }

  return {
    isLoading: engineQuery.isLoading,
    isSuccess: engineQuery.isSuccess,
    isError: engineQuery.isError,
    isPermissionDenied,
    engineInfo,
    featureViewInfos,
  };
}

/**
 * Loads a single page of materialization jobs from the paginated
 * ``/materialization_jobs`` endpoint. ``page`` is 1-indexed to match the REST
 * contract; callers that drive an EuiBasicTable pass ``pageIndex + 1``.
 */
export function useLoadMaterializationJobs(
  projectName: string | undefined,
  options: { page: number; limit: number; status?: string | null },
) {
  const registryUrl = useContext(RegistryPathContext);
  const { fetchOptions } = useDataMode();

  const params = new URLSearchParams();
  params.set("project", projectName || "");
  params.set("page", String(options.page));
  params.set("limit", String(options.limit));
  if (options.status) {
    params.set("status", options.status);
  }

  return useQuery<MaterializationJobsResponse, Error>(
    [
      "rest",
      "materialization-jobs",
      registryUrl,
      projectName || "all",
      options.page,
      options.limit,
      options.status || "",
    ],
    () =>
      restFetch<MaterializationJobsResponse>(
        registryUrl,
        `/materialization_jobs?${params.toString()}`,
        fetchOptions,
      ),
    {
      enabled: !!registryUrl && !!projectName && projectName !== "all",
      keepPreviousData: true,
    },
  );
}
