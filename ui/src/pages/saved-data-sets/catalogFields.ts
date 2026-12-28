/** Helpers for SavedDataset catalog-compatible fields (asset_type, format, …). */

export type CatalogFields = {
  assetType: string;
  format: string;
  uuid: string;
  displayName: string;
  metadataLocation: string;
  labels: string[];
};

function asString(value: unknown): string {
  return typeof value === "string" ? value : "";
}

function asStringList(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value.filter(
    (v): v is string => typeof v === "string" && v.length > 0,
  );
}

/** Read catalog fields from a SavedDataset REST/proto JSON object. */
export function getCatalogFields(dataset: any): CatalogFields {
  const spec = dataset?.spec || dataset || {};
  return {
    assetType: asString(spec.assetType || spec.asset_type),
    format: asString(spec.format),
    uuid: asString(spec.uuid),
    displayName: asString(spec.displayName || spec.display_name),
    metadataLocation: asString(spec.metadataLocation || spec.metadata_location),
    labels: asStringList(spec.labels),
  };
}

export function assetTypeBadgeLabel(assetType: string): string {
  if (!assetType) return "";
  if (assetType === "feature_retrieval") return "feature retrieval";
  return assetType;
}

/** Path help when auth expects project-scoped destinations. */
export function projectScopedPathHelp(projectName?: string): string {
  const project = projectName || "{project}";
  return (
    `When the registry server has auth enabled, file and object-store paths ` +
    `must stay under the project prefix (e.g. ${project}/data/….parquet or ` +
    `s3://bucket/${project}/…).`
  );
}

export function projectScopedFilePlaceholder(projectName?: string): string {
  const project = projectName || "{project}";
  return `s3://my-bucket/${project}/datasets/training_v1.parquet`;
}
