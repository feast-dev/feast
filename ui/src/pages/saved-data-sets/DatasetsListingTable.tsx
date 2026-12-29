import React from "react";
import { EuiBasicTable, EuiBadge } from "@elastic/eui";
import EuiCustomLink from "../../components/EuiCustomLink";
import { useParams } from "react-router-dom";
import { assetTypeBadgeLabel, getCatalogFields } from "./catalogFields";

interface DatasetsListingTableProps {
  datasets: any[];
}

function detectStorageType(dataset: any): string {
  const storage = dataset?.spec?.storage;
  if (!storage) return "—";
  if (storage.fileStorage) return "File";
  if (storage.bigqueryStorage) return "BigQuery";
  if (storage.snowflakeStorage) return "Snowflake";
  if (storage.redshiftStorage) return "Redshift";
  if (storage.sparkStorage) return "Spark";
  if (storage.trinoStorage) return "Trino";
  if (storage.athenaStorage) return "Athena";
  if (storage.customStorage) return "Custom";
  return "—";
}

const DatasetsListingTable = ({ datasets }: DatasetsListingTableProps) => {
  const { projectName } = useParams();

  const columns = [
    {
      name: "Name",
      field: "spec.name",
      sortable: true,
      render: (name: string, item: any) => {
        const itemProject = item.project || item.spec?.project || projectName;
        return (
          <EuiCustomLink to={`/p/${itemProject}/data-set/${name}`}>
            <strong>{name}</strong>
          </EuiCustomLink>
        );
      },
    },
    {
      name: "Namespace",
      render: (item: any) => {
        const ns = item.spec?.namespace;
        return ns ? (
          <EuiBadge color="primary">{ns}</EuiBadge>
        ) : (
          <span style={{ color: "#98A2B3" }}>—</span>
        );
      },
      width: "140px",
    },
    {
      name: "Collection",
      render: (item: any) => {
        const col = item.spec?.collection;
        return col ? (
          <EuiBadge color="accent">{col}</EuiBadge>
        ) : (
          <span style={{ color: "#98A2B3" }}>—</span>
        );
      },
      width: "140px",
    },
    {
      name: "Asset Type",
      render: (item: any) => {
        const { assetType } = getCatalogFields(item);
        return assetType ? (
          <EuiBadge color="hollow">{assetTypeBadgeLabel(assetType)}</EuiBadge>
        ) : (
          <span style={{ color: "#98A2B3" }}>—</span>
        );
      },
      width: "130px",
    },
    {
      name: "Format",
      render: (item: any) => {
        const { format } = getCatalogFields(item);
        return format ? (
          <EuiBadge color="default">{format}</EuiBadge>
        ) : (
          <span style={{ color: "#98A2B3" }}>—</span>
        );
      },
      width: "100px",
    },
    {
      name: "Labels",
      render: (item: any) => {
        const { labels } = getCatalogFields(item);
        if (labels.length === 0)
          return <span style={{ color: "#98A2B3" }}>—</span>;
        return (
          <>
            {labels.slice(0, 3).map((label) => (
              <EuiBadge key={label} color="warning" style={{ marginRight: 4 }}>
                {label}
              </EuiBadge>
            ))}
          </>
        );
      },
      width: "160px",
    },
    {
      name: "Description",
      render: (item: any) => {
        const desc = item.spec?.description;
        return desc ? (
          <span style={{ fontSize: 13 }}>
            {desc.length > 50 ? desc.slice(0, 50) + "…" : desc}
          </span>
        ) : (
          <span style={{ color: "#98A2B3" }}>—</span>
        );
      },
      width: "200px",
    },
    {
      name: "Features",
      render: (item: any) => (item.spec?.features || []).length,
      width: "90px",
    },
    {
      name: "Retrieval Keys",
      render: (item: any) =>
        (item.spec?.joinKeys || item.spec?.join_keys || []).length,
      width: "90px",
    },
    {
      name: "Storage",
      render: (item: any) => (
        <EuiBadge color="hollow">{detectStorageType(item)}</EuiBadge>
      ),
      width: "120px",
    },
    {
      name: "Data Source",
      render: (item: any) => {
        const dsList: string[] = item.spec?.dataSources || [];
        if (dsList.length === 0) return "—";
        const itemProject = item.project || item.spec?.project || projectName;
        return (
          <>
            {dsList.map((dsName, idx) => (
              <span key={dsName}>
                {idx > 0 && ", "}
                <EuiCustomLink to={`/p/${itemProject}/data-source/${dsName}`}>
                  {dsName}
                </EuiCustomLink>
              </span>
            ))}
          </>
        );
      },
    },
    {
      name: "Feature Service",
      render: (item: any) =>
        item.spec?.featureServiceName || item.spec?.feature_service_name || "—",
    },
    {
      name: "Created",
      render: (item: any) => {
        const ts = item.meta?.createdTimestamp || item.meta?.created_timestamp;
        if (!ts) return "—";
        try {
          return new Date(ts).toLocaleDateString("en-US", {
            month: "short",
            day: "numeric",
            year: "numeric",
          });
        } catch {
          return "—";
        }
      },
      width: "140px",
    },
  ];

  const getRowProps = (item: any) => {
    return {
      "data-test-subj": `row-${item.spec?.name}`,
    };
  };

  return (
    <EuiBasicTable columns={columns} items={datasets} rowProps={getRowProps} />
  );
};

export default DatasetsListingTable;
