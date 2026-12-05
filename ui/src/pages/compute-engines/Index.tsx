import React, { useState } from "react";
import { Route, Routes, useNavigate, useParams } from "react-router-dom";

import {
  EuiPageTemplate,
  EuiLoadingSpinner,
  EuiFlexGroup,
  EuiFlexItem,
  EuiStat,
  EuiSpacer,
  EuiPanel,
  EuiHorizontalRule,
  EuiTitle,
  EuiText,
  EuiBadge,
  EuiBasicTable,
  EuiDescriptionList,
  EuiDescriptionListTitle,
  EuiDescriptionListDescription,
  EuiHealth,
  EuiFilterGroup,
  EuiFilterButton,
  EuiCallOut,
  CriteriaWithPagination,
  Pagination,
} from "@elastic/eui";

import { ComputeEngineIcon } from "../../graphics/ComputeEngineIcon";
import { useMatchExact, useMatchSubpath } from "../../hooks/useMatchSubpath";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import {
  useLoadComputeEngine,
  useLoadMaterializationJobs,
  FeatureViewEngineInfo,
  MaterializationJobCounts,
  MaterializationJobStatus,
} from "../../queries/useLoadComputeEngine";
import EuiCustomLink from "../../components/EuiCustomLink";

interface MaterializationJobRow {
  id: string;
  featureView: string;
  status: MaterializationJobStatus;
  rangeStart: string;
  rangeEnd: string;
}

function formatRange(iso: string | null | undefined): string {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleString();
  } catch {
    return iso;
  }
}

const statusColorMap: Record<string, string> = {
  SUCCEEDED: "success",
  RUNNING: "primary",
  ERROR: "danger",
  WAITING: "subdued",
};

const OverviewTab = ({
  engineInfo,
  featureViewInfos,
  projectName,
}: {
  engineInfo: any;
  featureViewInfos: FeatureViewEngineInfo[];
  projectName: string | undefined;
}) => {
  const materializedCount = featureViewInfos.filter(
    (fv) => fv.lastMaterialized,
  ).length;
  const overrideCount = featureViewInfos.filter((fv) => fv.hasOverride).length;

  const fvColumns = [
    {
      name: "Feature View",
      field: "name",
      sortable: true,
      render: (name: string) => (
        <EuiCustomLink to={`/p/${projectName}/feature-view/${name}`}>
          {name}
        </EuiCustomLink>
      ),
    },
    {
      name: "Type",
      field: "type",
      sortable: true,
      render: (type: string) => <EuiBadge color="hollow">{type}</EuiBadge>,
    },
    {
      name: "Online",
      field: "online",
      render: (online: boolean) => (
        <EuiHealth color={online ? "success" : "subdued"}>
          {online ? "Yes" : "No"}
        </EuiHealth>
      ),
    },
    {
      name: "Last Materialized",
      field: "lastMaterialized",
      render: (val: string | undefined) => {
        if (!val)
          return (
            <EuiText size="s" color="subdued">
              Never
            </EuiText>
          );
        try {
          return new Date(val).toLocaleString();
        } catch {
          return val;
        }
      },
    },
    {
      name: "Engine Override",
      field: "hasOverride",
      render: (hasOverride: boolean, item: any) => {
        if (!hasOverride) {
          return (
            <EuiText size="s" color="subdued">
              None
            </EuiText>
          );
        }
        const keys = item.overrides ? Object.keys(item.overrides) : [];
        return (
          <EuiBadge color="primary">
            {keys.length > 0 ? keys.join(", ") : "Custom"}
          </EuiBadge>
        );
      },
    },
  ];

  return (
    <React.Fragment>
      <EuiFlexGroup>
        <EuiFlexItem>
          <EuiStat
            title={engineInfo?.engineType || "local"}
            description="Engine Type"
            titleSize="s"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(featureViewInfos.length)}
            description="Feature Views"
            titleSize="s"
            titleColor="primary"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(materializedCount)}
            description="Materialized"
            titleSize="s"
            titleColor="success"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(overrideCount)}
            description="With Overrides"
            titleSize="s"
          />
        </EuiFlexItem>
      </EuiFlexGroup>

      <EuiSpacer size="l" />

      <EuiPanel hasBorder={true} hasShadow={false}>
        <EuiTitle size="xs">
          <h3>Engine Configuration</h3>
        </EuiTitle>
        <EuiHorizontalRule margin="xs" />
        <EuiDescriptionList>
          <EuiDescriptionListTitle>Type</EuiDescriptionListTitle>
          <EuiDescriptionListDescription>
            <EuiBadge color="primary">
              {engineInfo?.engineType || "local"}
            </EuiBadge>
          </EuiDescriptionListDescription>

          <EuiDescriptionListTitle>Class</EuiDescriptionListTitle>
          <EuiDescriptionListDescription>
            {engineInfo?.engineClass || "LocalComputeEngine"}
          </EuiDescriptionListDescription>
        </EuiDescriptionList>

        {engineInfo?.config &&
          Object.entries(engineInfo.config).filter(
            ([key, value]) => key !== "type" && value != null && value !== "",
          ).length > 0 && (
            <>
              <EuiSpacer size="m" />
              <EuiTitle size="xxs">
                <h4>Parameters</h4>
              </EuiTitle>
              <EuiHorizontalRule margin="xs" />
              <EuiDescriptionList>
                {Object.entries(engineInfo.config)
                  .filter(
                    ([key, value]) =>
                      key !== "type" && value != null && value !== "",
                  )
                  .map(([key, value]) => (
                    <React.Fragment key={key}>
                      <EuiDescriptionListTitle>{key}</EuiDescriptionListTitle>
                      <EuiDescriptionListDescription>
                        {typeof value === "object"
                          ? JSON.stringify(value, null, 2)
                          : String(value)}
                      </EuiDescriptionListDescription>
                    </React.Fragment>
                  ))}
              </EuiDescriptionList>
            </>
          )}
      </EuiPanel>

      <EuiSpacer size="l" />

      <EuiTitle size="xs">
        <h3>Feature Views Using This Engine</h3>
      </EuiTitle>
      <EuiSpacer size="s" />
      {featureViewInfos.length > 0 ? (
        <EuiBasicTable
          columns={fvColumns}
          items={featureViewInfos}
          rowProps={(item: any) => ({
            "data-test-subj": `row-${item.name}`,
          })}
        />
      ) : (
        <EuiText size="s" color="subdued">
          No feature views found in this project.
        </EuiText>
      )}
    </React.Fragment>
  );
};

const JobsTab = ({
  engineInfo,
  projectName,
}: {
  engineInfo: any;
  projectName: string | undefined;
}) => {
  const [statusFilter, setStatusFilter] = useState<string | null>(null);
  const [pageIndex, setPageIndex] = useState(0);
  const [pageSize, setPageSize] = useState(50);

  const { data, isLoading } = useLoadMaterializationJobs(projectName, {
    page: pageIndex + 1,
    limit: pageSize,
    status: statusFilter,
  });

  const emptyCounts: MaterializationJobCounts = {
    SUCCEEDED: 0,
    RUNNING: 0,
    ERROR: 0,
    WAITING: 0,
  };
  const counts = data?.counts ?? emptyCounts;
  const overallTotal =
    counts.SUCCEEDED + counts.RUNNING + counts.ERROR + counts.WAITING;
  const totalItemCount = data?.pagination?.total ?? 0;

  const items: MaterializationJobRow[] = (data?.jobs ?? []).map((job) => ({
    id: job.id,
    featureView: job.featureView,
    status: job.status,
    rangeStart: formatRange(job.startTime),
    rangeEnd: formatRange(job.endTime),
  }));

  // Status filtering and page size are driven server-side, so reset to the
  // first page whenever the active status filter changes.
  const onStatusFilter = (next: string | null) => {
    setStatusFilter(next);
    setPageIndex(0);
  };

  const onTableChange = ({
    page,
  }: CriteriaWithPagination<MaterializationJobRow>) => {
    if (page) {
      setPageIndex(page.index);
      setPageSize(page.size);
    }
  };

  const pagination: Pagination = {
    pageIndex,
    pageSize,
    totalItemCount,
    pageSizeOptions: [20, 50, 100],
  };

  const columns = [
    {
      name: "Job ID",
      field: "id",
      render: (id: string) => (
        <EuiText size="xs">
          <code>{id}</code>
        </EuiText>
      ),
    },
    {
      name: "Feature View",
      field: "featureView",
      render: (name: string) => (
        <EuiCustomLink to={`/p/${projectName}/feature-view/${name}`}>
          {name}
        </EuiCustomLink>
      ),
    },
    {
      name: "Engine",
      field: "id",
      render: () => (
        <EuiBadge color="hollow">{engineInfo?.engineType || "local"}</EuiBadge>
      ),
    },
    {
      name: "Status",
      field: "status",
      render: (status: string) => (
        <EuiHealth color={statusColorMap[status] || "subdued"}>
          {status}
        </EuiHealth>
      ),
    },
    {
      name: "Range Start",
      field: "rangeStart",
    },
    {
      name: "Range End",
      field: "rangeEnd",
    },
  ];

  return (
    <React.Fragment>
      <EuiFlexGroup>
        <EuiFlexItem>
          <EuiStat
            title={String(overallTotal)}
            description="Total Jobs"
            titleSize="s"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(counts.SUCCEEDED)}
            description="Succeeded"
            titleSize="s"
            titleColor="success"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(counts.RUNNING)}
            description="Running"
            titleSize="s"
            titleColor="primary"
          />
        </EuiFlexItem>
        <EuiFlexItem>
          <EuiStat
            title={String(counts.ERROR)}
            description="Failed"
            titleSize="s"
            titleColor="danger"
          />
        </EuiFlexItem>
      </EuiFlexGroup>

      <EuiSpacer size="l" />

      <EuiFlexGroup alignItems="center">
        <EuiFlexItem grow={false}>
          <EuiTitle size="xxs">
            <h4>Filter by Status</h4>
          </EuiTitle>
        </EuiFlexItem>
        <EuiFlexItem grow={false}>
          <EuiFilterGroup>
            <EuiFilterButton
              hasActiveFilters={statusFilter === null}
              onClick={() => onStatusFilter(null)}
            >
              All
            </EuiFilterButton>
            <EuiFilterButton
              hasActiveFilters={statusFilter === "SUCCEEDED"}
              onClick={() =>
                onStatusFilter(
                  statusFilter === "SUCCEEDED" ? null : "SUCCEEDED",
                )
              }
              numFilters={counts.SUCCEEDED}
            >
              Succeeded
            </EuiFilterButton>
            <EuiFilterButton
              hasActiveFilters={statusFilter === "RUNNING"}
              onClick={() =>
                onStatusFilter(statusFilter === "RUNNING" ? null : "RUNNING")
              }
              numFilters={counts.RUNNING}
            >
              Running
            </EuiFilterButton>
            <EuiFilterButton
              hasActiveFilters={statusFilter === "ERROR"}
              onClick={() =>
                onStatusFilter(statusFilter === "ERROR" ? null : "ERROR")
              }
              numFilters={counts.ERROR}
            >
              Failed
            </EuiFilterButton>
          </EuiFilterGroup>
        </EuiFlexItem>
      </EuiFlexGroup>

      <EuiSpacer size="m" />

      {isLoading && !data ? (
        <EuiLoadingSpinner size="m" />
      ) : totalItemCount > 0 ? (
        <EuiBasicTable
          columns={columns}
          items={items}
          pagination={pagination}
          onChange={onTableChange}
          rowProps={(item: MaterializationJobRow) => ({
            "data-test-subj": `row-${item.id}`,
          })}
        />
      ) : (
        <EuiText size="s" color="subdued">
          {overallTotal === 0
            ? "No materialization jobs found. Run 'feast materialize' to create jobs."
            : "No jobs match the selected filter."}
        </EuiText>
      )}
    </React.Fragment>
  );
};

const Index = () => {
  const { projectName } = useParams();
  const navigate = useNavigate();

  const {
    isLoading,
    isSuccess,
    isError,
    isPermissionDenied,
    engineInfo,
    featureViewInfos,
  } = useLoadComputeEngine(projectName);

  useDocumentTitle(`Compute & Jobs | Feast`);

  return (
    <EuiPageTemplate panelled>
      <EuiPageTemplate.Header
        restrictWidth
        iconType={ComputeEngineIcon}
        pageTitle="Compute & Jobs"
        description={
          projectName !== "all"
            ? "Compute engine configuration and jobs history"
            : "Compute engines and jobs across all projects"
        }
        tabs={[
          {
            label: "Overview",
            isSelected: useMatchExact(""),
            onClick: () => navigate(""),
          },
          {
            label: "Jobs",
            isSelected: useMatchSubpath("jobs"),
            onClick: () => navigate("jobs"),
          },
        ]}
      />
      <EuiPageTemplate.Section>
        {isLoading && (
          <p>
            <EuiLoadingSpinner size="m" /> Loading
          </p>
        )}
        {isPermissionDenied && (
          <EuiCallOut title="Permission denied" color="warning" iconType="lock">
            <p>You do not have permission to view compute engines.</p>
          </EuiCallOut>
        )}
        {isError && !isPermissionDenied && (
          <p>We encountered an error while loading.</p>
        )}
        {isSuccess && (
          <Routes>
            <Route
              path="/"
              element={
                <OverviewTab
                  engineInfo={engineInfo}
                  featureViewInfos={featureViewInfos}
                  projectName={projectName}
                />
              }
            />
            <Route
              path="jobs"
              element={
                <JobsTab engineInfo={engineInfo} projectName={projectName} />
              }
            />
          </Routes>
        )}
      </EuiPageTemplate.Section>
    </EuiPageTemplate>
  );
};

export default Index;
