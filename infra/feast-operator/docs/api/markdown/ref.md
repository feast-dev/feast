# API Reference

## Packages
- [feast.dev/v1](#feastdevv1)


## feast.dev/v1

Package v1 contains API Schema definitions for the v1 API group

### Resource Types
- [FeatureStore](#featurestore)



#### AuthzConfig



AuthzConfig defines the authorization settings for the deployed Feast services.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `kubernetes` _[KubernetesAuthz](#kubernetesauthz)_ |  |
| `oidc` _[OidcAuthz](#oidcauthz)_ |  |
| `noAuth` _boolean_ | NoAuth explicitly disables authentication and authorization.
When set to true, Feast services run without any auth checks.
Use only for development or testing environments. |


#### AutoscalingConfig



AutoscalingConfig defines HPA settings for the FeatureStore deployment.

_Appears in:_
- [ScalingConfig](#scalingconfig)

| Field | Description |
| --- | --- |
| `minReplicas` _integer_ | MinReplicas is the lower limit for the number of replicas. Defaults to 1. |
| `maxReplicas` _integer_ | MaxReplicas is the upper limit for the number of replicas. Required. |
| `metrics` _[MetricSpec](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#metricspec-v2-autoscaling) array_ | Metrics contains the specifications for which to use to calculate the desired replica count.
If not set, defaults to 80% CPU utilization. |
| `behavior` _[HorizontalPodAutoscalerBehavior](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#horizontalpodautoscalerbehavior-v2-autoscaling)_ | Behavior configures the scaling behavior of the target. |


#### BatchEngineConfig



BatchEngineConfig defines the batch compute engine configuration.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `configMapRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Reference to a ConfigMap containing the batch engine configuration.
The ConfigMap should contain YAML-formatted config with 'type' and engine-specific fields. |
| `configMapKey` _string_ | Key name in the ConfigMap. Defaults to "config" if not specified. |


#### ContainerConfigs



ContainerConfigs k8s container settings for the server

_Appears in:_
- [CronJobContainerConfigs](#cronjobcontainerconfigs)
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [RegistryServerConfigs](#registryserverconfigs)
- [ServerConfigs](#serverconfigs)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |


#### CronJobContainerConfigs



CronJobContainerConfigs k8s container settings for the CronJob

_Appears in:_
- [FeastCronJob](#feastcronjob)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |
| `commands` _string array_ | Array of commands to be executed (in order) against a Feature Store deployment.
Defaults to "feast apply" & "feast materialize-incremental $(date -u +'%Y-%m-%dT%H:%M:%S')" |


#### DataQualityMonitoringConfig



DataQualityMonitoringConfig defines the Data Quality Monitoring configuration.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `autoBaseline` _boolean_ | AutoBaseline controls whether baseline distribution is computed automatically on feast apply. Defaults to true. |


#### DefaultCtrConfigs



DefaultCtrConfigs k8s container settings that are applied by default

_Appears in:_
- [ContainerConfigs](#containerconfigs)
- [CronJobContainerConfigs](#cronjobcontainerconfigs)
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [RegistryServerConfigs](#registryserverconfigs)
- [ServerConfigs](#serverconfigs)

| Field | Description |
| --- | --- |
| `image` _string_ |  |


#### FeastCronJob



FeastCronJob defines a CronJob to execute against a Feature Store deployment.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `annotations` _object (keys:string, values:string)_ | Annotations to be added to the CronJob metadata. |
| `jobSpec` _[JobSpec](#jobspec)_ | Specification of the desired behavior of a job. |
| `containerConfigs` _[CronJobContainerConfigs](#cronjobcontainerconfigs)_ |  |
| `schedule` _string_ | The schedule in Cron format, see https://en.wikipedia.org/wiki/Cron. |
| `timeZone` _string_ | The time zone name for the given schedule, see https://en.wikipedia.org/wiki/List_of_tz_database_time_zones.
If not specified, this will default to the time zone of the kube-controller-manager process.
The set of valid time zone names and the time zone offset is loaded from the system-wide time zone
database by the API server during CronJob validation and the controller manager during execution.
If no system-wide time zone database can be found a bundled version of the database is used instead.
If the time zone name becomes invalid during the lifetime of a CronJob or due to a change in host
configuration, the controller will stop creating new new Jobs and will create a system event with the
reason UnknownTimeZone.
More information can be found in https://kubernetes.io/docs/concepts/workloads/controllers/cron-jobs/#time-zones |
| `startingDeadlineSeconds` _integer_ | Optional deadline in seconds for starting the job if it misses scheduled
time for any reason.  Missed jobs executions will be counted as failed ones. |
| `concurrencyPolicy` _[ConcurrencyPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#concurrencypolicy-v1-batch)_ | Specifies how to treat concurrent executions of a Job.
Valid values are:

- "Allow" (default): allows CronJobs to run concurrently;
- "Forbid": forbids concurrent runs, skipping next run if previous run hasn't finished yet;
- "Replace": cancels currently running job and replaces it with a new one |
| `suspend` _boolean_ | This flag tells the controller to suspend subsequent executions, it does
not apply to already started executions. |
| `successfulJobsHistoryLimit` _integer_ | The number of successful finished jobs to retain. Value must be non-negative integer. |
| `failedJobsHistoryLimit` _integer_ | The number of failed finished jobs to retain. Value must be non-negative integer. |


#### FeastInitOptions



FeastInitOptions defines how to run a `feast init`.

_Appears in:_
- [FeastProjectDir](#feastprojectdir)

| Field | Description |
| --- | --- |
| `minimal` _boolean_ |  |
| `template` _string_ | Template for the created project |


#### FeastPackagedOptions



FeastPackagedOptions describes a feature repository packaged in a feature server image.

_Appears in:_
- [FeastProjectDir](#feastprojectdir)

| Field | Description |
| --- | --- |
| `image` _string_ | Image containing the packaged feature repository. When set, this image is used by the
repository initialization and feast apply containers and as the default service image.
When omitted, the operator's configured feature server image is used. |
| `featureRepoPath` _string_ | FeatureRepoPath is the canonical absolute path to the feature repository in the image. |


#### FeastProjectDir



FeastProjectDir defines how to create the feast project directory.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `git` _[GitCloneOptions](#gitcloneoptions)_ |  |
| `init` _[FeastInitOptions](#feastinitoptions)_ |  |
| `packaged` _[FeastPackagedOptions](#feastpackagedoptions)_ |  |


#### FeatureStore



FeatureStore is the Schema for the featurestores API



| Field | Description |
| --- | --- |
| `apiVersion` _string_ | `feast.dev/v1`
| `kind` _string_ | `FeatureStore`
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |
| `spec` _[FeatureStoreSpec](#featurestorespec)_ |  |
| `status` _[FeatureStoreStatus](#featurestorestatus)_ |  |


#### FeatureStoreRef



FeatureStoreRef defines which existing FeatureStore's registry should be used

_Appears in:_
- [RemoteRegistryConfig](#remoteregistryconfig)

| Field | Description |
| --- | --- |
| `name` _string_ | Name of the FeatureStore |
| `namespace` _string_ | Namespace of the FeatureStore |


#### FeatureStoreServices



FeatureStoreServices defines the desired feast services. An ephemeral onlineStore feature server is deployed by default.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `offlineStore` _[OfflineStore](#offlinestore)_ |  |
| `onlineStore` _[OnlineStore](#onlinestore)_ |  |
| `registry` _[Registry](#registry)_ |  |
| `ui` _[ServerConfigs](#serverconfigs)_ | Creates a UI server container |
| `mcpServer` _[McpServerConfig](#mcpserverconfig)_ | McpServer deploys a standalone Feast MCP (Model Context Protocol) server container (`feast mcp`). It is separate from the embedded MCP of services.onlineStore.serving.mcp and services.registry.local.server.mcp. |
| `deploymentStrategy` _[DeploymentStrategy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#deploymentstrategy-v1-apps)_ |  |
| `securityContext` _[PodSecurityContext](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#podsecuritycontext-v1-core)_ |  |
| `podAnnotations` _object (keys:string, values:string)_ | PodAnnotations are annotations to be applied to the Deployment's PodTemplate metadata.
This enables annotation-driven integrations like OpenTelemetry auto-instrumentation,
Istio sidecar injection, Vault agent injection, etc. |
| `disableInitContainers` _boolean_ | Disable the 'feast repo initialization' initContainer |
| `initImage` _string_ | InitImage overrides the image for init containers (feast-init, feast-apply, feast-pip-install).
Resolution order: InitImage → FeastProjectDir.Packaged.Image → RELATED_IMAGE_FEATURE_SERVER → DefaultImage. |
| `initContainerConfigs` _[InitContainerConfigs](#initcontainerconfigs)_ | InitContainerConfigs applies shared env/envFrom to feast-init, feast-apply, and feast-pip-install.
Per-source env still wins on name conflict: feastProjectDir.git.env, server env (feast-apply),
and runtime.pythonPackages.env (feast-pip-install). |
| `runFeastApplyOnInit` _boolean_ | Runs feast apply on pod start to populate the registry. Defaults to true. Ignored when DisableInitContainers is true. |
| `runtime` _[RuntimeConfig](#runtimeconfig)_ | Runtime installs runtime dependencies into FeatureStore pods at startup (see RuntimeConfig). |
| `volumes` _[Volume](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volume-v1-core) array_ | Volumes specifies the volumes to mount in the FeatureStore deployment. A corresponding `VolumeMount` should be added to whichever feast service(s) require access to said volume(s). |
| `scaling` _[ScalingConfig](#scalingconfig)_ | Scaling configures horizontal scaling for the FeatureStore deployment (e.g. HPA autoscaling).
For static replicas, use spec.replicas instead. |
| `podDisruptionBudgets` _[PDBConfig](#pdbconfig)_ | PodDisruptionBudgets configures a PodDisruptionBudget for the FeatureStore deployment.
Only created when scaling is enabled (replicas > 1 or autoscaling). |
| `topologySpreadConstraints` _[TopologySpreadConstraint](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#topologyspreadconstraint-v1-core) array_ | TopologySpreadConstraints defines how pods are spread across topology domains.
When scaling is enabled and this is not set, the operator auto-injects a soft
zone-spread constraint (whenUnsatisfiable: ScheduleAnyway).
Set to an empty array to disable auto-injection. |
| `affinity` _[Affinity](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#affinity-v1-core)_ | Affinity defines the pod scheduling constraints for the FeatureStore deployment.
When scaling is enabled and this is not set, the operator auto-injects a soft
pod anti-affinity rule to prefer spreading pods across nodes. |
| `tolerations` _[Toleration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#toleration-v1-core) array_ | Tolerations are applied to the FeatureStore deployment pods, allowing them to
be scheduled onto nodes with matching taints. |
| `nodeSelector` _object (keys:string, values:string)_ | NodeSelector is a selector which must be true for the FeatureStore deployment
pods to fit on a node. This selector must match a node's labels for the pod to
be scheduled on that node. |
| `resourceClaims` _[PodResourceClaim](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#podresourceclaim-v1-core) array_ | ResourceClaims defines which ResourceClaims must be allocated
and reserved before the Pod is allowed to start. The resources
will be made available to those containers which consume them
by name. |


#### FeatureStoreSpec



FeatureStoreSpec defines the desired state of FeatureStore

_Appears in:_
- [FeatureStore](#featurestore)
- [FeatureStoreStatus](#featurestorestatus)

| Field | Description |
| --- | --- |
| `feastProject` _string_ | FeastProject is the Feast project id. This can be any alphanumeric string with underscores and hyphens, but it cannot start with an underscore or hyphen. Required. |
| `feastProjectDir` _[FeastProjectDir](#feastprojectdir)_ |  |
| `services` _[FeatureStoreServices](#featurestoreservices)_ |  |
| `authz` _[AuthzConfig](#authzconfig)_ |  |
| `cronJob` _[FeastCronJob](#feastcronjob)_ |  |
| `batchEngine` _[BatchEngineConfig](#batchengineconfig)_ |  |
| `dataQualityMonitoring` _[DataQualityMonitoringConfig](#dataqualitymonitoringconfig)_ | DataQualityMonitoring configures Data Quality Monitoring behaviour. |
| `replicas` _integer_ | Replicas is the desired number of pod replicas. Used by the scale sub-resource.
Mutually exclusive with services.scaling.autoscaling. |
| `materialization` _[MaterializationConfig](#materializationconfig)_ | Materialization controls feature materialization behavior (batch size, pull strategy).
Written into feature_store.yaml for all service pods. |
| `openlineage` _[OpenLineageConfig](#openlineageconfig)_ | OpenLineage enables OpenLineage data lineage tracking for Feast operations.
Written into feature_store.yaml for all service pods. |
| `mlflow` _[MlflowConfig](#mlflowconfig)_ | Mlflow enables MLflow experiment tracking integration for Feast.
Written into feature_store.yaml for all service pods and the client ConfigMap.
When omitted and a cluster MLflow instance is detected, defaults to enabled
with the discovered tracking URI. |


#### FeatureStoreStatus



FeatureStoreStatus defines the observed state of FeatureStore

_Appears in:_
- [FeatureStore](#featurestore)

| Field | Description |
| --- | --- |
| `applied` _[FeatureStoreSpec](#featurestorespec)_ | Shows the currently applied feast configuration, including any pertinent defaults |
| `clientConfigMap` _string_ | ConfigMap in this namespace containing a client `feature_store.yaml` for this feast deployment |
| `cronJob` _string_ | CronJob in this namespace for this feast deployment |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#condition-v1-meta) array_ |  |
| `feastVersion` _string_ |  |
| `phase` _string_ |  |
| `serviceHostnames` _[ServiceHostnames](#servicehostnames)_ |  |
| `replicas` _integer_ | Replicas is the current number of ready pod replicas (used by the scale sub-resource). |
| `selector` _string_ | Selector is the label selector for pods managed by the FeatureStore deployment (used by the scale sub-resource). |
| `scalingStatus` _[ScalingStatus](#scalingstatus)_ | ScalingStatus reports the current scaling state of the FeatureStore deployment. |


#### GitCloneOptions



GitCloneOptions describes how a clone should be performed.

_Appears in:_
- [FeastProjectDir](#feastprojectdir)

| Field | Description |
| --- | --- |
| `url` _string_ | The repository URL to clone from. |
| `ref` _string_ | Reference to a branch / tag / commit |
| `configs` _object (keys:string, values:string)_ | Configs passed to git via `-c`
e.g. http.sslVerify: 'false'
OR 'url."https://api:\${TOKEN}@github.com/".insteadOf': 'https://github.com/' |
| `featureRepoPath` _string_ | FeatureRepoPath is the relative path to the feature repo subdirectory. Default is 'feature_repo'. |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |


#### InitContainerConfigs



InitContainerConfigs configures env for FeatureStore init containers
(feast-init, feast-apply, feast-pip-install).

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core) array_ | Env is environment variables applied to feast-init, feast-apply, and feast-pip-install. |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core) array_ | EnvFrom sources environment variables for those init containers. |


#### JobSpec



JobSpec describes how the job execution will look like.

_Appears in:_
- [FeastCronJob](#feastcronjob)

| Field | Description |
| --- | --- |
| `podTemplateAnnotations` _object (keys:string, values:string)_ | PodTemplateAnnotations are annotations to be applied to the CronJob's PodTemplate
metadata. This is separate from the CronJob-level annotations and must be
set explicitly by users if they want annotations on the PodTemplate. |
| `parallelism` _integer_ | Specifies the maximum desired number of pods the job should
run at any given time. The actual number of pods running in steady state will
be less than this number when ((.spec.completions - .status.successful) < .spec.parallelism),
i.e. when the work left to do is less than max parallelism.
More info: https://kubernetes.io/docs/concepts/workloads/controllers/jobs-run-to-completion/ |
| `completions` _integer_ | Specifies the desired number of successfully finished pods the
job should be run with.  Setting to null means that the success of any
pod signals the success of all pods, and allows parallelism to have any positive
value.  Setting to 1 means that parallelism is limited to 1 and the success of that
pod signals the success of the job.
More info: https://kubernetes.io/docs/concepts/workloads/controllers/jobs-run-to-completion/ |
| `activeDeadlineSeconds` _integer_ | Specifies the duration in seconds relative to the startTime that the job
may be continuously active before the system tries to terminate it; value
must be positive integer. If a Job is suspended (at creation or through an
update), this timer will effectively be stopped and reset when the Job is
resumed again. |
| `podFailurePolicy` _[PodFailurePolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#podfailurepolicy-v1-batch)_ | Specifies the policy of handling failed pods. In particular, it allows to
specify the set of actions and conditions which need to be
satisfied to take the associated action.
If empty, the default behaviour applies - the counter of failed pods,
represented by the jobs's .status.failed field, is incremented and it is
checked against the backoffLimit. This field cannot be used in combination
with restartPolicy=OnFailure.

This field is beta-level. It can be used when the `JobPodFailurePolicy`
feature gate is enabled (enabled by default). |
| `backoffLimit` _integer_ | Specifies the number of retries before marking this job failed. |
| `backoffLimitPerIndex` _integer_ | Specifies the limit for the number of retries within an
index before marking this index as failed. When enabled the number of
failures per index is kept in the pod's
batch.kubernetes.io/job-index-failure-count annotation. It can only
be set when Job's completionMode=Indexed, and the Pod's restart
policy is Never. The field is immutable.
This field is beta-level. It can be used when the `JobBackoffLimitPerIndex`
feature gate is enabled (enabled by default). |
| `maxFailedIndexes` _integer_ | Specifies the maximal number of failed indexes before marking the Job as
failed, when backoffLimitPerIndex is set. Once the number of failed
indexes exceeds this number the entire Job is marked as Failed and its
execution is terminated. When left as null the job continues execution of
all of its indexes and is marked with the `Complete` Job condition.
It can only be specified when backoffLimitPerIndex is set.
It can be null or up to completions. It is required and must be
less than or equal to 10^4 when is completions greater than 10^5.
This field is beta-level. It can be used when the `JobBackoffLimitPerIndex`
feature gate is enabled (enabled by default). |
| `ttlSecondsAfterFinished` _integer_ | ttlSecondsAfterFinished limits the lifetime of a Job that has finished
execution (either Complete or Failed). If this field is set,
ttlSecondsAfterFinished after the Job finishes, it is eligible to be
automatically deleted. When the Job is being deleted, its lifecycle
guarantees (e.g. finalizers) will be honored. If this field is unset,
the Job won't be automatically deleted. If this field is set to zero,
the Job becomes eligible to be deleted immediately after it finishes. |
| `completionMode` _[CompletionMode](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#completionmode-v1-batch)_ | completionMode specifies how Pod completions are tracked. It can be
`NonIndexed` (default) or `Indexed`.

`NonIndexed` means that the Job is considered complete when there have
been .spec.completions successfully completed Pods. Each Pod completion is
homologous to each other.

`Indexed` means that the Pods of a
Job get an associated completion index from 0 to (.spec.completions - 1),
available in the annotation batch.kubernetes.io/job-completion-index.
The Job is considered complete when there is one successfully completed Pod
for each index.
When value is `Indexed`, .spec.completions must be specified and
`.spec.parallelism` must be less than or equal to 10^5.
In addition, The Pod name takes the form
`$(job-name)-$(index)-$(random-string)`,
the Pod hostname takes the form `$(job-name)-$(index)`.

More completion modes can be added in the future.
If the Job controller observes a mode that it doesn't recognize, which
is possible during upgrades due to version skew, the controller
skips updates for the Job. |
| `suspend` _boolean_ | suspend specifies whether the Job controller should create Pods or not. If
a Job is created with suspend set to true, no Pods are created by the Job
controller. If a Job is suspended after creation (i.e. the flag goes from
false to true), the Job controller will delete all active Pods associated
with this Job. Users must design their workload to gracefully handle this.
Suspending a Job will reset the StartTime field of the Job, effectively
resetting the ActiveDeadlineSeconds timer too. |
| `podReplacementPolicy` _[PodReplacementPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#podreplacementpolicy-v1-batch)_ | podReplacementPolicy specifies when to create replacement Pods.
Possible values are:
- TerminatingOrFailed means that we recreate pods
  when they are terminating (has a metadata.deletionTimestamp) or failed.
- Failed means to wait until a previously created Pod is fully terminated (has phase
  Failed or Succeeded) before creating a replacement Pod.

When using podFailurePolicy, Failed is the the only allowed value.
TerminatingOrFailed and Failed are allowed values when podFailurePolicy is not in use.
This is an beta field. To use this, enable the JobPodReplacementPolicy feature toggle.
This is on by default. |


#### KubernetesAuthz



KubernetesAuthz provides a way to define the authorization settings using Kubernetes RBAC resources.
https://kubernetes.io/docs/reference/access-authn-authz/rbac/

_Appears in:_
- [AuthzConfig](#authzconfig)

| Field | Description |
| --- | --- |
| `roles` _string array_ | The Kubernetes RBAC roles to be deployed in the same namespace of the FeatureStore.
Roles are managed by the operator and created with an empty list of rules.
See the Feast permission model at https://docs.feast.dev/getting-started/concepts/permission
The feature store admin is not obligated to manage roles using the Feast operator, roles can be managed independently.
This configuration option is only providing a way to automate this procedure.
Important note: the operator cannot ensure that these roles will match the ones used in the configured Feast permissions. |


#### LineageServerConfig



LineageServerConfig defines the separate lineage server Deployment.

_Appears in:_
- [OpenLineageConsumerConfig](#openlineageconsumerconfig)

| Field | Description |
| --- | --- |
| `server` _[ServerConfigs](#serverconfigs)_ | Server configuration (image, resources, env, TLS, etc.). |
| `replicas` _integer_ | Replicas for the lineage Deployment. Default 1. |


#### LocalRegistryConfig



LocalRegistryConfig configures the registry service

_Appears in:_
- [Registry](#registry)

| Field | Description |
| --- | --- |
| `server` _[RegistryServerConfigs](#registryserverconfigs)_ | Creates a registry server container |
| `persistence` _[RegistryPersistence](#registrypersistence)_ |  |


#### MaterializationConfig



MaterializationConfig controls feature materialization behavior written into feature_store.yaml.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `onlineWriteBatchSize` _integer_ | Number of rows per batch when writing to the online store during materialization.
Prevents OOM for large feature views. Supported engines: local, spark, ray.
If unset, all rows are written in a single batch. |
| `extraConfig` _object (keys:string, values:string)_ | ExtraConfig passes additional materialization key-value settings inline into
feature_store.yaml. |


#### McpConfig



McpConfig enables MCP (Model Context Protocol) server support in the feature server.
When this field is set on ServingConfig, the feature server type is switched to "mcp".

_Appears in:_
- [RegistryServerConfigs](#registryserverconfigs)
- [ServingConfig](#servingconfig)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable the MCP server. |
| `serverName` _string_ | MCP server name for identification. Defaults to "feast-mcp-server". |
| `serverVersion` _string_ | MCP server version string. Defaults to "1.0.0". |
| `transport` _string_ | MCP transport protocol. |


#### McpServerConfig



McpServerConfig configures a standalone Feast MCP server container (the `feast mcp` command).
The server proxies to the online feature server and/or REST registry server. Its
transport, upstream URLs, authentication and observability are read from a feast_mcp.yaml
config file supplied via a ConfigMap. The operator owns the container's bind host and port
(used for the generated Service) and its server TLS. The container image defaults to the
shared feature-server image (which already includes `feast mcp` via the `minimal` extra).

When `tls` is set, or by default on OpenShift (using a service serving certificate), the
operator mounts the TLS secret and passes `--tls-cert`/`--tls-key` to `feast mcp`, so the
server, Service and probes all use HTTPS. Set `tls.disable: true` to opt out on OpenShift.

NOTE: the following embedded ServerConfigs fields are ignored for mcpServer:
`metrics` and `workerConfigs`.
To run multiple gunicorn workers, set `server.workers` in the feast_mcp.yaml ConfigMap.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |
| `tls` _[TlsConfigs](#tlsconfigs)_ |  |
| `logLevel` _string_ | LogLevel sets the logging level for the server
Allowed values: "debug", "info", "warning", "error", "critical". |
| `metrics` _boolean_ | Metrics exposes Prometheus-compatible metrics for the Feast server when enabled. |
| `dualStack` _boolean_ | DualStack binds the server to the IPv6 wildcard address instead of 0.0.0.0,
which serves both IPv6 and IPv4 clients on Linux. Enable it on IPv6-only or dual-stack clusters.
Unset or false binds 0.0.0.0 (IPv4 only) for every server that takes a host flag, including the registry's REST server. |
| `volumeMounts` _[VolumeMount](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volumemount-v1-core) array_ | VolumeMounts defines the list of volumes that should be mounted into the feast container.
This allows attaching persistent storage, config files, secrets, or other resources
required by the Feast components. Ensure that each volume mount has a corresponding
volume definition in the Volumes field. |
| `workerConfigs` _[WorkerConfigs](#workerconfigs)_ | WorkerConfigs defines the worker configuration for the Feast server.
These options are primarily used for production deployments to optimize performance. |
| `config` _[McpServerConfigSource](#mcpserverconfigsource)_ | Config references a ConfigMap holding the feast_mcp.yaml file passed to `feast mcp --config`. Its transport must be http, streamable-http or sse, because the stdio default cannot serve the Service. If omitted, the operator passes `--transport http` unless FEAST_MCP_TRANSPORT is set in env. |


#### McpServerConfigSource



McpServerConfigSource references a ConfigMap key holding the feast_mcp.yaml content.

_Appears in:_
- [McpServerConfig](#mcpserverconfig)

| Field | Description |
| --- | --- |
| `configMapRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | ConfigMapRef is a reference to a ConfigMap in the same namespace containing the MCP config. |
| `configMapKey` _string_ | ConfigMapKey is the key in the ConfigMap holding the feast_mcp.yaml content. |


#### MlflowConfig



MlflowConfig enables MLflow experiment tracking integration for Feast.
When enabled, feature retrieval metadata is automatically logged to MLflow runs
and the Feast UI displays lineage from feature views to registered models.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable MLflow integration. |
| `trackingUri` _string_ | MLflow tracking server URI. When omitted, the operator auto-discovers
from the cluster MLflow CR (status.address.url). Falls back to
MLFLOW_TRACKING_URI env var on pods. |
| `uiUrl` _string_ | Browser-reachable MLflow UI URL used for hyperlinks in Feast UI lineage.
When omitted, the operator auto-discovers from the MLflow CR status.url
(the external gateway route). Falls back to MLFLOW_UI_URL env var, then
to trackingUri. Only needed when the tracking URI is cluster-internal. |
| `autoLog` _boolean_ | Automatically log feature metadata on every retrieval inside an active MLflow run.
Defaults to true when enabled. |
| `autoLogEntityDf` _boolean_ | Save entity DataFrame as MLflow artifact on historical retrieval.
Defaults to false. |
| `entityDfMaxRows` _integer_ | Maximum number of entity DataFrame rows to save as an MLflow artifact.
DataFrames exceeding this limit are skipped. Defaults to 100000. |
| `logOperations` _boolean_ | Log feast apply and materialize operations to a separate MLflow experiment.
Defaults to false. |
| `opsExperimentSuffix` _string_ | Suffix appended to the project name for the operations experiment.
Defaults to "-feast-ops". |
| `trackingAuth` _string_ | Authentication method used by Feast pods when calling the MLflow tracking
server. Common values: "kubernetes-namespaced" (token-based, default on
OpenShift AI), "basic", "bearer", or "" (no auth for local/dev).
Defaults to "kubernetes-namespaced". |
| `extraConfig` _object (keys:string, values:string)_ | ExtraConfig holds additional MLflow key-value settings written inline into
the mlflow block of feature_store.yaml. Boolean and integer string values
are coerced to native YAML types. Keys must be valid Feast MlflowConfig
YAML field names. |


#### OfflinePushBatchingConfig



OfflinePushBatchingConfig controls batching of writes to the offline store via the /push endpoint.
Recommended for high-throughput push workloads (streaming pipelines, IoT) to prevent OOM.

_Appears in:_
- [ServingConfig](#servingconfig)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable offline push batching. |
| `batchSize` _integer_ | Maximum number of rows per offline write batch. |
| `batchIntervalSeconds` _integer_ | Seconds between batch flushes to the offline store. |


#### OfflineServerConfigs



OfflineServerConfigs creates a remote offline server for the feast service, with specified container configurations.

_Appears in:_
- [OfflineStore](#offlinestore)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |
| `tls` _[TlsConfigs](#tlsconfigs)_ |  |
| `logLevel` _string_ | LogLevel sets the logging level for the server
Allowed values: "debug", "info", "warning", "error", "critical". |
| `metrics` _boolean_ | Metrics exposes Prometheus-compatible metrics for the Feast server when enabled. |
| `dualStack` _boolean_ | DualStack binds the server to the IPv6 wildcard address instead of 0.0.0.0,
which serves both IPv6 and IPv4 clients on Linux. Enable it on IPv6-only or dual-stack clusters.
Unset or false binds 0.0.0.0 (IPv4 only) for every server that takes a host flag, including the registry's REST server. |
| `volumeMounts` _[VolumeMount](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volumemount-v1-core) array_ | VolumeMounts defines the list of volumes that should be mounted into the feast container.
This allows attaching persistent storage, config files, secrets, or other resources
required by the Feast components. Ensure that each volume mount has a corresponding
volume definition in the Volumes field. |
| `workerConfigs` _[WorkerConfigs](#workerconfigs)_ | WorkerConfigs defines the worker configuration for the Feast server.
These options are primarily used for production deployments to optimize performance. |
| `enableSqlEntityDf` _boolean_ | EnableSqlEntityDf allows clients to pass a SQL-string entity_df to the offline
server's get_historical_features API. The query runs under the offline store's
own credentials and is not restricted to the requested feature views' sources,
so it is disabled by default. When enabled, its use additionally requires an
admin-level (project UPDATE) permission at request time. |


#### OfflineStore



OfflineStore configures the offline store service

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `server` _[OfflineServerConfigs](#offlineserverconfigs)_ | Creates a remote offline server container |
| `persistence` _[OfflineStorePersistence](#offlinestorepersistence)_ |  |


#### OfflineStoreDBStorePersistence



OfflineStoreDBStorePersistence configures the DB store persistence for the offline store service

_Appears in:_
- [OfflineStorePersistence](#offlinestorepersistence)

| Field | Description |
| --- | --- |
| `type` _string_ | Type of the persistence type you want to use. |
| `secretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Data store parameters should be placed as-is from the "feature_store.yaml" under the secret key. "registry_type" & "type" fields should be removed. |
| `secretKeyName` _string_ | By default, the selected store "type" is used as the SecretKeyName |


#### OfflineStoreFilePersistence



OfflineStoreFilePersistence configures the file-based persistence for the offline store service

_Appears in:_
- [OfflineStorePersistence](#offlinestorepersistence)

| Field | Description |
| --- | --- |
| `type` _string_ |  |
| `pvc` _[PvcConfig](#pvcconfig)_ |  |


#### OfflineStorePersistence



OfflineStorePersistence configures the persistence settings for the offline store service

_Appears in:_
- [OfflineStore](#offlinestore)

| Field | Description |
| --- | --- |
| `file` _[OfflineStoreFilePersistence](#offlinestorefilepersistence)_ |  |
| `store` _[OfflineStoreDBStorePersistence](#offlinestoredbstorepersistence)_ |  |


#### OidcAuthz



OidcAuthz defines the authorization settings for deployments using an Open ID Connect identity provider.
https://auth0.com/docs/authenticate/protocols/openid-connect-protocol

_Appears in:_
- [AuthzConfig](#authzconfig)

| Field | Description |
| --- | --- |
| `issuerUrl` _string_ | OIDC issuer URL. The operator appends /.well-known/openid-configuration to derive the discovery endpoint. |
| `secretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Secret with OIDC properties (auth_discovery_url, client_id, client_secret). issuerUrl takes precedence. |
| `secretKeyName` _string_ | Key in the Secret containing all OIDC properties as a YAML value. If unset, each key is a property. |
| `tokenEnvVar` _string_ | Env var name for client pods to read an OIDC token from. Sets token_env_var in client config. |
| `verifySSL` _boolean_ | Verify SSL certificates for the OIDC provider. Defaults to true. |
| `caCertConfigMap` _[OidcCACertConfigMap](#oidccacertconfigmap)_ | ConfigMap with the CA certificate for self-signed OIDC providers. Auto-detected on RHOAI/ODH. |
| `jwksCacheLifespanSeconds` _integer_ | Seconds the servers reuse the provider's fetched JWK set before refetching. Defaults to 300.
Also bounds how long a key the provider revoked keeps validating tokens, so lower it if the
provider rotates or revokes aggressively, at the cost of more JWKS fetches. |
| `jwksRequestTimeoutSeconds` _integer_ | Seconds before a JWKS fetch times out. Defaults to 10. The fetch happens inline on the request
path, so an unresponsive provider blocks serving for at most this long. |


#### OidcCACertConfigMap



OidcCACertConfigMap references a ConfigMap containing a CA certificate for OIDC provider TLS.

_Appears in:_
- [OidcAuthz](#oidcauthz)

| Field | Description |
| --- | --- |
| `name` _string_ | ConfigMap name. |
| `key` _string_ | Key in the ConfigMap holding the PEM certificate. Defaults to "ca-bundle.crt". |


#### OnlineStore



OnlineStore configures the online store service

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `server` _[ServerConfigs](#serverconfigs)_ | Creates a feature server container |
| `persistence` _[OnlineStorePersistence](#onlinestorepersistence)_ |  |
| `serving` _[ServingConfig](#servingconfig)_ | Serving configures the Feast feature_server section written into feature_store.yaml for the online serve pod.
Controls metrics granularity, offline push batching, and MCP. |
| `disabled` _boolean_ | Disabled skips deploying the online store service entirely, including its
serving pod and persistence. Omitting the online store block, or setting
this to false, deploys the online store with defaults as before. |


#### OnlineStoreDBStorePersistence



OnlineStoreDBStorePersistence configures the DB store persistence for the online store service

_Appears in:_
- [OnlineStorePersistence](#onlinestorepersistence)

| Field | Description |
| --- | --- |
| `type` _string_ | Type of the persistence type you want to use. |
| `secretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Data store parameters should be placed as-is from the "feature_store.yaml" under the secret key. "registry_type" & "type" fields should be removed. |
| `secretKeyName` _string_ | By default, the selected store "type" is used as the SecretKeyName |


#### OnlineStoreFilePersistence



OnlineStoreFilePersistence configures the file-based persistence for the online store service

_Appears in:_
- [OnlineStorePersistence](#onlinestorepersistence)

| Field | Description |
| --- | --- |
| `path` _string_ |  |
| `pvc` _[PvcConfig](#pvcconfig)_ |  |


#### OnlineStorePersistence



OnlineStorePersistence configures the persistence settings for the online store service

_Appears in:_
- [OnlineStore](#onlinestore)

| Field | Description |
| --- | --- |
| `file` _[OnlineStoreFilePersistence](#onlinestorefilepersistence)_ |  |
| `store` _[OnlineStoreDBStorePersistence](#onlinestoredbstorepersistence)_ |  |


#### OpenLineageConfig



OpenLineageConfig enables OpenLineage data lineage tracking for Feast operations.
Lineage events are emitted during feast apply and materialization when enabled.

_Appears in:_
- [FeatureStoreSpec](#featurestorespec)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable OpenLineage integration. |
| `transportType` _string_ | Transport type for lineage events. |
| `transportUrl` _string_ | URL for HTTP transport (e.g. http://feast-example-lineage:6580). Required when transportType is "http". |
| `transportEndpoint` _string_ | API endpoint path appended to transportUrl. Defaults to "api/v1/lineage". |
| `apiKeySecretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Reference to a Secret containing the key "api_key" for lineage server authentication. |
| `extraConfig` _object (keys:string, values:string)_ | ExtraConfig holds additional OpenLineage key-value settings written inline into
the openlineage block of feature_store.yaml alongside the typed fields above.
Use this for non-core settings (e.g. namespace, producer, emit_on_apply,
emit_on_materialize) and transport-specific options (e.g. kafka
bootstrap_servers, topic; file path). Boolean values ("true"/"false") and
integer values are automatically coerced to their native YAML types.
Keys must be valid Feast OpenLineageConfig YAML field names. |
| `consumer` _[OpenLineageConsumerConfig](#openlineageconsumerconfig)_ | Consumer configures the OpenLineage consumer (event receiver) that enables
Feast to receive and display lineage from external producers (Airflow, Spark, dbt, etc.). |


#### OpenLineageConsumerConfig



OpenLineageConsumerConfig configures the OpenLineage consumer (event receiver).
When enabled, the Feast REST server exposes POST /api/v1/lineage to receive
OpenLineage events from any producer, storing them for visualization in the Feast UI.

_Appears in:_
- [OpenLineageConfig](#openlineageconfig)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable the OpenLineage consumer. |
| `storeType` _string_ | StoreType is the storage backend for lineage events. Currently only "sql" is supported. |
| `connectionStringSecretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Reference to a Secret containing the key "connection_string" for a separate
lineage database. If omitted, the SQL registry database is reused. |
| `apiKeySecretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Reference to a Secret containing the key "api_key" that producers must
provide in the X-API-Key header when sending events. |
| `namespaceMapping` _object (keys:string, values:string)_ | NamespaceMapping maps OpenLineage namespaces to Feast projects for
RBAC-based filtering of lineage data in the UI. |
| `retentionDays` _integer_ | RetentionDays is the number of days to retain OpenLineage events and runs.
Events older than this are automatically pruned. Set to 0 to disable pruning. |
| `retentionCheckIntervalHours` _integer_ | RetentionCheckIntervalHours is how often the background pruning task runs, in hours. |
| `lineageServer` _[LineageServerConfig](#lineageserverconfig)_ | LineageServer enables a separate Deployment for the OpenLineage consumer.
When set, the consumer is removed from the UI/registry Pod and runs
independently with its own scaling. The Feast producer transport is
auto-configured to send events to the lineage Service. |


#### OptionalCtrConfigs



OptionalCtrConfigs k8s container settings that are optional

_Appears in:_
- [ContainerConfigs](#containerconfigs)
- [CronJobContainerConfigs](#cronjobcontainerconfigs)
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [RegistryServerConfigs](#registryserverconfigs)
- [ServerConfigs](#serverconfigs)

| Field | Description |
| --- | --- |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |


#### PDBConfig



PDBConfig configures a PodDisruptionBudget for the FeatureStore deployment.
Exactly one of minAvailable or maxUnavailable must be set.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `minAvailable` _[IntOrString](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#intorstring-intstr-util)_ | MinAvailable specifies the minimum number/percentage of pods that must remain available.
Mutually exclusive with maxUnavailable. |
| `maxUnavailable` _[IntOrString](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#intorstring-intstr-util)_ | MaxUnavailable specifies the maximum number/percentage of pods that can be unavailable.
Mutually exclusive with minAvailable. |


#### PvcConfig



PvcConfig defines the settings for a persistent file store based on PVCs.
We can refer to an existing PVC using the `Ref` field, or create a new one using the `Create` field.

_Appears in:_
- [OfflineStoreFilePersistence](#offlinestorefilepersistence)
- [OnlineStoreFilePersistence](#onlinestorefilepersistence)
- [RegistryFilePersistence](#registryfilepersistence)

| Field | Description |
| --- | --- |
| `ref` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Reference to an existing field |
| `create` _[PvcCreate](#pvccreate)_ | Settings for creating a new PVC |
| `mountPath` _string_ | MountPath within the container at which the volume should be mounted.
Must start by "/" and cannot contain ':'. |


#### PvcCreate



PvcCreate defines the immutable settings to create a new PVC mounted at the given path.
The PVC name is the same as the associated deployment & feast service name.

_Appears in:_
- [PvcConfig](#pvcconfig)

| Field | Description |
| --- | --- |
| `accessModes` _[PersistentVolumeAccessMode](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#persistentvolumeaccessmode-v1-core) array_ | AccessModes k8s persistent volume access modes. Defaults to ["ReadWriteOnce"]. |
| `storageClassName` _string_ | StorageClassName is the name of an existing StorageClass to which this persistent volume belongs. Empty value
means that this volume does not belong to any StorageClass and the cluster default will be used. |
| `resources` _[VolumeResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volumeresourcerequirements-v1-core)_ | Resources describes the storage resource requirements for a volume.
Default requested storage size depends on the associated service:
- 10Gi for offline store
- 5Gi for online store
- 5Gi for registry |


#### PythonPackagesConfig



PythonPackagesConfig configures pip package installation at FeatureStore pod start.

_Appears in:_
- [RuntimeConfig](#runtimeconfig)

| Field | Description |
| --- | --- |
| `packages` _string array_ | Packages is the list of pip requirements to install (PEP 508 / pip requirement strings).
Entries must not start with "-" so they cannot be interpreted as installer options. |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core) array_ | Env is environment variables for the feast-pip-install init container. |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core) array_ | EnvFrom sources environment variables for the feast-pip-install init container. |


#### Registry



Registry configures the registry service. One selection is required. Local is the default setting.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `local` _[LocalRegistryConfig](#localregistryconfig)_ |  |
| `remote` _[RemoteRegistryConfig](#remoteregistryconfig)_ |  |


#### RegistryDBStorePersistence



RegistryDBStorePersistence configures the DB store persistence for the registry service

_Appears in:_
- [RegistryPersistence](#registrypersistence)

| Field | Description |
| --- | --- |
| `type` _string_ | Type of the persistence type you want to use. |
| `secretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | Data store parameters should be placed as-is from the "feature_store.yaml" under the secret key. "registry_type" & "type" fields should be removed. |
| `secretKeyName` _string_ | By default, the selected store "type" is used as the SecretKeyName |


#### RegistryFilePersistence



RegistryFilePersistence configures the file-based persistence for the registry service

_Appears in:_
- [RegistryPersistence](#registrypersistence)

| Field | Description |
| --- | --- |
| `path` _string_ |  |
| `pvc` _[PvcConfig](#pvcconfig)_ |  |
| `s3_additional_kwargs` _map[string]string_ |  |
| `cache_ttl_seconds` _integer_ | CacheTTLSeconds defines the TTL (in seconds) for the registry cache. |
| `cache_mode` _string_ | CacheMode defines the registry cache update strategy.
Allowed values are "sync" and "thread". |


#### RegistryPersistence



RegistryPersistence configures the persistence settings for the registry service

_Appears in:_
- [LocalRegistryConfig](#localregistryconfig)

| Field | Description |
| --- | --- |
| `file` _[RegistryFilePersistence](#registryfilepersistence)_ |  |
| `store` _[RegistryDBStorePersistence](#registrydbstorepersistence)_ |  |


#### RegistryServerConfigs



RegistryServerConfigs creates a registry server for the feast service, with specified container configurations.

_Appears in:_
- [LocalRegistryConfig](#localregistryconfig)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |
| `tls` _[TlsConfigs](#tlsconfigs)_ |  |
| `logLevel` _string_ | LogLevel sets the logging level for the server
Allowed values: "debug", "info", "warning", "error", "critical". |
| `metrics` _boolean_ | Metrics exposes Prometheus-compatible metrics for the Feast server when enabled. |
| `dualStack` _boolean_ | DualStack binds the server to the IPv6 wildcard address instead of 0.0.0.0,
which serves both IPv6 and IPv4 clients on Linux. Enable it on IPv6-only or dual-stack clusters.
Unset or false binds 0.0.0.0 (IPv4 only) for every server that takes a host flag, including the registry's REST server. |
| `volumeMounts` _[VolumeMount](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volumemount-v1-core) array_ | VolumeMounts defines the list of volumes that should be mounted into the feast container.
This allows attaching persistent storage, config files, secrets, or other resources
required by the Feast components. Ensure that each volume mount has a corresponding
volume definition in the Volumes field. |
| `workerConfigs` _[WorkerConfigs](#workerconfigs)_ | WorkerConfigs defines the worker configuration for the Feast server.
These options are primarily used for production deployments to optimize performance. |
| `restAPI` _boolean_ | Enable REST API registry server. |
| `grpc` _boolean_ | Enable gRPC registry server. Defaults to true if unset. |
| `mcp` _[McpConfig](#mcpconfig)_ | Mcp enables MCP (Model Context Protocol) on the REST registry server.
Requires restAPI to be true. Reuses the same McpConfig struct as the online store. |


#### RemoteRegistryConfig



RemoteRegistryConfig points to a remote feast registry server. When set, the operator will not deploy a registry for this FeatureStore CR.
Instead, this FeatureStore CR's online/offline services will use a remote registry. One selection is required.

_Appears in:_
- [Registry](#registry)

| Field | Description |
| --- | --- |
| `hostname` _string_ | Host address of the remote registry service - <domain>:<port>, e.g. `registry.<namespace>.svc.cluster.local:80` |
| `feastRef` _[FeatureStoreRef](#featurestoreref)_ | Reference to an existing `FeatureStore` CR in the same k8s cluster. |
| `tls` _[TlsRemoteRegistryConfigs](#tlsremoteregistryconfigs)_ |  |


#### RuntimeConfig



RuntimeConfig configures runtime dependency installation for FeatureStore pods.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `pythonPackages` _[PythonPackagesConfig](#pythonpackagesconfig)_ | PythonPackages installs pip packages at pod start onto PYTHONPATH. |


#### ScalingConfig



ScalingConfig configures horizontal scaling for the FeatureStore deployment.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)

| Field | Description |
| --- | --- |
| `autoscaling` _[AutoscalingConfig](#autoscalingconfig)_ | Autoscaling configures a HorizontalPodAutoscaler for the FeatureStore deployment.
Mutually exclusive with spec.replicas. |


#### ScalingStatus



ScalingStatus reports the observed scaling state.

_Appears in:_
- [FeatureStoreStatus](#featurestorestatus)

| Field | Description |
| --- | --- |
| `currentReplicas` _integer_ | CurrentReplicas is the current number of pod replicas. |
| `desiredReplicas` _integer_ | DesiredReplicas is the desired number of pod replicas. |


#### SecretKeyNames



SecretKeyNames defines the secret key names for the TLS key and cert.

_Appears in:_
- [TlsConfigs](#tlsconfigs)

| Field | Description |
| --- | --- |
| `tlsCrt` _string_ | defaults to "tls.crt" |
| `tlsKey` _string_ | defaults to "tls.key" |


#### ServerConfigs



ServerConfigs creates a server for the feast service, with specified container configurations.

_Appears in:_
- [FeatureStoreServices](#featurestoreservices)
- [LineageServerConfig](#lineageserverconfig)
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [OnlineStore](#onlinestore)
- [RegistryServerConfigs](#registryserverconfigs)

| Field | Description |
| --- | --- |
| `image` _string_ |  |
| `env` _[EnvVar](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envvar-v1-core)_ |  |
| `envFrom` _[EnvFromSource](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#envfromsource-v1-core)_ |  |
| `imagePullPolicy` _[PullPolicy](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#pullpolicy-v1-core)_ |  |
| `resources` _[ResourceRequirements](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#resourcerequirements-v1-core)_ |  |
| `nodeSelector` _map[string]string_ |  |
| `tls` _[TlsConfigs](#tlsconfigs)_ |  |
| `logLevel` _string_ | LogLevel sets the logging level for the server
Allowed values: "debug", "info", "warning", "error", "critical". |
| `metrics` _boolean_ | Metrics exposes Prometheus-compatible metrics for the Feast server when enabled. |
| `dualStack` _boolean_ | DualStack binds the server to the IPv6 wildcard address instead of 0.0.0.0,
which serves both IPv6 and IPv4 clients on Linux. Enable it on IPv6-only or dual-stack clusters.
Unset or false binds 0.0.0.0 (IPv4 only) for every server that takes a host flag, including the registry's REST server. |
| `volumeMounts` _[VolumeMount](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#volumemount-v1-core) array_ | VolumeMounts defines the list of volumes that should be mounted into the feast container.
This allows attaching persistent storage, config files, secrets, or other resources
required by the Feast components. Ensure that each volume mount has a corresponding
volume definition in the Volumes field. |
| `workerConfigs` _[WorkerConfigs](#workerconfigs)_ | WorkerConfigs defines the worker configuration for the Feast server.
These options are primarily used for production deployments to optimize performance. |


#### ServiceHostnames



ServiceHostnames defines the service hostnames in the format of <domain>:<port>, e.g. example.svc.cluster.local:80

_Appears in:_
- [FeatureStoreStatus](#featurestorestatus)

| Field | Description |
| --- | --- |
| `offlineStore` _string_ |  |
| `onlineStore` _string_ |  |
| `registry` _string_ |  |
| `registryRest` _string_ |  |
| `ui` _string_ |  |
| `lineage` _string_ |  |
| `mcpServer` _string_ |  |


#### ServingConfig



ServingConfig configures the feature_server section of the generated feature_store.yaml.
When Mcp is set, the feature server type is switched to "mcp"; otherwise "local" is used.

_Appears in:_
- [OnlineStore](#onlinestore)

| Field | Description |
| --- | --- |
| `metrics` _[ServingMetricsConfig](#servingmetricsconfig)_ | Metrics configures per-category Prometheus metrics for the feature server.
Coexists with the server.metrics bool flag — both can be set simultaneously. |
| `offlinePushBatching` _[OfflinePushBatchingConfig](#offlinepushbatchingconfig)_ | OfflinePushBatching batches writes to the offline store via the /push endpoint. |
| `mcp` _[McpConfig](#mcpconfig)_ | Mcp enables MCP (Model Context Protocol) server support. When set, feature server type is "mcp". |


#### ServingMetricsConfig



ServingMetricsConfig controls per-category Prometheus metrics for the feature server.
Setting Enabled to true activates the metrics HTTP server on port 8000.
All metric categories default to true when enabled; use Categories to selectively disable them.

_Appears in:_
- [ServingConfig](#servingconfig)

| Field | Description |
| --- | --- |
| `enabled` _boolean_ | Enable the Prometheus metrics endpoint on port 8000. |
| `categories` _object (keys:string, values:boolean)_ | Categories selectively enables or disables individual Feast metric categories.
Keys are Feast MetricsConfig field names (e.g. "resource", "request",
"online_features", "push", "materialization", "freshness"). Omitted keys
default to true when metrics is enabled. |


#### TlsConfigs



TlsConfigs configures server TLS for a feast service. in an openshift cluster, this is configured by default using service serving certificates.

_Appears in:_
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [RegistryServerConfigs](#registryserverconfigs)
- [ServerConfigs](#serverconfigs)

| Field | Description |
| --- | --- |
| `secretRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | references the local k8s secret where the TLS key and cert reside |
| `secretKeyNames` _[SecretKeyNames](#secretkeynames)_ |  |
| `disable` _boolean_ | will disable TLS for the feast service. useful in an openshift cluster, for example, where TLS is configured by default |


#### TlsRemoteRegistryConfigs



TlsRemoteRegistryConfigs configures client TLS for a remote feast registry. in an openshift cluster, this is configured by default when the remote feast registry is using service serving certificates.

_Appears in:_
- [RemoteRegistryConfig](#remoteregistryconfig)

| Field | Description |
| --- | --- |
| `configMapRef` _[LocalObjectReference](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.30/#localobjectreference-v1-core)_ | references the local k8s configmap where the TLS cert resides |
| `certName` _string_ | defines the configmap key name for the client TLS cert. |


#### WorkerConfigs



WorkerConfigs defines the worker configuration for Feast servers.
These settings control gunicorn worker processes for production deployments.

_Appears in:_
- [McpServerConfig](#mcpserverconfig)
- [OfflineServerConfigs](#offlineserverconfigs)
- [RegistryServerConfigs](#registryserverconfigs)
- [ServerConfigs](#serverconfigs)

| Field | Description |
| --- | --- |
| `workers` _integer_ | Workers is the number of worker processes. Use -1 to auto-calculate based on CPU cores (2 * CPU + 1).
Defaults to 1 if not specified. |
| `workerConnections` _integer_ | WorkerConnections is the maximum number of simultaneous clients per worker process.
Defaults to 1000. |
| `maxRequests` _integer_ | MaxRequests is the maximum number of requests a worker will process before restarting.
This helps prevent memory leaks. Defaults to 1000. |
| `maxRequestsJitter` _integer_ | MaxRequestsJitter is the maximum jitter to add to max-requests to prevent
thundering herd effect on worker restart. Defaults to 50. |
| `keepAliveTimeout` _integer_ | KeepAliveTimeout is the timeout for keep-alive connections in seconds.
Defaults to 30. |
| `registryTTLSeconds` _integer_ | RegistryTTLSeconds is the number of seconds after which the registry is refreshed.
Higher values reduce refresh overhead but increase staleness. Defaults to 60. |


