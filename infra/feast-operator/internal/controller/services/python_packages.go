/*
Copyright 2024 Feast Community.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package services

import (
	"fmt"
	"strings"

	feastdevv1 "github.com/feast-dev/feast/infra/feast-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
)

const (
	feastPipInstallContainerName = "feast-pip-install"
	pythonPackagesVolumeName     = "feast-python-packages"
	pythonPackagesMountPath      = "/opt/feast/user-packages"
	pythonPathEnvVar             = "PYTHONPATH"
	// priorPythonPathEnvVar holds a ValueFrom-backed PYTHONPATH while we set
	// PYTHONPATH to mountPath:$(priorPythonPathEnvVar) — Kubernetes forbids
	// setting both value and valueFrom on the same env var.
	priorPythonPathEnvVar = "FEAST_PRIOR_PYTHONPATH"
)

// Fixed installer script. Package requirements are passed as argv after $0 so
// shell metacharacters in requirements stay literal ("$@" is not re-parsed).
// "--" ends installer option parsing so a leading-dash CR entry cannot override
// --target / other flags. Mount path must stay in sync with pythonPackagesMountPath.
const pythonPackagesInstallScript = `set -euo pipefail
TARGET="/opt/feast/user-packages"
mkdir -p "$TARGET"
echo "Installing Python packages into $TARGET..."
if command -v uv >/dev/null 2>&1; then
  uv pip install --target "$TARGET" --no-cache-dir -- "$@"
elif python3 -m pip --version >/dev/null 2>&1; then
  python3 -m pip install --target "$TARGET" --no-cache-dir -- "$@"
elif python -m pip --version >/dev/null 2>&1; then
  python -m pip install --target "$TARGET" --no-cache-dir -- "$@"
else
  echo "Error: neither uv nor pip is available in the image" >&2
  exit 1
fi
echo "Python package install complete"
`

func (feast *FeastServices) getPythonPackagesConfig() *feastdevv1.PythonPackagesConfig {
	if feast.Handler.FeatureStore.Status.Applied.Services == nil ||
		feast.Handler.FeatureStore.Status.Applied.Services.Runtime == nil {
		return nil
	}
	cfg := feast.Handler.FeatureStore.Status.Applied.Services.Runtime.PythonPackages
	if cfg == nil || len(cfg.Packages) == 0 {
		return nil
	}
	return cfg
}

// validatePythonPackagesConfig ensures CR package entries are pip requirements,
// not installer options (e.g. leading "-") that could change --target.
func (feast *FeastServices) validatePythonPackagesConfig() error {
	cfg := feast.getPythonPackagesConfig()
	if cfg == nil {
		return nil
	}
	return validatePythonPackageRequirements(cfg.Packages)
}

func validatePythonPackageRequirements(packages []string) error {
	for _, pkg := range packages {
		trimmed := strings.TrimSpace(pkg)
		if trimmed == "" {
			return fmt.Errorf("services.runtime.pythonPackages.packages entries must be non-empty")
		}
		if strings.HasPrefix(trimmed, "-") {
			return fmt.Errorf(
				"services.runtime.pythonPackages.packages entry %q must be a pip requirement, not an installer option",
				pkg,
			)
		}
	}
	return nil
}

// setPythonPackagesInitContainer adds the feast-pip-install init container.
// Empty installImage falls back to getInitContainerImage.
func (feast *FeastServices) setPythonPackagesInitContainer(podSpec *corev1.PodSpec, installImage string) {
	cfg := feast.getPythonPackagesConfig()
	if cfg == nil || podSpec == nil {
		return
	}

	applied := feast.Handler.FeatureStore.Status.Applied
	if len(installImage) == 0 {
		installImage = getInitContainerImage(&applied)
	}

	// bash -c <script> < $0 name > <packages as $1..>: "$@" in the script is literal argv.
	command := append(
		[]string{"bash", "-c", pythonPackagesInstallScript, feastPipInstallContainerName},
		cfg.Packages...,
	)

	container := corev1.Container{
		Name:    feastPipInstallContainerName,
		Image:   installImage,
		Command: command,
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:      pythonPackagesVolumeName,
				MountPath: pythonPackagesMountPath,
			},
		},
	}
	// Shared init env first; pythonPackages.env overlays (e.g. PIP_INDEX_URL).
	feast.applyInitContainerConfigs(&container)
	if len(cfg.Env) > 0 {
		container.Env = envOverride(container.Env, cfg.Env)
	}
	if len(cfg.EnvFrom) > 0 {
		container.EnvFrom = append(container.EnvFrom, cfg.EnvFrom...)
	}

	podSpec.InitContainers = append([]corev1.Container{container}, podSpec.InitContainers...)
}

// applyPythonPackagesToPodSpec installs configured packages and mounts them on podSpec.
func (feast *FeastServices) applyPythonPackagesToPodSpec(podSpec *corev1.PodSpec, installImage string) {
	feast.setPythonPackagesInitContainer(podSpec, installImage)
	feast.mountPythonPackages(podSpec)
}

// mountPythonPackages mounts the packages volume and sets PYTHONPATH on all containers.
func (feast *FeastServices) mountPythonPackages(podSpec *corev1.PodSpec) {
	if feast.getPythonPackagesConfig() == nil || podSpec == nil {
		return
	}

	if !hasVolume(podSpec.Volumes, pythonPackagesVolumeName) {
		podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
			Name: pythonPackagesVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		})
	}

	for i := range podSpec.InitContainers {
		podSpec.InitContainers[i].VolumeMounts = ensureVolumeMount(
			podSpec.InitContainers[i].VolumeMounts,
			pythonPackagesVolumeName,
			pythonPackagesMountPath,
		)
		if podSpec.InitContainers[i].Name != feastPipInstallContainerName {
			podSpec.InitContainers[i].Env = ensurePythonPathEnv(podSpec.InitContainers[i].Env)
		}
	}
	for i := range podSpec.Containers {
		podSpec.Containers[i].VolumeMounts = ensureVolumeMount(
			podSpec.Containers[i].VolumeMounts,
			pythonPackagesVolumeName,
			pythonPackagesMountPath,
		)
		podSpec.Containers[i].Env = ensurePythonPathEnv(podSpec.Containers[i].Env)
	}
}

func (feast *FeastServices) getInitContainerConfigs() *feastdevv1.InitContainerConfigs {
	if feast.Handler.FeatureStore.Status.Applied.Services == nil {
		return nil
	}
	return feast.Handler.FeatureStore.Status.Applied.Services.InitContainerConfigs
}

// applyInitContainerConfigs merges services.initContainerConfigs env onto an init container.
func (feast *FeastServices) applyInitContainerConfigs(container *corev1.Container) {
	cfg := feast.getInitContainerConfigs()
	if cfg == nil || container == nil {
		return
	}
	if len(cfg.Env) > 0 {
		container.Env = envOverride(container.Env, cfg.Env)
	}
	if len(cfg.EnvFrom) > 0 {
		container.EnvFrom = append(container.EnvFrom, cfg.EnvFrom...)
	}
}

func hasVolume(volumes []corev1.Volume, name string) bool {
	for _, v := range volumes {
		if v.Name == name {
			return true
		}
	}
	return false
}

func ensureVolumeMount(mounts []corev1.VolumeMount, name, mountPath string) []corev1.VolumeMount {
	for _, m := range mounts {
		if m.Name == name {
			return mounts
		}
	}
	return append(mounts, corev1.VolumeMount{
		Name:      name,
		MountPath: mountPath,
	})
}

func ensurePythonPathEnv(env []corev1.EnvVar) []corev1.EnvVar {
	for i, e := range env {
		if e.Name != pythonPathEnvVar {
			continue
		}
		// ConfigMap/Secret refs use ValueFrom with empty Value. Setting Value
		// alongside ValueFrom is rejected by the API server.
		if e.ValueFrom != nil {
			prior := e
			prior.Name = priorPythonPathEnvVar
			prior.Value = ""
			env[i] = prior
			return append(env, corev1.EnvVar{
				Name:  pythonPathEnvVar,
				Value: pythonPackagesMountPath + ":$(" + priorPythonPathEnvVar + ")",
			})
		}
		if e.Value == "" {
			env[i].Value = pythonPackagesMountPath
			return env
		}
		if e.Value == pythonPackagesMountPath || strings.HasPrefix(e.Value, pythonPackagesMountPath+":") {
			return env
		}
		env[i].Value = pythonPackagesMountPath + ":" + e.Value
		return env
	}
	return append(env, corev1.EnvVar{
		Name:  pythonPathEnvVar,
		Value: pythonPackagesMountPath,
	})
}
