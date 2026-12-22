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
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	feastdevv1 "github.com/feast-dev/feast/infra/feast-operator/api/v1"
	"github.com/feast-dev/feast/infra/feast-operator/internal/controller/handler"
	k8sscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var _ = Describe("PythonPackages", func() {
	var (
		featureStore       *feastdevv1.FeatureStore
		feast              *FeastServices
		typeNamespacedName types.NamespacedName
		ctx                context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		typeNamespacedName = types.NamespacedName{
			Name:      "test-python-packages",
			Namespace: DefaultNs,
		}

		featureStore = &feastdevv1.FeatureStore{
			ObjectMeta: metav1.ObjectMeta{
				Name:      typeNamespacedName.Name,
				Namespace: typeNamespacedName.Namespace,
			},
			Spec: feastdevv1.FeatureStoreSpec{
				FeastProject: "testproject",
				Services: &feastdevv1.FeatureStoreServices{
					InitImage:           ptr.To("test-image:latest"),
					RunFeastApplyOnInit: ptr.To(true),
					OnlineStore: &feastdevv1.OnlineStore{
						Server: &feastdevv1.ServerConfigs{
							ContainerConfigs: feastdevv1.ContainerConfigs{
								DefaultCtrConfigs: feastdevv1.DefaultCtrConfigs{
									Image: ptr.To("test-image:latest"),
								},
							},
						},
					},
					Runtime: &feastdevv1.RuntimeConfig{
						PythonPackages: &feastdevv1.PythonPackagesConfig{
							Packages: []string{"feast[trino]==0.69.0", "scikit-learn>=1.3"},
							Env: []corev1.EnvVar{
								{Name: "PIP_INDEX_URL", Value: "https://pypi.example.com/simple"},
							},
						},
					},
				},
			},
		}

		Expect(k8sClient.Create(ctx, featureStore)).To(Succeed())

		feast = &FeastServices{
			Handler: handler.FeastHandler{
				Client:       k8sClient,
				Context:      ctx,
				Scheme:       k8sClient.Scheme(),
				FeatureStore: featureStore,
			},
		}
		Expect(feast.ApplyDefaults()).To(Succeed())
		applySpecToStatus(featureStore)
		feast.refreshFeatureStore(ctx, typeNamespacedName)
	})

	AfterEach(func() {
		Expect(k8sClient.Delete(ctx, featureStore)).To(Succeed())
	})

	It("should add feast-pip-install before other init containers and wire PYTHONPATH", func() {
		deploy := feast.initFeastDeploy()
		Expect(feast.setDeployment(deploy)).To(Succeed())

		podSpec := deploy.Spec.Template.Spec
		Expect(podSpec.InitContainers).NotTo(BeEmpty())
		Expect(podSpec.InitContainers[0].Name).To(Equal(feastPipInstallContainerName))
		Expect(podSpec.InitContainers[0].Image).To(Equal("test-image:latest"))
		Expect(podSpec.InitContainers[0].Env).To(ContainElement(corev1.EnvVar{
			Name:  "PIP_INDEX_URL",
			Value: "https://pypi.example.com/simple",
		}))
		cmd := podSpec.InitContainers[0].Command
		Expect(cmd).To(HaveLen(6))
		Expect(cmd[0:4]).To(Equal([]string{"bash", "-c", pythonPackagesInstallScript, feastPipInstallContainerName}))
		Expect(cmd[4:]).To(Equal([]string{"feast[trino]==0.69.0", "scikit-learn>=1.3"}))
		Expect(pythonPackagesInstallScript).NotTo(ContainSubstring("feast[trino]"))
		Expect(pythonPackagesInstallScript).To(ContainSubstring(`--no-cache-dir -- "$@"`))

		Expect(hasVolume(podSpec.Volumes, pythonPackagesVolumeName)).To(BeTrue())

		onlineIdx, online := getContainerByType(OnlineFeastType, podSpec)
		Expect(onlineIdx).To(BeNumerically(">=", 0))
		Expect(online.Command[0]).To(Equal(feastCommand))
		Expect(online.Env).To(ContainElement(corev1.EnvVar{
			Name:  pythonPathEnvVar,
			Value: pythonPackagesMountPath,
		}))
		Expect(online.VolumeMounts).To(ContainElement(corev1.VolumeMount{
			Name:      pythonPackagesVolumeName,
			MountPath: pythonPackagesMountPath,
		}))

		var apply *corev1.Container
		for i := range podSpec.InitContainers {
			if podSpec.InitContainers[i].Name == feastApplyContainerName {
				apply = &podSpec.InitContainers[i]
				break
			}
		}
		Expect(apply).NotTo(BeNil())
		Expect(apply.Command).To(Equal([]string{feastCommand, "apply"}))
		Expect(apply.Env).To(ContainElement(corev1.EnvVar{
			Name:  pythonPathEnvVar,
			Value: pythonPackagesMountPath,
		}))
	})

	It("should still install packages when DisableInitContainers is true", func() {
		featureStore.Spec.Services.DisableInitContainers = true
		Expect(k8sClient.Update(ctx, featureStore)).To(Succeed())
		Expect(feast.ApplyDefaults()).To(Succeed())
		applySpecToStatus(featureStore)
		feast.refreshFeatureStore(ctx, typeNamespacedName)

		deploy := feast.initFeastDeploy()
		Expect(feast.setDeployment(deploy)).To(Succeed())

		podSpec := deploy.Spec.Template.Spec
		Expect(podSpec.InitContainers).To(HaveLen(1))
		Expect(podSpec.InitContainers[0].Name).To(Equal(feastPipInstallContainerName))
		Expect(podSpec.Containers).NotTo(BeEmpty())
		Expect(podSpec.Containers[0].Env).To(ContainElement(corev1.EnvVar{
			Name:  pythonPathEnvVar,
			Value: pythonPackagesMountPath,
		}))
	})

	It("should apply initContainerConfigs env to feast-init, feast-apply, and feast-pip-install", func() {
		featureStore.Spec.Services.InitContainerConfigs = &feastdevv1.InitContainerConfigs{
			Env: []corev1.EnvVar{
				{Name: "HOME", Value: "/tmp"},
				{Name: "PATH", Value: "/opt/feast/user-packages/bin:/usr/bin"},
			},
		}
		Expect(k8sClient.Update(ctx, featureStore)).To(Succeed())
		Expect(feast.ApplyDefaults()).To(Succeed())
		applySpecToStatus(featureStore)
		feast.refreshFeatureStore(ctx, typeNamespacedName)

		deploy := feast.initFeastDeploy()
		Expect(feast.setDeployment(deploy)).To(Succeed())
		podSpec := deploy.Spec.Template.Spec

		byName := map[string]corev1.Container{}
		for _, c := range podSpec.InitContainers {
			byName[c.Name] = c
		}
		Expect(byName).To(HaveKey(feastPipInstallContainerName))
		Expect(byName).To(HaveKey(feastInitContainerName))
		Expect(byName).To(HaveKey(feastApplyContainerName))

		Expect(byName[feastPipInstallContainerName].Env).To(ContainElement(corev1.EnvVar{Name: "HOME", Value: "/tmp"}))
		Expect(byName[feastPipInstallContainerName].Env).To(ContainElement(corev1.EnvVar{
			Name:  "PIP_INDEX_URL",
			Value: "https://pypi.example.com/simple",
		}))
		Expect(byName[feastInitContainerName].Env).To(ContainElement(corev1.EnvVar{Name: "HOME", Value: "/tmp"}))
		Expect(byName[feastInitContainerName].Env).To(ContainElement(corev1.EnvVar{
			Name:  "PATH",
			Value: "/opt/feast/user-packages/bin:/usr/bin",
		}))
		Expect(byName[feastApplyContainerName].Env).To(ContainElement(corev1.EnvVar{Name: "HOME", Value: "/tmp"}))
	})
})

var _ = Describe("PythonPackages helpers", func() {
	It("ensurePythonPathEnv should set and prepend mount path", func() {
		env := ensurePythonPathEnv(nil)
		Expect(env).To(Equal([]corev1.EnvVar{{Name: pythonPathEnvVar, Value: pythonPackagesMountPath}}))

		env = ensurePythonPathEnv([]corev1.EnvVar{{Name: pythonPathEnvVar, Value: "/custom"}})
		Expect(env[0].Value).To(Equal(pythonPackagesMountPath + ":/custom"))

		env = ensurePythonPathEnv([]corev1.EnvVar{{Name: pythonPathEnvVar, Value: pythonPackagesMountPath}})
		Expect(env[0].Value).To(Equal(pythonPackagesMountPath))

		env = ensurePythonPathEnv([]corev1.EnvVar{{Name: pythonPathEnvVar, Value: pythonPackagesMountPath + ":/custom"}})
		Expect(env[0].Value).To(Equal(pythonPackagesMountPath + ":/custom"))
	})

	It("ensurePythonPathEnv should preserve ValueFrom without setting Value on the same var", func() {
		fromCM := &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "python-config"},
				Key:                  "PYTHONPATH",
			},
		}
		env := ensurePythonPathEnv([]corev1.EnvVar{{
			Name:      pythonPathEnvVar,
			ValueFrom: fromCM,
		}})
		Expect(env).To(HaveLen(2))
		Expect(env[0].Name).To(Equal(priorPythonPathEnvVar))
		Expect(env[0].Value).To(BeEmpty())
		Expect(env[0].ValueFrom).To(Equal(fromCM))
		Expect(env[1]).To(Equal(corev1.EnvVar{
			Name:  pythonPathEnvVar,
			Value: pythonPackagesMountPath + ":$(" + priorPythonPathEnvVar + ")",
		}))
		Expect(env[1].ValueFrom).To(BeNil())
	})

	It("should pass package requirements as literal argv not embedded in the shell script", func() {
		evil := `pkg; rm -rf / $(evil) ` + "`id`"
		cfg := &feastdevv1.PythonPackagesConfig{
			Packages: []string{`feast[trino]==0.69.0`, evil},
		}
		fs := &feastdevv1.FeatureStore{
			Status: feastdevv1.FeatureStoreStatus{
				Applied: feastdevv1.FeatureStoreSpec{
					Services: &feastdevv1.FeatureStoreServices{
						Runtime: &feastdevv1.RuntimeConfig{
							PythonPackages: cfg,
						},
						InitImage: ptr.To("img:1"),
					},
				},
			},
		}
		feast := &FeastServices{Handler: handler.FeastHandler{FeatureStore: fs}}
		podSpec := &corev1.PodSpec{}
		feast.setPythonPackagesInitContainer(podSpec, "img:1")
		Expect(podSpec.InitContainers).To(HaveLen(1))
		Expect(podSpec.InitContainers[0].Image).To(Equal("img:1"))
		cmd := podSpec.InitContainers[0].Command
		Expect(cmd).To(Equal([]string{
			"bash", "-c", pythonPackagesInstallScript, feastPipInstallContainerName,
			`feast[trino]==0.69.0`, evil,
		}))
		Expect(cmd[2]).NotTo(ContainSubstring(evil))
		Expect(cmd[2]).NotTo(ContainSubstring("feast[trino]"))
		Expect(cmd[2]).To(ContainSubstring(`--no-cache-dir -- "$@"`))
		Expect(podSpec.InitContainers[0].Args).To(BeEmpty())
	})

	It("validatePythonPackageRequirements should reject empty and leading-dash entries", func() {
		Expect(validatePythonPackageRequirements([]string{"feast[trino]==0.69.0", "scikit-learn>=1.3"})).To(Succeed())
		Expect(validatePythonPackageRequirements([]string{"", "ok"})).To(MatchError(ContainSubstring("non-empty")))
		Expect(validatePythonPackageRequirements([]string{"  "})).To(MatchError(ContainSubstring("non-empty")))
		Expect(validatePythonPackageRequirements([]string{"--target=/tmp"})).To(MatchError(ContainSubstring("installer option")))
		Expect(validatePythonPackageRequirements([]string{"-r", "/evil/requirements.txt"})).To(MatchError(ContainSubstring("installer option")))
		Expect(validatePythonPackageRequirements([]string{"-e", "."})).To(MatchError(ContainSubstring("installer option")))
	})

	It("ApplyDefaults should reject leading-dash pythonPackages entries", func() {
		fs := &feastdevv1.FeatureStore{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-pkgs", Namespace: DefaultNs},
			Spec: feastdevv1.FeatureStoreSpec{
				FeastProject: "testproject",
				Services: &feastdevv1.FeatureStoreServices{
					OnlineStore: &feastdevv1.OnlineStore{
						Server: &feastdevv1.ServerConfigs{
							ContainerConfigs: feastdevv1.ContainerConfigs{
								DefaultCtrConfigs: feastdevv1.DefaultCtrConfigs{
									Image: ptr.To("test-image:latest"),
								},
							},
						},
					},
					Runtime: &feastdevv1.RuntimeConfig{
						PythonPackages: &feastdevv1.PythonPackagesConfig{
							Packages: []string{"--target=/tmp", "harmless"},
						},
					},
				},
			},
		}
		feast := &FeastServices{Handler: handler.FeastHandler{FeatureStore: fs}}
		err := feast.ApplyDefaults()
		Expect(err).To(MatchError(ContainSubstring("installer option")))
		Expect(err).To(MatchError(ContainSubstring("--target=/tmp")))
	})
})

var _ = Describe("PythonPackages on lineage Deployment", func() {
	It("should install packages on the standalone lineage pod", func() {
		remoteHost := "feast-remote-registry.feast.svc.cluster.local:443"
		featureStore := &feastdevv1.FeatureStore{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lineage-python-packages",
				Namespace: DefaultNs,
			},
			Spec: feastdevv1.FeatureStoreSpec{
				FeastProject: "lineagetest",
				Services: &feastdevv1.FeatureStoreServices{
					InitImage: ptr.To("init-image:latest"),
					Runtime: &feastdevv1.RuntimeConfig{
						PythonPackages: &feastdevv1.PythonPackagesConfig{
							Packages: []string{"openlineage-python>=1.40.0"},
						},
					},
					Registry: &feastdevv1.Registry{
						Remote: &feastdevv1.RemoteRegistryConfig{
							Hostname: &remoteHost,
						},
					},
				},
				OpenLineage: &feastdevv1.OpenLineageConfig{
					Enabled: true,
					Consumer: &feastdevv1.OpenLineageConsumerConfig{
						Enabled: true,
						LineageServer: &feastdevv1.LineageServerConfig{
							Replicas: ptr.To[int32](2),
							Server: &feastdevv1.ServerConfigs{
								ContainerConfigs: feastdevv1.ContainerConfigs{
									DefaultCtrConfigs: feastdevv1.DefaultCtrConfigs{
										Image: ptr.To("lineage-image:latest"),
									},
								},
							},
						},
					},
				},
			},
		}
		ApplyDefaultsToStatus(featureStore)
		featureStore.Status.ServiceHostnames.Registry = remoteHost

		feast := &FeastServices{
			Handler: handler.FeastHandler{
				Client:       fake.NewClientBuilder().WithScheme(k8sscheme.Scheme).Build(),
				Context:      context.Background(),
				FeatureStore: featureStore,
				Scheme:       k8sscheme.Scheme,
			},
		}
		deploy := &appsv1.Deployment{ObjectMeta: feast.GetObjectMetaType(LineageFeastType)}
		Expect(feast.setLineageDeployment(deploy)).To(Succeed())

		podSpec := deploy.Spec.Template.Spec
		Expect(*deploy.Spec.Replicas).To(Equal(int32(2)))
		Expect(podSpec.InitContainers).To(HaveLen(1))
		Expect(podSpec.InitContainers[0].Name).To(Equal(feastPipInstallContainerName))
		Expect(podSpec.InitContainers[0].Image).To(Equal("lineage-image:latest"))
		Expect(podSpec.InitContainers[0].Command).To(ContainElement("openlineage-python>=1.40.0"))
		Expect(podSpec.InitContainers[0].Command[2]).NotTo(ContainSubstring("openlineage-python"))

		Expect(podSpec.Containers).To(HaveLen(1))
		Expect(podSpec.Containers[0].Name).To(Equal(string(LineageFeastType)))
		Expect(podSpec.Containers[0].Image).To(Equal("lineage-image:latest"))
		Expect(podSpec.Containers[0].Env).To(ContainElement(corev1.EnvVar{
			Name:  pythonPathEnvVar,
			Value: pythonPackagesMountPath,
		}))
		Expect(hasVolume(podSpec.Volumes, pythonPackagesVolumeName)).To(BeTrue())
		Expect(podSpec.Containers[0].VolumeMounts).To(ContainElement(corev1.VolumeMount{
			Name:      pythonPackagesVolumeName,
			MountPath: pythonPackagesMountPath,
		}))
	})
})
