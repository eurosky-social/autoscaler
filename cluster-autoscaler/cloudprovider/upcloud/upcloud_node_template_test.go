/*
Copyright 2026 The Kubernetes Authors.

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

package upcloud

import (
	"testing"

	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/upcloud/pkg/github.com/upcloudltd/upcloud-go-api/v8/upcloud"
)

func TestNewNodeTemplate_Plans(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		group      upcloud.KubernetesNodeGroup
		cores      int64
		memoryMiB  int64
		storageGiB int64
		wantErr    bool
	}{
		{name: "general purpose", group: upcloud.KubernetesNodeGroup{Plan: "2xCPU-4GB"}, cores: 2, memoryMiB: 4096},
		{name: "prefixed", group: upcloud.KubernetesNodeGroup{Plan: "HIMEM-24xCPU-512GB"}, cores: 24, memoryMiB: 512 * 1024},
		{name: "disk in the name", group: upcloud.KubernetesNodeGroup{Plan: "DEV-1xCPU-1GB-10GB"}, cores: 1, memoryMiB: 1024, storageGiB: 10},
		{
			name: "cloud native, disk on the group",
			group: upcloud.KubernetesNodeGroup{
				Plan:            "CLOUDNATIVE-32xCPU-256GB",
				CloudNativePlan: &upcloud.KubernetesNodeGroupCloudNativePlan{StorageSize: 400},
			},
			cores: 32, memoryMiB: 256 * 1024, storageGiB: 400,
		},
		{
			name: "gpu, disk on the group",
			group: upcloud.KubernetesNodeGroup{
				Plan:    "GPU-SPOT-8xCPU-64GB-1xL40S",
				GPUPlan: &upcloud.KubernetesNodeGroupGPUPlan{StorageSize: 200},
			},
			cores: 8, memoryMiB: 64 * 1024, storageGiB: 200,
		},
		{
			name: "custom",
			group: upcloud.KubernetesNodeGroup{
				Plan:       "custom",
				CustomPlan: &upcloud.KubernetesNodeGroupCustomPlan{Cores: 6, Memory: 12288, StorageSize: 60},
			},
			cores: 6, memoryMiB: 12288, storageGiB: 60,
		},
		{name: "no size in the name", group: upcloud.KubernetesNodeGroup{Plan: "dev"}, wantErr: true},
		{name: "not a size", group: upcloud.KubernetesNodeGroup{Plan: "MAX2xCPU-4GBIT"}, wantErr: true},
		{name: "empty", group: upcloud.KubernetesNodeGroup{}, wantErr: true},
		{name: "custom without memory", group: upcloud.KubernetesNodeGroup{CustomPlan: &upcloud.KubernetesNodeGroupCustomPlan{Cores: 2}}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tmpl, err := newNodeTemplate(&tc.group, "")
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.cores, tmpl.cores)
			require.Equal(t, tc.memoryMiB, tmpl.memoryMiB)
			require.Equal(t, tc.storageGiB, tmpl.storageGiB)
			require.Equal(t, nodeMaxPods, tmpl.maxPods)
		})
	}
}

func TestNodeTemplate_Node(t *testing.T) {
	t.Parallel()

	tmpl, err := newNodeTemplate(&upcloud.KubernetesNodeGroup{
		Name:            "batch",
		Plan:            "CLOUDNATIVE-32xCPU-256GB",
		CloudNativePlan: &upcloud.KubernetesNodeGroupCloudNativePlan{StorageSize: 400},
		Labels: []upcloud.Label{
			{Key: "pool", Value: "batch"},
			// A label of the group wins over a default one.
			{Key: apiv1.LabelArchStable, Value: "arm64"},
		},
		Taints: []upcloud.KubernetesTaint{
			{Key: "pool", Value: "batch", Effect: upcloud.KubernetesClusterTaintEffectNoSchedule},
		},
		KubeletArgs: []upcloud.KubernetesKubeletArg{
			{Key: "max-pods", Value: "50"},
			{Key: "log-flush-frequency", Value: "5s"},
		},
	}, "de-fra1")
	require.NoError(t, err)

	node := tmpl.node("batch")
	require.Contains(t, node.Name, "batch-template-")
	require.Equal(t, map[string]string{
		"pool":                                     "batch",
		"kubernetes.io/arch":                       "arm64",
		"kubernetes.io/os":                         "linux",
		"beta.kubernetes.io/arch":                  "amd64",
		"beta.kubernetes.io/os":                    "linux",
		"topology.kubernetes.io/zone":              "de-fra1",
		"topology.kubernetes.io/region":            "de-fra1",
		"failure-domain.beta.kubernetes.io/zone":   "de-fra1",
		"failure-domain.beta.kubernetes.io/region": "de-fra1",
		"kubernetes.io/hostname":                   node.Name,
	}, node.Labels)
	require.Equal(t, []apiv1.Taint{{Key: "pool", Value: "batch", Effect: apiv1.TaintEffectNoSchedule}}, node.Spec.Taints)

	ready := false
	for _, c := range node.Status.Conditions {
		if c.Type == apiv1.NodeReady && c.Status == apiv1.ConditionTrue {
			ready = true
		}
	}
	require.True(t, ready, "the template node must be Ready")

	capacity, allocatable := node.Status.Capacity, node.Status.Allocatable
	require.Equal(t, int64(32), capacity.Cpu().Value())
	require.Equal(t, int64(32), allocatable.Cpu().Value())
	require.Equal(t, int64(50), capacity.Pods().Value())
	require.Equal(t, int64(50), allocatable.Pods().Value())
	require.Zero(t, capacity.Memory().Cmp(resource.MustParse("256Gi")))
	require.Zero(t, capacity.StorageEphemeral().Cmp(resource.MustParse("400Gi")))
	// Less than the plan, so that a pod sized to the whole plan does not start a
	// node it cannot run on; still room for a 200Gi pod on a 256 GB node.
	require.Negative(t, allocatable.Memory().Cmp(*capacity.Memory()))
	require.Positive(t, allocatable.Memory().Cmp(resource.MustParse("240Gi")))
	require.Negative(t, allocatable.StorageEphemeral().Cmp(*capacity.StorageEphemeral()))
	require.Positive(t, allocatable.StorageEphemeral().Cmp(resource.MustParse("300Gi")))

	// Nodes of one template do not share state.
	other := tmpl.node("batch")
	require.NotEqual(t, node.Name, other.Name)
	other.Labels["pool"] = "changed"
	other.Spec.Taints[0].Value = "changed"
	require.Equal(t, "batch", tmpl.labels["pool"])
	require.Equal(t, "batch", tmpl.taints[0].Value)
}

// The allocatable memory of the template stays below what a real UKS node offers.
// Measured on UKS 1.36, CLOUDNATIVE-4xCPU-16GB: 16240540Ki allocatable.
func TestNodeTemplate_AllocatableBelowMeasured(t *testing.T) {
	t.Parallel()

	tmpl, err := newNodeTemplate(&upcloud.KubernetesNodeGroup{
		Plan:            "CLOUDNATIVE-4xCPU-16GB",
		CloudNativePlan: &upcloud.KubernetesNodeGroupCloudNativePlan{StorageSize: 50},
	}, "de-fra1")
	require.NoError(t, err)
	allocatable := tmpl.node("system").Status.Allocatable

	require.Negative(t, allocatable.Memory().Cmp(resource.MustParse("16240540Ki")))
	require.Negative(t, allocatable.StorageEphemeral().Cmp(*resource.NewQuantity(47463638552, resource.BinarySI)))
}

func TestNodeTemplate_NoDisk(t *testing.T) {
	t.Parallel()

	tmpl, err := newNodeTemplate(&upcloud.KubernetesNodeGroup{Plan: "2xCPU-4GB"}, "")
	require.NoError(t, err)
	node := tmpl.node("general")

	_, ok := node.Status.Capacity[apiv1.ResourceEphemeralStorage]
	require.False(t, ok)
	_, ok = node.Status.Allocatable[apiv1.ResourceEphemeralStorage]
	require.False(t, ok)
	require.NotContains(t, node.Labels, apiv1.LabelTopologyZone)
}
