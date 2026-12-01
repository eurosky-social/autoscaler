/*
Copyright 2023 The Kubernetes Authors.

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
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/upcloud/mocks"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/upcloud/pkg/github.com/upcloudltd/upcloud-go-api/v8/upcloud"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/config/dynamic"
)

func TestClusterMaxNodes(t *testing.T) {
	t.Parallel()

	clusterID := uuid.New()
	mock := newMockService(clusterID)
	cluster, err := getCluster(context.TODO(), mock, clusterID)
	require.NoError(t, err)
	want := 10
	got, err := clusterMaxNodes(context.TODO(), mock, cluster, 10)
	require.NoError(t, err)
	require.Equal(t, want, got)

	got, err = clusterMaxNodes(context.TODO(), mock, cluster, 0)
	require.NoError(t, err)
	require.Equal(t, mock.Plans[0].MaxNodes, got)

	_, err = clusterMaxNodes(context.TODO(), mock, cluster, 100)
	require.Error(t, err)
}

func TestGetCluster_NotFound(t *testing.T) {
	t.Parallel()

	_, err := getCluster(context.TODO(), newMockService(uuid.New()), uuid.New())
	require.ErrorContains(t, err, "not found")
}

func TestClusterPlanByName(t *testing.T) {
	t.Parallel()

	want := upcloud.KubernetesPlan{
		Name: "match",
	}
	mock := mocks.UpCloudService{
		Plans: []upcloud.KubernetesPlan{want},
	}
	got, err := clusterPlanByName(context.TODO(), &mock, want.Name)
	require.NoError(t, err)
	require.Equal(t, want.Name, got.Name)
}

func TestManager(t *testing.T) {
	t.Parallel()

	clusterID := uuid.New()
	upCfg := upCloudConfig{ClusterID: clusterID.String()}
	svc := newMockService(clusterID)

	m, err := newManager(
		context.Background(),
		svc,
		upCfg,
		config.AutoscalingOptions{},
		cloudprovider.NodeGroupDiscoveryOptions{
			NodeGroupSpecs: []string{"1:2:one", "11:20:two"},
		},
	)
	require.NoError(t, err)
	require.Equal(t, upCfg.ClusterID, m.clusterID.String())
	require.Equal(t, dynamic.NodeGroupSpec{Name: "one", MinSize: 1, MaxSize: 2, SupportScaleToZero: true}, m.nodeGroupSpecs["one"])
	require.Equal(t, dynamic.NodeGroupSpec{Name: "two", MinSize: 11, MaxSize: 20, SupportScaleToZero: true}, m.nodeGroupSpecs["two"])
	require.NoError(t, m.refresh(t.Context()))
	require.Positive(t, len(m.nodeGroups))
	require.Equal(t, len(svc.Clusters[clusterID.String()].NodeGroups), len(m.nodeGroups))
}

// A node group at zero with a `0:<max>` spec gets its minimum from the spec and a
// node template from its plan, labels and taints: that is what lets the autoscaler
// scale it up again. Groups without a spec keep the default minimum.
func TestManager_ScaleFromZero(t *testing.T) {
	t.Parallel()

	clusterID := uuid.New()
	svc := newMockService(clusterID)
	cluster := svc.Clusters[clusterID.String()]
	cluster.Zone = "de-fra1"
	svc.Clusters[clusterID.String()] = cluster
	require.NoError(t, svc.AppendNodeGroup(t.Context(), clusterID, upcloud.KubernetesNodeGroup{
		Count:           0,
		Name:            "batch",
		Plan:            "CLOUDNATIVE-32xCPU-256GB",
		CloudNativePlan: &upcloud.KubernetesNodeGroupCloudNativePlan{StorageSize: 400},
		Labels:          []upcloud.Label{{Key: "pool", Value: "batch"}},
		Taints:          []upcloud.KubernetesTaint{{Key: "pool", Value: "batch", Effect: upcloud.KubernetesClusterTaintEffectNoSchedule}},
		State:           upcloud.KubernetesNodeGroupStateRunning,
	}))

	m, err := newManager(
		t.Context(),
		svc,
		upCloudConfig{ClusterID: clusterID.String()},
		config.AutoscalingOptions{},
		cloudprovider.NodeGroupDiscoveryOptions{NodeGroupSpecs: []string{"0:1:batch"}},
	)
	require.NoError(t, err)
	require.Equal(t, "de-fra1", m.zone)
	require.NoError(t, m.refresh(t.Context()))

	groups := make(map[string]*upCloudNodeGroup)
	for _, g := range m.nodeGroups {
		groups[g.name] = g
	}

	batch := groups["batch"]
	require.NotNil(t, batch)
	require.Equal(t, 0, batch.MinSize(t.Context()))
	require.Equal(t, 1, batch.MaxSize(t.Context()))
	size, err := batch.TargetSize(t.Context())
	require.NoError(t, err)
	require.Equal(t, 0, size)

	info, err := batch.TemplateNodeInfo(t.Context())
	require.NoError(t, err)
	node := info.Node()
	require.Equal(t, "batch", node.Labels["pool"])
	require.Equal(t, "de-fra1", node.Labels["topology.kubernetes.io/zone"])
	require.Equal(t, []v1.Taint{{Key: "pool", Value: "batch", Effect: v1.TaintEffectNoSchedule}}, node.Spec.Taints)
	require.Equal(t, int64(32), node.Status.Allocatable.Cpu().Value())

	// The group can then be scaled up, and back to zero.
	require.NoError(t, batch.IncreaseSize(t.Context(), 1))
	require.ErrorContains(t, batch.IncreaseSize(t.Context(), 1), "max=1")
	require.NoError(t, m.refresh(t.Context()))
	for _, g := range m.nodeGroups {
		if g.name == "batch" {
			batch = g
		}
	}
	nodes, err := batch.Nodes(t.Context())
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.NoError(t, batch.DeleteNodes(t.Context(), []*v1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "batch-node-0"}}}))
	size, err = batch.TargetSize(t.Context())
	require.NoError(t, err)
	require.Equal(t, 0, size)

	// A group without a spec keeps the default minimum, and its plan here names no
	// size: no template, so it is never considered for a scale-up from zero.
	group1 := groups["group1"]
	require.Equal(t, nodeGroupMinSize, group1.MinSize(t.Context()))
	_, err = group1.TemplateNodeInfo(t.Context())
	require.Error(t, err)
	require.NotErrorIs(t, err, cloudprovider.ErrNotImplemented)
}

func TestNodeGroupSpecsFromDiscoveryOptions_MinZero(t *testing.T) {
	t.Parallel()

	do := cloudprovider.NodeGroupDiscoveryOptions{NodeGroupSpecs: []string{"0:1:batch"}}
	specs, err := nodeGroupSpecsFromDiscoveryOptions(&do, true, 20)
	require.NoError(t, err)
	require.Equal(t, dynamic.NodeGroupSpec{Name: "batch", MinSize: 0, MaxSize: 1, SupportScaleToZero: true}, specs["batch"])

	_, err = nodeGroupSpecsFromDiscoveryOptions(&do, false, 20)
	require.Error(t, err)
}

func newMockService(clusterID uuid.UUID) *mocks.UpCloudService {
	return &mocks.UpCloudService{
		Clusters: map[string]upcloud.KubernetesCluster{
			clusterID.String(): {
				UUID: clusterID.String(),
				Plan: "dev",
				NodeGroups: []upcloud.KubernetesNodeGroup{
					{
						Count: 2,
						Name:  "group1",
						State: upcloud.KubernetesNodeGroupStateRunning,
					},
					{
						Count: 3,
						Name:  "group2",
						State: upcloud.KubernetesNodeGroupStateRunning,
					},
				},
			},
		},
		Plans: []upcloud.KubernetesPlan{{
			Name:     "dev",
			MaxNodes: 20,
		}},
	}
}
