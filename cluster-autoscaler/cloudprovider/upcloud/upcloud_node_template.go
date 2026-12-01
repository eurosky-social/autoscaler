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
	"fmt"
	"math/rand"
	"regexp"
	"strconv"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/upcloud/pkg/github.com/upcloudltd/upcloud-go-api/v8/upcloud"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

const (
	// nodeMaxPods is the kubelet default, which UKS nodes use unless the node group
	// sets the kubelet argument max-pods.
	nodeMaxPods int64 = 110
	// kubeletArgMaxPods is the node group kubelet argument that overrides nodeMaxPods.
	kubeletArgMaxPods = "max-pods"

	// A node offers less than its plan: the kernel keeps part of the memory, and the
	// kubelet holds back its eviction thresholds. Measured on UKS 1.36
	// (CLOUDNATIVE-4xCPU-16GB with a 50 GB disk): memory capacity is 97.4 % of the
	// plan and allocatable 100Mi less; allocatable ephemeral storage is 88 % of the
	// disk. The template rounds down, so that it never promises more than a node
	// delivers: a pod that fits the template but not the node would start a node it
	// cannot use.
	templateMemoryAllocatablePercent  int64 = 97
	templateMemoryEvictionReserveMiB  int64 = 100
	templateStorageAllocatablePercent int64 = 85

	// UKS nodes are amd64 Linux.
	templateArch = "amd64"
	templateOS   = "linux"

	// The labels older clients still select on; UKS sets them next to the stable ones.
	labelArchBeta   = "beta.kubernetes.io/arch"
	labelOSBeta     = "beta.kubernetes.io/os"
	labelZoneBeta   = "failure-domain.beta.kubernetes.io/zone"
	labelRegionBeta = "failure-domain.beta.kubernetes.io/region"
)

// planSizeRe finds the size in an UpCloud plan name. Every plan carries it:
// 2xCPU-4GB, DEV-1xCPU-1GB-10GB, HIMEM-2xCPU-8GB, CLOUDNATIVE-32xCPU-256GB,
// GPU-8xCPU-64GB-1xL40S. The optional third number is the bundled disk.
var planSizeRe = regexp.MustCompile(`(?:^|-)(\d+)xCPU-(\d+)GB(?:-(\d+)GB)?(?:-|$)`)

// nodeTemplate describes the node UKS creates for a node group. It stands in for
// a real node while the group has none, so that the group can be scaled up from zero.
type nodeTemplate struct {
	cores      int64
	memoryMiB  int64
	storageGiB int64 // 0 when the plan's disk size is not known
	maxPods    int64
	labels     map[string]string
	taints     []apiv1.Taint
}

// newNodeTemplate builds the template of a node group from what the UpCloud API
// says about it: its plan, labels, taints and kubelet arguments. zone is the
// cluster's zone.
func newNodeTemplate(g *upcloud.KubernetesNodeGroup, zone string) (*nodeTemplate, error) {
	t := &nodeTemplate{maxPods: nodeMaxPods}

	switch {
	case g.CustomPlan != nil:
		t.cores = int64(g.CustomPlan.Cores)
		t.memoryMiB = int64(g.CustomPlan.Memory)
		t.storageGiB = int64(g.CustomPlan.StorageSize)
	default:
		m := planSizeRe.FindStringSubmatch(g.Plan)
		if m == nil {
			return nil, fmt.Errorf("plan %q does not name its size (<cores>xCPU-<memory>GB)", g.Plan)
		}
		cores, _ := strconv.ParseInt(m[1], 10, 64)
		memoryGiB, _ := strconv.ParseInt(m[2], 10, 64)
		t.cores = cores
		t.memoryMiB = memoryGiB * 1024
		if m[3] != "" {
			t.storageGiB, _ = strconv.ParseInt(m[3], 10, 64)
		}
		// Cloud Native and GPU plans bundle no disk: the node group sets its size.
		if g.CloudNativePlan != nil {
			t.storageGiB = int64(g.CloudNativePlan.StorageSize)
		}
		if g.GPUPlan != nil {
			t.storageGiB = int64(g.GPUPlan.StorageSize)
		}
	}
	if t.cores <= 0 || t.memoryMiB <= 0 {
		return nil, fmt.Errorf("plan %q has no cores or no memory", g.Plan)
	}

	for _, arg := range g.KubeletArgs {
		if arg.Key != kubeletArgMaxPods {
			continue
		}
		if n, err := strconv.ParseInt(arg.Value, 10, 64); err == nil && n > 0 {
			t.maxPods = n
		}
	}

	// UKS copies the node group's labels onto its nodes, next to the labels every node gets.
	t.labels = map[string]string{
		apiv1.LabelArchStable: templateArch,
		apiv1.LabelOSStable:   templateOS,
		labelArchBeta:         templateArch,
		labelOSBeta:           templateOS,
	}
	if zone != "" {
		t.labels[apiv1.LabelTopologyZone] = zone
		t.labels[apiv1.LabelTopologyRegion] = zone
		t.labels[labelZoneBeta] = zone
		t.labels[labelRegionBeta] = zone
	}
	for _, l := range g.Labels {
		t.labels[l.Key] = l.Value
	}

	for _, taint := range g.Taints {
		t.taints = append(t.taints, apiv1.Taint{
			Key:    taint.Key,
			Value:  taint.Value,
			Effect: apiv1.TaintEffect(taint.Effect),
		})
	}
	return t, nil
}

// node returns a Ready node of the template, named after its node group.
func (t *nodeTemplate) node(groupName string) *apiv1.Node {
	name := fmt.Sprintf("%s-template-%d", groupName, rand.Int63())

	capacity := apiv1.ResourceList{
		apiv1.ResourceCPU:    *resource.NewQuantity(t.cores, resource.DecimalSI),
		apiv1.ResourceMemory: *resource.NewQuantity(t.memoryMiB*1024*1024, resource.BinarySI),
		apiv1.ResourcePods:   *resource.NewQuantity(t.maxPods, resource.DecimalSI),
	}
	allocatableMemoryMiB := max(t.memoryMiB*templateMemoryAllocatablePercent/100-templateMemoryEvictionReserveMiB, 0)
	allocatable := apiv1.ResourceList{
		apiv1.ResourceCPU:    capacity[apiv1.ResourceCPU],
		apiv1.ResourceMemory: *resource.NewQuantity(allocatableMemoryMiB*1024*1024, resource.BinarySI),
		apiv1.ResourcePods:   capacity[apiv1.ResourcePods],
	}
	// Without a known disk size the template offers no ephemeral storage: a pod
	// that requests some does not scale the group up from zero.
	if t.storageGiB > 0 {
		storage := t.storageGiB * 1024 * 1024 * 1024
		capacity[apiv1.ResourceEphemeralStorage] = *resource.NewQuantity(storage, resource.BinarySI)
		allocatable[apiv1.ResourceEphemeralStorage] = *resource.NewQuantity(storage*templateStorageAllocatablePercent/100, resource.BinarySI)
	}

	return &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: cloudprovider.JoinStringMaps(t.labels, map[string]string{apiv1.LabelHostname: name}),
		},
		Spec: apiv1.NodeSpec{
			Taints: append([]apiv1.Taint(nil), t.taints...),
		},
		Status: apiv1.NodeStatus{
			Capacity:    capacity,
			Allocatable: allocatable,
			Conditions:  cloudprovider.BuildReadyConditions(),
		},
	}
}
