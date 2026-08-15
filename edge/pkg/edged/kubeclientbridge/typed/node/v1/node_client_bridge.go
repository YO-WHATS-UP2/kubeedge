/*
Copyright 2026 The KubeEdge Authors.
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

// Package v1 bridges the node.k8s.io/v1 API group so that kubelet's
// runtimeclass.Manager, which builds a SharedInformerFactory over
// kubeDeps.KubeClient, can resolve RuntimeClass objects on an edge node.
//
// Without this bridge, Clientset.NodeV1() falls through to the embedded fake
// clientset and reports an empty cluster, so LookupRuntimeHandler returns
// NotFound and kuberuntime_sandbox.go fails sandbox creation for any pod that
// sets spec.runtimeClassName.
package v1

import (
	"context"

	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	typednodev1 "k8s.io/client-go/kubernetes/typed/node/v1"
	fakenodev1 "k8s.io/client-go/kubernetes/typed/node/v1/fake"
)

// RuntimeClassSource supplies RuntimeClass objects to the bridge. It is the seam
// where a concrete backend plugs in: either the MetaServer/Application path
// (which already caches to the local sqlite imitator and therefore survives
// restart and disconnection), or a MetaManager message-based client.
//
// Both List and Watch are required. kubelet consumes RuntimeClasses through an
// informer, not through Get, so a source that implements only List will cause the
// reflector to fail.
type RuntimeClassSource interface {
	List(ctx context.Context, opts metav1.ListOptions) (*nodev1.RuntimeClassList, error)
	Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error)
}

// NodeV1Bridge implements NodeV1Interface. It embeds FakeNodeV1 so that verbs the
// edge does not serve keep their current behaviour rather than panicking.
type NodeV1Bridge struct {
	fakenodev1.FakeNodeV1
	Source RuntimeClassSource
}

// RuntimeClasses returns a RuntimeClass client backed by Source.
func (c *NodeV1Bridge) RuntimeClasses() typednodev1.RuntimeClassInterface {
	return &RuntimeClassBridge{
		RuntimeClassInterface: c.FakeNodeV1.RuntimeClasses(),
		Source:                c.Source,
	}
}

// RuntimeClassBridge implements the read path of RuntimeClassInterface.
//
// Note the embedded interface: any verb not overridden here is delegated to the
// fake rather than left nil, because a nil embedded interface would panic at the
// first call instead of degrading.
type RuntimeClassBridge struct {
	typednodev1.RuntimeClassInterface
	Source RuntimeClassSource
}

// List returns the RuntimeClasses known to the edge node.
func (c *RuntimeClassBridge) List(ctx context.Context, opts metav1.ListOptions) (*nodev1.RuntimeClassList, error) {
	return c.Source.List(ctx, opts)
}

// Watch streams RuntimeClass changes to the informer's reflector.
func (c *RuntimeClassBridge) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	return c.Source.Watch(ctx, opts)
}

// Get returns a single RuntimeClass by name, served from the same source as List
// so that a cold cache does not report a false NotFound.
func (c *RuntimeClassBridge) Get(ctx context.Context, name string, _ metav1.GetOptions) (*nodev1.RuntimeClass, error) {
	list, err := c.Source.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for i := range list.Items {
		if list.Items[i].Name == name {
			return &list.Items[i], nil
		}
	}
	return nil, apierrors.NewNotFound(nodev1.Resource("runtimeclasses"), name)
}
