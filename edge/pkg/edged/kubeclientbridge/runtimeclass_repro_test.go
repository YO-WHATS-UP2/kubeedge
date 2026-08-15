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

package kubeclientbridge

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	nodev1 "k8s.io/api/node/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakekube "k8s.io/client-go/kubernetes/fake"
	fakenodev1 "k8s.io/client-go/kubernetes/typed/node/v1/fake"
	"k8s.io/kubernetes/pkg/kubelet/runtimeclass"

	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
)

// TestNodeV1FallsThroughToFake documents that the bridge does not override
// NodeV1(), so it resolves to the embedded fake clientset rather than anything
// backed by MetaManager.
func TestNodeV1FallsThroughToFake(t *testing.T) {
	assert := assert.New(t)

	clientset := NewSimpleClientset(client.New()).(*Clientset)

	// CoreV1 is bridged to MetaManager; NodeV1 is not overridden at all.
	assert.IsType(&fakenodev1.FakeNodeV1{}, clientset.NodeV1(),
		"NodeV1() is expected to fall through to the embedded fake clientset")
}

// TestRuntimeClassListIsSilentlyEmpty is the important one: the fall-through does
// not error, it reports an empty cluster. That is what makes the bug invisible.
func TestRuntimeClassListIsSilentlyEmpty(t *testing.T) {
	assert := assert.New(t)

	clientset := NewSimpleClientset(client.New())

	list, err := clientset.NodeV1().RuntimeClasses().List(context.TODO(), metav1.ListOptions{})

	assert.NoError(err, "no error is returned - the failure is silent")
	assert.Empty(list.Items, "the bridge reports zero RuntimeClasses")
}

// TestLookupRuntimeHandlerFailsThroughBridge reproduces the exact chain kubelet
// walks: kubelet.go builds a runtimeclass.Manager over kubeDeps.KubeClient (the
// bridge), the informer syncs zero objects, and the handler lookup that
// kuberuntime_sandbox.go performs before RunPodSandbox returns NotFound.
func TestLookupRuntimeHandlerFailsThroughBridge(t *testing.T) {
	assert := assert.New(t)

	clientset := NewSimpleClientset(client.New())
	manager := runtimeclass.NewManager(clientset)

	stopCh := make(chan struct{})
	defer close(stopCh)
	manager.Start(stopCh)

	synced := make(chan struct{})
	go func() {
		manager.WaitForCacheSync(stopCh)
		close(synced)
	}()
	select {
	case <-synced:
	case <-time.After(30 * time.Second):
		t.Fatal("informer never synced")
	}

	name := "kata"
	handler, err := manager.LookupRuntimeHandler(&name)

	assert.Error(err)
	assert.True(apierrors.IsNotFound(err),
		"expected NotFound, which kuberuntime_sandbox.go turns into a fatal sandbox error; got %v", err)
	assert.Empty(handler)
}

// TestLookupRuntimeHandlerSucceedsWhenClientCanSeeTheObject is the control case.
// The same runtimeclass.Manager resolves the handler correctly when the client it
// is given can actually see the RuntimeClass. This isolates the defect to the
// bridge rather than to kubelet's manager.
func TestLookupRuntimeHandlerSucceedsWhenClientCanSeeTheObject(t *testing.T) {
	assert := assert.New(t)

	kata := &nodev1.RuntimeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "kata"},
		Handler:    "kata-qemu",
	}
	manager := runtimeclass.NewManager(fakekube.NewSimpleClientset(kata))

	stopCh := make(chan struct{})
	defer close(stopCh)
	manager.Start(stopCh)

	synced := make(chan struct{})
	go func() {
		manager.WaitForCacheSync(stopCh)
		close(synced)
	}()
	select {
	case <-synced:
	case <-time.After(30 * time.Second):
		t.Fatal("informer never synced")
	}

	name := "kata"
	handler, err := manager.LookupRuntimeHandler(&name)

	assert.NoError(err)
	assert.Equal("kata-qemu", handler,
		"the handler string that would be passed to RunPodSandbox")
}
