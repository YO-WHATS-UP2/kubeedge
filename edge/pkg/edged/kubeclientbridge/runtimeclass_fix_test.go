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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/kubernetes/pkg/kubelet/runtimeclass"

	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
)

// stubSource stands in for the real backend (MetaServer/Application, or a
// MetaManager message client). The point of the test is that kubelet needs
// nothing beyond a source that can List and Watch.
type stubSource struct {
	items   []nodev1.RuntimeClass
	watcher *watch.FakeWatcher
}

func (s *stubSource) List(_ context.Context, _ metav1.ListOptions) (*nodev1.RuntimeClassList, error) {
	return &nodev1.RuntimeClassList{
		ListMeta: metav1.ListMeta{ResourceVersion: "1"},
		Items:    s.items,
	}, nil
}

func (s *stubSource) Watch(_ context.Context, _ metav1.ListOptions) (watch.Interface, error) {
	return s.watcher, nil
}

func syncedManager(t *testing.T, m *runtimeclass.Manager, stopCh <-chan struct{}) {
	t.Helper()
	m.Start(stopCh)
	synced := make(chan struct{})
	go func() {
		m.WaitForCacheSync(stopCh)
		close(synced)
	}()
	select {
	case <-synced:
	case <-time.After(30 * time.Second):
		t.Fatal("informer never synced")
	}
}

// TestBridgedNodeV1ResolvesHandler is the proof that bridging NodeV1() is
// sufficient: the unmodified kubelet runtimeclass.Manager resolves the handler
// that kuberuntime_sandbox.go passes to RunPodSandbox.
func TestBridgedNodeV1ResolvesHandler(t *testing.T) {
	assert := assert.New(t)

	w := watch.NewFake()
	defer w.Stop()

	clientset := NewSimpleClientset(client.New()).(*Clientset)
	clientset.RuntimeClassSource = &stubSource{
		items: []nodev1.RuntimeClass{
			{ObjectMeta: metav1.ObjectMeta{Name: "kata", ResourceVersion: "1"}, Handler: "kata-qemu"},
		},
		watcher: w,
	}

	manager := runtimeclass.NewManager(clientset)
	stopCh := make(chan struct{})
	defer close(stopCh)
	syncedManager(t, manager, stopCh)

	name := "kata"
	handler, err := manager.LookupRuntimeHandler(&name)

	assert.NoError(err)
	assert.Equal("kata-qemu", handler)
}

// TestBridgedNodeV1StillNotFoundForUnknownClass confirms the graceful-failure path
// survives the fix: an absent RuntimeClass must still be NotFound, not "".
func TestBridgedNodeV1StillNotFoundForUnknownClass(t *testing.T) {
	assert := assert.New(t)

	w := watch.NewFake()
	defer w.Stop()

	clientset := NewSimpleClientset(client.New()).(*Clientset)
	clientset.RuntimeClassSource = &stubSource{
		items: []nodev1.RuntimeClass{
			{ObjectMeta: metav1.ObjectMeta{Name: "kata", ResourceVersion: "1"}, Handler: "kata-qemu"},
		},
		watcher: w,
	}

	manager := runtimeclass.NewManager(clientset)
	stopCh := make(chan struct{})
	defer close(stopCh)
	syncedManager(t, manager, stopCh)

	missing := "does-not-exist"
	handler, err := manager.LookupRuntimeHandler(&missing)

	assert.Error(err)
	assert.Empty(handler)
}

// TestEmptyRuntimeClassNameStillUsesDefaultHandler guards the regression risk that
// matters most operationally: pods without a RuntimeClass must keep working.
func TestEmptyRuntimeClassNameStillUsesDefaultHandler(t *testing.T) {
	assert := assert.New(t)

	w := watch.NewFake()
	defer w.Stop()

	clientset := NewSimpleClientset(client.New()).(*Clientset)
	clientset.RuntimeClassSource = &stubSource{watcher: w}

	manager := runtimeclass.NewManager(clientset)
	stopCh := make(chan struct{})
	defer close(stopCh)
	syncedManager(t, manager, stopCh)

	handler, err := manager.LookupRuntimeHandler(nil)
	assert.NoError(err)
	assert.Empty(handler, "nil runtimeClassName must resolve to the default handler")

	empty := ""
	handler, err = manager.LookupRuntimeHandler(&empty)
	assert.NoError(err)
	assert.Empty(handler)
}
