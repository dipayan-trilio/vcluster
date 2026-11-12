package persistentvolumeclaims

import (
	"testing"
	"time"

	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// When a PVC is force deleted inside the vCluster (finalizer removed), the host PVC stays
// Terminating because the host pvc-protection finalizer is held by a completed host pod.
// The syncer must mirror the force delete by dropping only the pvc-protection finalizer.
func TestForceDeletedVirtualPVCReleasesHostPVC(t *testing.T) {
	vMeta := metav1.ObjectMeta{Name: "testpvc", Namespace: "testns"}
	hostName := translate.Default.HostName(nil, vMeta.Name, vMeta.Namespace).Name
	pPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              hostName,
			Namespace:         "test",
			DeletionTimestamp: &metav1.Time{Time: time.Now()},
			Finalizers:        []string{pvcProtectionFinalizer, "example.com/host-backup"},
			Annotations: map[string]string{
				translate.NameAnnotation:          vMeta.Name,
				translate.NamespaceAnnotation:     vMeta.Namespace,
				translate.KindAnnotation:          corev1.SchemeGroupVersion.WithKind("PersistentVolumeClaim").String(),
				translate.HostNamespaceAnnotation: "test",
				translate.HostNameAnnotation:      hostName,
			},
			Labels: map[string]string{
				translate.MarkerLabel:    translate.VClusterName,
				translate.NamespaceLabel: vMeta.Namespace,
			},
		},
	}
	unmanaged := pPvc.DeepCopy()
	unmanaged.Labels = nil
	unmanaged.Annotations = nil

	run := func(name string, host *corev1.PersistentVolumeClaim, wantFinalizers []string) *syncertesting.SyncTest {
		return &syncertesting.SyncTest{
			Name:                 name,
			InitialPhysicalState: []runtime.Object{host},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)

				pObj := &corev1.PersistentVolumeClaim{}
				assert.NilError(t, syncCtx.PhysicalClient.Get(ctx, types.NamespacedName{Name: hostName, Namespace: "test"}, pObj))

				_, err := syncer.(*persistentVolumeClaimSyncer).SyncToVirtual(syncCtx, synccontext.NewSyncToVirtualEvent(pObj))
				assert.NilError(t, err)

				got := &corev1.PersistentVolumeClaim{}
				assert.NilError(t, syncCtx.PhysicalClient.Get(ctx, types.NamespacedName{Name: hostName, Namespace: "test"}, got))
				assert.DeepEqual(t, got.Finalizers, wantFinalizers)
			},
		}
	}

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		run("managed host PVC: drop only pvc-protection", pPvc, []string{"example.com/host-backup"}),
		run("unmanaged host PVC: untouched", unmanaged, []string{pvcProtectionFinalizer, "example.com/host-backup"}),
	})
}
