package persistentvolumeclaims

import (
	"testing"
	"time"

	"github.com/loft-sh/vcluster/pkg/config"
	"github.com/loft-sh/vcluster/pkg/constants"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// When the virtual PV is patched to Retain and the PVC is deleted right after, the PVC syncer can
// delete the host PVC before the PV syncer has copied Retain to the host PV. The host PV would then
// be reclaimed with Delete and the volume lost, so the PVC syncer must set Retain on the host PV
// before deleting the host PVC.
func TestHostPVRetainedBeforeHostPVCDeletion(t *testing.T) {
	vMeta := metav1.ObjectMeta{Name: "testpvc", Namespace: "testns"}
	hostName := translate.Default.HostName(nil, vMeta.Name, vMeta.Namespace).Name
	pvName := "pvc-1234"

	vPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:              vMeta.Name,
			Namespace:         vMeta.Namespace,
			Finalizers:        []string{pvcProtectionFinalizer},
			DeletionTimestamp: &metav1.Time{Time: time.Now()},
		},
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
	}
	pPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      hostName,
			Namespace: "test",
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
		Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
	}
	pvMeta := metav1.ObjectMeta{
		Name:        pvName,
		Annotations: map[string]string{constants.HostClusterPersistentVolumeAnnotation: pvName},
	}
	vPv := &corev1.PersistentVolume{
		ObjectMeta: pvMeta,
		Spec:       corev1.PersistentVolumeSpec{PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain},
	}
	pPv := &corev1.PersistentVolume{
		ObjectMeta: pvMeta,
		Spec:       corev1.PersistentVolumeSpec{PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete},
	}

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name:                 "virtual PV Retain is applied to host PV before host PVC is deleted",
			InitialVirtualState:  []runtime.Object{vPvc, vPv},
			InitialPhysicalState: []runtime.Object{pPvc, pPv},
			AdjustConfig: func(vConfig *config.VirtualClusterConfig) {
				vConfig.Sync.ToHost.PersistentVolumes.Enabled = true
			},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncCtx, syncer := syncertesting.FakeStartSyncer(t, ctx, New)

				vObj := &corev1.PersistentVolumeClaim{}
				assert.NilError(t, syncCtx.VirtualClient.Get(ctx, types.NamespacedName{Name: vMeta.Name, Namespace: vMeta.Namespace}, vObj))
				pObj := &corev1.PersistentVolumeClaim{}
				assert.NilError(t, syncCtx.PhysicalClient.Get(ctx, types.NamespacedName{Name: hostName, Namespace: "test"}, pObj))

				_, err := syncer.(*persistentVolumeClaimSyncer).Sync(syncCtx, synccontext.NewSyncEvent(pObj, vObj))
				assert.NilError(t, err)

				gotPv := &corev1.PersistentVolume{}
				assert.NilError(t, syncCtx.PhysicalClient.Get(ctx, types.NamespacedName{Name: pvName}, gotPv))
				assert.Equal(t, gotPv.Spec.PersistentVolumeReclaimPolicy, corev1.PersistentVolumeReclaimRetain)

				err = syncCtx.PhysicalClient.Get(ctx, types.NamespacedName{Name: hostName, Namespace: "test"}, &corev1.PersistentVolumeClaim{})
				assert.Assert(t, err != nil, "host PVC should have been deleted")
			},
		},
	})
}
