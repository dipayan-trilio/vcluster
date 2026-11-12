package persistentvolumes

import (
	"testing"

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

// When an admin clears spec.claimRef on a Released Retain PV inside the vCluster,
// the host PV claimRef must be cleared too, and the host PVC claimRef must never be
// copied back into the virtual PV. This must hold even when VirtualOld already
// reflects the cleared claimRef (syncer restart, or a second reconcile racing a
// stale host informer).
func TestClearClaimRefOnReleasedRetainPV(t *testing.T) {
	hostPvcRef := &corev1.ObjectReference{
		Kind:      "PersistentVolumeClaim",
		Name:      translate.Default.HostName(nil, "testpvc", "test").Name,
		Namespace: "test",
		UID:       "host-pvc-uid",
	}
	meta := metav1.ObjectMeta{
		Name: "testpv",
		Annotations: map[string]string{
			constants.HostClusterPersistentVolumeAnnotation: "testpv",
		},
	}
	pPv := &corev1.PersistentVolume{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef:                      hostPvcRef,
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
	vPv := &corev1.PersistentVolume{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}

	// race: host PVC still terminating, so host PV is still Bound with the host claimRef
	pPvBound := pPv.DeepCopy()
	pPvBound.Status.Phase = corev1.VolumeBound
	vPvBound := vPv.DeepCopy()
	vPvBound.Status.Phase = corev1.VolumeBound

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name:                 "claimRef cleared in virtual while host PV still Bound to terminating host PVC",
			InitialVirtualState:  []runtime.Object{vPvBound},
			InitialPhysicalState: []runtime.Object{pPvBound},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)

				pObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, pObj))
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.Sync(syncContext, synccontext.NewSyncEventWithOld(pObj.DeepCopy(), pObj.DeepCopy(), vObj.DeepCopy(), vObj.DeepCopy()))
				assert.NilError(t, err)

				gotV := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotV))
				assert.Assert(t, gotV.Spec.ClaimRef == nil, "virtual PV got host claimRef %+v", gotV.Spec.ClaimRef)

				// host is untouched while its PVC still exists; it gets cleared once the host PV is Released
				gotP := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotP))
				assert.Assert(t, gotP.Spec.ClaimRef != nil)
			},
		},
		{
			Name:                 "claimRef cleared in virtual, VirtualOld also cleared",
			InitialVirtualState:  []runtime.Object{vPv},
			InitialPhysicalState: []runtime.Object{pPv},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)

				pObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, pObj))
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.Sync(syncContext, synccontext.NewSyncEventWithOld(pObj.DeepCopy(), pObj.DeepCopy(), vObj.DeepCopy(), vObj.DeepCopy()))
				assert.NilError(t, err)

				gotV := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotV))
				assert.Assert(t, gotV.Spec.ClaimRef == nil, "virtual PV got claimRef %+v", gotV.Spec.ClaimRef)

				gotP := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotP))
				assert.Assert(t, gotP.Spec.ClaimRef == nil, "host PV still has claimRef %+v", gotP.Spec.ClaimRef)
			},
		},
	})
}
