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

// When an admin points spec.claimRef of a Released Retain PV inside the vCluster at a
// different (already existing) virtual PVC, the host PV must be pre-bound to the matching
// host PVC so that the host PV binder can bind them. The virtual UID must not be copied to
// the host, and the edit must not be reverted by the host claimRef.
func TestRebindClaimRefOnReleasedRetainPV(t *testing.T) {
	// translate.Default is only set up inside RunTests, so the host namespace is spelled out here
	oldHostPvc := types.NamespacedName{Name: translate.Default.HostName(nil, "oldpvc", "test").Name, Namespace: "test"}
	newHostPvc := types.NamespacedName{Name: translate.Default.HostName(nil, "newpvc", "test").Name, Namespace: "test"}

	meta := metav1.ObjectMeta{
		Name: "testpv",
		Annotations: map[string]string{
			constants.HostClusterPersistentVolumeAnnotation: "testpv",
		},
	}
	pPv := &corev1.PersistentVolume{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{
				Kind:      "PersistentVolumeClaim",
				Name:      oldHostPvc.Name,
				Namespace: oldHostPvc.Namespace,
				UID:       "old-host-pvc-uid",
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
	vPv := &corev1.PersistentVolume{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{
				Kind:      "PersistentVolumeClaim",
				Name:      "newpvc",
				Namespace: "test",
				UID:       "virtual-new-pvc-uid",
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
	vPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "newpvc", Namespace: "test", UID: "virtual-new-pvc-uid"},
	}
	pPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: newHostPvc.Name, Namespace: newHostPvc.Namespace, UID: "host-new-pvc-uid"},
	}

	// virtual claimRef points at a PVC that does not exist in the vCluster: leave host alone
	vPvMissingPvc := vPv.DeepCopy()
	vPvMissingPvc.Spec.ClaimRef.Name = "doesnotexist"

	runSync := func(t *testing.T, ctx *synccontext.RegisterContext) (*corev1.PersistentVolume, *corev1.PersistentVolume) {
		syncContext, syncer := newFakeSyncer(t, ctx)

		pObj := &corev1.PersistentVolume{}
		assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, pObj))
		vObj := &corev1.PersistentVolume{}
		assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

		_, err := syncer.Sync(syncContext, synccontext.NewSyncEventWithOld(pObj.DeepCopy(), pObj.DeepCopy(), vObj.DeepCopy(), vObj.DeepCopy()))
		assert.NilError(t, err)

		gotV := &corev1.PersistentVolume{}
		assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotV))
		gotP := &corev1.PersistentVolume{}
		assert.NilError(t, syncContext.PhysicalClient.Get(ctx, types.NamespacedName{Name: "testpv"}, gotP))
		return gotV, gotP
	}

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name:                 "claimRef changed in virtual to another existing PVC",
			InitialVirtualState:  []runtime.Object{vPv, vPvc},
			InitialPhysicalState: []runtime.Object{pPv, pPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)

				assert.Assert(t, gotP.Spec.ClaimRef != nil)
				assert.Equal(t, gotP.Spec.ClaimRef.Name, newHostPvc.Name)
				assert.Equal(t, gotP.Spec.ClaimRef.Namespace, newHostPvc.Namespace)
				assert.Equal(t, string(gotP.Spec.ClaimRef.UID), "", "host claimRef must be pre-bound without UID")

				assert.Assert(t, gotV.Spec.ClaimRef != nil)
				assert.Equal(t, gotV.Spec.ClaimRef.Name, "newpvc")
				assert.Equal(t, gotV.Spec.ClaimRef.Namespace, "test")
			},
		},
		{
			Name:                 "claimRef changed in virtual to a PVC that does not exist",
			InitialVirtualState:  []runtime.Object{vPvMissingPvc},
			InitialPhysicalState: []runtime.Object{pPv},
			Sync: func(ctx *synccontext.RegisterContext) {
				_, gotP := runSync(t, ctx)

				assert.Assert(t, gotP.Spec.ClaimRef != nil)
				assert.Equal(t, gotP.Spec.ClaimRef.Name, oldHostPvc.Name)
				assert.Equal(t, string(gotP.Spec.ClaimRef.UID), "old-host-pvc-uid")
			},
		},
	})
}
