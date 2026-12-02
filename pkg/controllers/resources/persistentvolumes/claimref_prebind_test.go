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

// Hand-over of a bound PV from one PVC to another inside the vCluster, the way it works upstream:
//  1. spec.claimRef of the PV is pointed at the new PVC, without UID (pre-bind)
//  2. the new PVC is created with spec.volumeName set to the PV
//  3. the old PVC is deleted
//
// or with the new PVC created first, and the claimRef moved with its UID.
//
// The host PV stays bound to the old host PVC until step 3, so the host claimRef must not be copied back over the
// moved claimRef in the meantime. Once the host PV is Released, it is moved to the new host PVC.
func TestPreBindClaimRefOnBoundPV(t *testing.T) {
	oldHostPvc := types.NamespacedName{Name: translate.Default.HostName(nil, "oldpvc", "test").Name, Namespace: "test"}
	newHostPvc := types.NamespacedName{Name: translate.Default.HostName(nil, "newpvc", "test").Name, Namespace: "test"}

	meta := metav1.ObjectMeta{
		Name: "testpv",
		Annotations: map[string]string{
			constants.HostClusterPersistentVolumeAnnotation: "testpv",
		},
	}
	pPvBound := &corev1.PersistentVolume{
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
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	pPvReleased := pPvBound.DeepCopy()
	pPvReleased.Status.Phase = corev1.VolumeReleased

	// step 1: claimRef moved to the new PVC, without UID
	vPvPreBound := &corev1.PersistentVolume{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{
				Kind:       "PersistentVolumeClaim",
				APIVersion: "v1",
				Name:       "newpvc",
				Namespace:  "test",
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	vPvPreBoundReleased := vPvPreBound.DeepCopy()
	vPvPreBoundReleased.Status.Phase = corev1.VolumeReleased

	// new PVC created first, claimRef moved with its UID
	vPvMoved := vPvPreBound.DeepCopy()
	vPvMoved.Spec.ClaimRef.UID = "virtual-new-pvc-uid"
	vPvMovedReleased := vPvMoved.DeepCopy()
	vPvMovedReleased.Status.Phase = corev1.VolumeReleased

	// a claimRef with a UID of no existing PVC is stale: the host claimRef wins
	vPvStale := vPvPreBound.DeepCopy()
	vPvStale.Spec.ClaimRef.UID = "deleted-pvc-uid"

	oldVPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "oldpvc", Namespace: "test", UID: "virtual-old-pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "testpv"},
	}
	oldPPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: oldHostPvc.Name, Namespace: oldHostPvc.Namespace, UID: "old-host-pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "testpv"},
	}
	newVPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "newpvc", Namespace: "test", UID: "virtual-new-pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "testpv"},
	}
	newPPvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: newHostPvc.Name, Namespace: newHostPvc.Namespace, UID: "host-new-pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "testpv"},
	}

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

	assertVirtualPreBound := func(t *testing.T, gotV *corev1.PersistentVolume) {
		assert.Assert(t, gotV.Spec.ClaimRef != nil)
		assert.Equal(t, gotV.Spec.ClaimRef.Name, "newpvc", "pre-bind of virtual PV was reverted")
		assert.Equal(t, gotV.Spec.ClaimRef.Namespace, "test")
	}
	assertHostOnOldPvc := func(t *testing.T, gotP *corev1.PersistentVolume) {
		assert.Assert(t, gotP.Spec.ClaimRef != nil)
		assert.Equal(t, gotP.Spec.ClaimRef.Name, oldHostPvc.Name)
		assert.Equal(t, string(gotP.Spec.ClaimRef.UID), "old-host-pvc-uid")
	}

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name:                 "step 1: claimRef pre-bound to a PVC that does not exist yet, host PV Bound",
			InitialVirtualState:  []runtime.Object{vPvPreBound, oldVPvc},
			InitialPhysicalState: []runtime.Object{pPvBound, oldPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assertVirtualPreBound(t, gotV)
				assert.Equal(t, string(gotV.Spec.ClaimRef.UID), "")
				assertHostOnOldPvc(t, gotP)
			},
		},
		{
			Name:                 "step 2: new PVC created, host PV still Bound to the old host PVC",
			InitialVirtualState:  []runtime.Object{vPvPreBound, oldVPvc, newVPvc},
			InitialPhysicalState: []runtime.Object{pPvBound, oldPPvc, newPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assertVirtualPreBound(t, gotV)
				assertHostOnOldPvc(t, gotP)
			},
		},
		{
			Name:                 "step 3: old PVC deleted, host PV Released and moved to the new host PVC",
			InitialVirtualState:  []runtime.Object{vPvPreBoundReleased, newVPvc},
			InitialPhysicalState: []runtime.Object{pPvReleased, newPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assertVirtualPreBound(t, gotV)

				assert.Assert(t, gotP.Spec.ClaimRef != nil)
				assert.Equal(t, gotP.Spec.ClaimRef.Name, newHostPvc.Name)
				assert.Equal(t, gotP.Spec.ClaimRef.Namespace, newHostPvc.Namespace)
				assert.Equal(t, string(gotP.Spec.ClaimRef.UID), "", "host claimRef must be pre-bound without UID")
			},
		},
		{
			Name:                 "new PVC created first, claimRef moved with its UID, host PV Bound",
			InitialVirtualState:  []runtime.Object{vPvMoved, oldVPvc, newVPvc},
			InitialPhysicalState: []runtime.Object{pPvBound, oldPPvc, newPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assertVirtualPreBound(t, gotV)
				assert.Equal(t, string(gotV.Spec.ClaimRef.UID), "virtual-new-pvc-uid")
				assertHostOnOldPvc(t, gotP)
			},
		},
		{
			Name:                 "claimRef moved with UID, old PVC deleted, host PV Released and moved to the new host PVC",
			InitialVirtualState:  []runtime.Object{vPvMovedReleased, newVPvc},
			InitialPhysicalState: []runtime.Object{pPvReleased, newPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assertVirtualPreBound(t, gotV)

				assert.Assert(t, gotP.Spec.ClaimRef != nil)
				assert.Equal(t, gotP.Spec.ClaimRef.Name, newHostPvc.Name)
				assert.Equal(t, gotP.Spec.ClaimRef.Namespace, newHostPvc.Namespace)
				assert.Equal(t, string(gotP.Spec.ClaimRef.UID), "", "host claimRef must be pre-bound without UID")
			},
		},
		{
			Name:                 "claimRef with a stale UID pointing at another PVC is reverted to the host claimRef",
			InitialVirtualState:  []runtime.Object{vPvStale, oldVPvc, newVPvc},
			InitialPhysicalState: []runtime.Object{pPvBound, oldPPvc, newPPvc},
			Sync: func(ctx *synccontext.RegisterContext) {
				gotV, gotP := runSync(t, ctx)
				assert.Assert(t, gotV.Spec.ClaimRef != nil)
				assert.Equal(t, gotV.Spec.ClaimRef.Name, "oldpvc")
				assert.Equal(t, string(gotV.Spec.ClaimRef.UID), "virtual-old-pvc-uid")
				assertHostOnOldPvc(t, gotP)
			},
		},
	})
}
