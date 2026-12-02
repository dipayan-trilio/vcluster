package persistentvolumes

import (
	"testing"

	"github.com/loft-sh/vcluster/pkg/constants"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	syncertesting "github.com/loft-sh/vcluster/pkg/syncer/testing"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"gotest.tools/assert"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// A dynamically provisioned PV (reclaim policy Delete) is deleted in the vCluster together with its PVC, as upstream:
// the virtual PV gets a deletionTimestamp, but keeps the kubernetes.io/pv-protection finalizer while it is Bound. The
// host PVC is deleted and the host deletes the host PV. The host PV must still be synced, otherwise its deletion
// never reaches the virtual PV, which stays Terminating forever (the PV binder of the vCluster is disabled).
func TestDeleteBoundPVWithPVC(t *testing.T) {
	hostPvc := types.NamespacedName{Name: translate.Default.HostName(nil, "testpvc", "test").Name, Namespace: "test"}
	deletionTimestamp := metav1.Now()

	pPv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "testpv"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{
				Kind:      "PersistentVolumeClaim",
				Name:      hostPvc.Name,
				Namespace: hostPvc.Namespace,
				UID:       "host-pvc-uid",
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	vPvDeleting := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "testpv",
			Finalizers:        []string{"kubernetes.io/pv-protection"},
			DeletionTimestamp: &deletionTimestamp,
			Annotations: map[string]string{
				constants.HostClusterPersistentVolumeAnnotation: "testpv",
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{
				Kind:      "PersistentVolumeClaim",
				Name:      "testpvc",
				Namespace: "test",
				UID:       "virtual-pvc-uid",
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}

	pPvReleased := pPv.DeepCopy()
	pPvReleased.Status.Phase = corev1.VolumeReleased
	vPvBound := vPvDeleting.DeepCopy()
	vPvBound.DeletionTimestamp = nil
	vPvBound.Finalizers = nil
	vPvReleased := vPvBound.DeepCopy()
	vPvReleased.Status.Phase = corev1.VolumeReleased

	syncertesting.RunTests(t, []*syncertesting.SyncTest{
		{
			Name:                 "host PV of a deleted virtual PVC is synced while the virtual PV is being deleted",
			InitialVirtualState:  []runtime.Object{vPvDeleting},
			InitialPhysicalState: []runtime.Object{pPv},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				managed, err := syncer.IsManaged(syncContext, pPv.DeepCopy())
				assert.NilError(t, err)
				assert.Assert(t, managed, "host PV must be synced while the virtual PV is being deleted")

				// deleted on the host, the event must still reach the virtual PV
				deletedPPv := pPv.DeepCopy()
				deletedPPv.DeletionTimestamp = &deletionTimestamp
				managed, err = syncer.IsManaged(syncContext, deletedPPv)
				assert.NilError(t, err)
				assert.Assert(t, managed, "deletion of the host PV must reach the virtual PV")
			},
		},
		{
			Name:                 "host PV with reclaim policy Delete of a deleted virtual PVC is not adopted without virtual PV",
			InitialPhysicalState: []runtime.Object{pPv},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				managed, err := syncer.IsManaged(syncContext, pPv.DeepCopy())
				assert.NilError(t, err)
				assert.Assert(t, !managed)
			},
		},
		{
			Name:                "virtual PV is released once the host PV is gone",
			InitialVirtualState: []runtime.Object{vPvDeleting},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.SyncToHost(syncContext, synccontext.NewSyncToHostEvent(vObj))
				assert.NilError(t, err)

				err = syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj)
				assert.Assert(t, kerrors.IsNotFound(err), "virtual PV must be gone, got %v", err)
			},
		},
		{
			// only the PVC is deleted: the host PV is Released and deleted by the host shortly after
			Name:                 "Released host PV of a deleted virtual PVC is synced while the virtual PV exists",
			InitialVirtualState:  []runtime.Object{vPvReleased},
			InitialPhysicalState: []runtime.Object{pPvReleased},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				managed, err := syncer.IsManaged(syncContext, pPvReleased.DeepCopy())
				assert.NilError(t, err)
				assert.Assert(t, managed, "deletion of the Released host PV must reach the virtual PV")
			},
		},
		{
			Name:                 "Bound host PV of a deleted virtual PVC is not synced, if the virtual PV isn't being deleted",
			InitialVirtualState:  []runtime.Object{vPvBound},
			InitialPhysicalState: []runtime.Object{pPv},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				managed, err := syncer.IsManaged(syncContext, pPv.DeepCopy())
				assert.NilError(t, err)
				assert.Assert(t, !managed)
			},
		},
		{
			Name:                "Released virtual PV is deleted once the host PV is gone",
			InitialVirtualState: []runtime.Object{vPvReleased},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.SyncToHost(syncContext, &synccontext.SyncToHostEvent[*corev1.PersistentVolume]{
					HostOld: pPvReleased.DeepCopy(),
					Virtual: vObj,
				})
				assert.NilError(t, err)

				err = syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj)
				assert.Assert(t, kerrors.IsNotFound(err), "virtual PV must be gone, got %v", err)
			},
		},
		{
			// e.g. after a restart of the syncer, which didn't see the host PV anymore
			Name:                "Released virtual PV is deleted if the host PV is gone, without the old host PV",
			InitialVirtualState: []runtime.Object{vPvReleased},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.SyncToHost(syncContext, synccontext.NewSyncToHostEvent(vObj))
				assert.NilError(t, err)

				err = syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj)
				assert.Assert(t, kerrors.IsNotFound(err), "virtual PV must be gone, got %v", err)
			},
		},
		{
			Name:                "Bound virtual PV of the host is kept if the host PV is gone",
			InitialVirtualState: []runtime.Object{vPvBound},
			Sync: func(ctx *synccontext.RegisterContext) {
				syncContext, syncer := newFakeSyncer(t, ctx)
				vObj := &corev1.PersistentVolume{}
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))

				_, err := syncer.SyncToHost(syncContext, synccontext.NewSyncToHostEvent(vObj))
				assert.NilError(t, err)
				assert.NilError(t, syncContext.VirtualClient.Get(ctx, types.NamespacedName{Name: "testpv"}, vObj))
			},
		},
	})
}
