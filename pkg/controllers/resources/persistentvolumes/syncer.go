package persistentvolumes

import (
	"context"
	"fmt"
	"time"

	"github.com/loft-sh/vcluster/pkg/constants"
	"github.com/loft-sh/vcluster/pkg/mappings"
	"github.com/loft-sh/vcluster/pkg/patcher"
	"github.com/loft-sh/vcluster/pkg/pro"
	"github.com/loft-sh/vcluster/pkg/syncer"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	"github.com/loft-sh/vcluster/pkg/syncer/translator"
	syncertypes "github.com/loft-sh/vcluster/pkg/syncer/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	"github.com/loft-sh/vcluster/pkg/util/translate"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	LockPersistentVolume = "vcluster.loft.sh/lock"
)

func NewSyncer(ctx *synccontext.RegisterContext) (syncertypes.Object, error) {
	mapper, err := ctx.Mappings.ByGVK(mappings.PersistentVolumes())
	if err != nil {
		return nil, err
	}

	return &persistentVolumeSyncer{
		GenericTranslator: translator.NewGenericTranslator(ctx, "persistentvolume", &corev1.PersistentVolume{}, mapper),

		excludedAnnotations: []string{
			constants.HostClusterPersistentVolumeAnnotation,
		},

		virtualClient: ctx.VirtualManager.GetClient(),
	}, nil
}

func mapPVCs(_ context.Context, obj client.Object) []reconcile.Request {
	pvc, ok := obj.(*corev1.PersistentVolumeClaim)
	if !ok {
		return nil
	}

	if pvc.Spec.VolumeName != "" {
		return []reconcile.Request{
			{
				NamespacedName: types.NamespacedName{
					Name: pvc.Spec.VolumeName,
				},
			},
		}
	}

	return nil
}

type persistentVolumeSyncer struct {
	syncertypes.GenericTranslator
	virtualClient       client.Client
	excludedAnnotations []string
}

var _ syncertypes.ControllerModifier = &persistentVolumeSyncer{}

func (s *persistentVolumeSyncer) ModifyController(_ *synccontext.RegisterContext, builder *builder.Builder) (*builder.Builder, error) {
	return builder.Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(mapPVCs)), nil
}

var _ syncertypes.OptionsProvider = &persistentVolumeSyncer{}

func (s *persistentVolumeSyncer) Options() *syncertypes.Options {
	return &syncertypes.Options{
		DisableUIDDeletion: true,
		ObjectCaching:      true,
	}
}

var _ syncertypes.Syncer = &persistentVolumeSyncer{}

func (s *persistentVolumeSyncer) Syncer() syncertypes.Sync[client.Object] {
	return syncer.ToGenericSyncer(s)
}

func (s *persistentVolumeSyncer) SyncToHost(ctx *synccontext.SyncContext, event *synccontext.SyncToHostEvent[*corev1.PersistentVolume]) (ctrl.Result, error) {
	if event.HostOld != nil || event.Virtual.DeletionTimestamp != nil {
		if len(event.Virtual.Finalizers) > 0 {
			// delete the finalizer here so that the object can be deleted
			event.Virtual.Finalizers = []string{}
			ctx.Log.Infof("remove virtual persistent volume %s finalizers, because object should get deleted", event.Virtual.Name)
			return ctrl.Result{}, ctx.VirtualClient.Update(ctx, event.Virtual)
		}

		return patcher.DeleteVirtualObject(ctx, event.Virtual, event.HostOld, "host object should get deleted")
	}

	// If admin cleared ClaimRef on virtual PV, propagate to host PV
	if event.Virtual.Spec.ClaimRef == nil {
		pPV := &corev1.PersistentVolume{}
		err := ctx.PhysicalClient.Get(ctx.Context, types.NamespacedName{Name: event.Virtual.Name}, pPV)
		if err == nil && pPV.Spec.ClaimRef != nil && pPV.Status.Phase == corev1.VolumeReleased {
			updated := pPV.DeepCopy()
			updated.Spec.ClaimRef = nil
			err = ctx.PhysicalClient.Update(ctx.Context, updated)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("clear host ClaimRef: %w", err)
			}
		}
	}

	// If this PV originated from the host, don't push changes back to host
	if event.Virtual.Annotations != nil && event.Virtual.Annotations[constants.HostClusterPersistentVolumeAnnotation] != "" {
		// The released host PV is gone (e.g. reclaimed with policy Delete, while the syncer wasn't watching it), so is
		// the virtual PV. Nothing else cleans it up, the PersistentVolume binder of the virtual cluster is disabled.
		if event.Virtual.Status.Phase == corev1.VolumeReleased || event.Virtual.Status.Phase == corev1.VolumeFailed {
			return patcher.DeleteVirtualObject(ctx, event.Virtual, nil, "released host persistent volume is gone")
		}
		return ctrl.Result{}, nil
	}

	pPv, err := s.translate(ctx, event.Virtual)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Apply pro patches
	err = pro.ApplyPatchesHostObject(ctx, nil, pPv, event.Virtual, ctx.Config.Sync.ToHost.PersistentVolumes.Patches, false)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error applying patches: %w", err)
	}

	return patcher.CreateHostObject(ctx, event.Virtual, pPv, nil, true)
}

func (s *persistentVolumeSyncer) Sync(ctx *synccontext.SyncContext, event *synccontext.SyncEvent[*corev1.PersistentVolume]) (_ ctrl.Result, retErr error) {
	// check if locked
	if event.Virtual.Annotations != nil && event.Virtual.Annotations[LockPersistentVolume] != "" {
		t := &metav1.Time{}
		err := t.UnmarshalText([]byte(event.Virtual.Annotations[LockPersistentVolume]))
		if err != nil {
			ctx.Log.Debugf("error parsing %s: %v", LockPersistentVolume, err)
		} else if t.Add(time.Minute).After(time.Now()) {
			ctx.Log.Debugf("requeue because persistent volume %s is locked", event.Virtual.Name)
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	}

	// check if objects are getting deleted
	if event.Virtual.GetDeletionTimestamp() != nil {
		if event.Host.GetDeletionTimestamp() == nil {
			// check if the PV is dynamically provisioned and the reclaim policy is Delete
			if event.Virtual.Spec.ClaimRef == nil || event.Virtual.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
				_, err := patcher.DeleteHostObject(ctx, event.Host, event.Virtual, "virtual persistent volume is deleted")
				if err != nil {
					return ctrl.Result{}, err
				}
			}
		}

		ctx.Log.Infof("requeue because persistent volume %s, has to be deleted", event.Virtual.Name)
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	// if host PV is being deleted, delete the virtual PV too
	if event.Host.GetDeletionTimestamp() != nil {
		if event.Virtual.GetDeletionTimestamp() == nil {
			return patcher.DeleteVirtualObject(ctx, event.Virtual, event.Host, "host persistent volume is being deleted")
		}
		return ctrl.Result{}, nil
	}

	// check if the persistent volume should get synced
	sync, vPvc, err := s.shouldSync(ctx, event.Host)
	if err != nil {
		return ctrl.Result{}, err
	} else if !sync {
		return patcher.DeleteVirtualObject(ctx, event.Virtual, event.Host, "there is no virtual persistent volume claim with that volume")
	}

	// If admin cleared ClaimRef on virtual PV, propagate to host PV so both become Available.
	// A Released host PV always gets synced to virtual with a non-nil ClaimRef (see translateBackwards
	// and translateUpdateBackwards), so a nil virtual ClaimRef here can only mean it was cleared in the
	// virtual cluster. Do not rely on VirtualOld: the object cache may already hold the cleared version
	// (syncer restart, or a follow-up reconcile against a stale host informer), in which case the host
	// ClaimRef would otherwise get copied back into the virtual PV by translateUpdateBackwards.
	if event.Virtual.Spec.ClaimRef == nil &&
		event.Host.Spec.ClaimRef != nil && event.Host.Status.Phase == corev1.VolumeReleased {
		updated := event.Host.DeepCopy()
		updated.Spec.ClaimRef = nil
		err = ctx.PhysicalClient.Update(ctx.Context, updated)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("clear host ClaimRef: %w", err)
		}
		// carry over the new resourceVersion, otherwise the deferred patch below conflicts
		updated.DeepCopyInto(event.Host)
	}

	// If admin pointed the ClaimRef of a released virtual PV at another existing virtual PVC,
	// pre-bind the host PV to the matching host PVC so the host PV binder can bind them.
	rebindPvc, err := s.rebindHostClaimRef(ctx, event.Virtual, event.Host)
	if err != nil {
		return ctrl.Result{}, err
	} else if rebindPvc != nil {
		vPvc = rebindPvc
	}

	// update the physical persistent volume if the virtual has changed
	if event.Virtual.Annotations[constants.HostClusterPersistentVolumeAnnotation] == "" && event.Virtual.DeletionTimestamp != nil {
		if event.Host.DeletionTimestamp != nil {
			return ctrl.Result{}, nil
		}

		return patcher.DeleteHostObjectWithOptions(ctx, event.Host, event.Virtual, "virtual persistent volume is being deleted", &client.DeleteOptions{
			GracePeriodSeconds: event.Virtual.DeletionGracePeriodSeconds,
			Preconditions:      metav1.NewUIDPreconditions(string(event.Host.UID)),
		})
	}

	// patch objects
	patch, err := patcher.NewSyncerPatcher(ctx, event.Host, event.Virtual, patcher.TranslatePatches(ctx.Config.Sync.ToHost.PersistentVolumes.Patches, false))
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("new syncer patcher: %w", err)
	}
	defer func() {
		if err := patch.Patch(ctx, event.Host, event.Virtual); err != nil {
			retErr = utilerrors.NewAggregate([]error{retErr, err})
		}
	}()

	// bidirectional update
	event.Virtual.Spec.PersistentVolumeSource, event.Host.Spec.PersistentVolumeSource = patcher.CopyBidirectional(
		event.VirtualOld.Spec.PersistentVolumeSource,
		event.Virtual.Spec.PersistentVolumeSource,
		event.HostOld.Spec.PersistentVolumeSource,
		event.Host.Spec.PersistentVolumeSource,
	)
	event.Virtual.Spec.Capacity, event.Host.Spec.Capacity = patcher.CopyBidirectional(
		event.VirtualOld.Spec.Capacity,
		event.Virtual.Spec.Capacity,
		event.HostOld.Spec.Capacity,
		event.Host.Spec.Capacity,
	)
	event.Virtual.Spec.AccessModes, event.Host.Spec.AccessModes = patcher.CopyBidirectional(
		event.VirtualOld.Spec.AccessModes,
		event.Virtual.Spec.AccessModes,
		event.HostOld.Spec.AccessModes,
		event.Host.Spec.AccessModes,
	)
	event.Virtual.Spec.PersistentVolumeReclaimPolicy, event.Host.Spec.PersistentVolumeReclaimPolicy = patcher.CopyBidirectional(
		event.VirtualOld.Spec.PersistentVolumeReclaimPolicy,
		event.Virtual.Spec.PersistentVolumeReclaimPolicy,
		event.HostOld.Spec.PersistentVolumeReclaimPolicy,
		event.Host.Spec.PersistentVolumeReclaimPolicy,
	)
	event.Virtual.Spec.NodeAffinity, event.Host.Spec.NodeAffinity = patcher.CopyBidirectional(
		event.VirtualOld.Spec.NodeAffinity,
		event.Virtual.Spec.NodeAffinity,
		event.HostOld.Spec.NodeAffinity,
		event.Host.Spec.NodeAffinity,
	)
	event.Virtual.Spec.VolumeMode, event.Host.Spec.VolumeMode = patcher.CopyBidirectional(
		event.VirtualOld.Spec.VolumeMode,
		event.Virtual.Spec.VolumeMode,
		event.HostOld.Spec.VolumeMode,
		event.Host.Spec.VolumeMode,
	)
	event.Virtual.Spec.MountOptions, event.Host.Spec.MountOptions = patcher.CopyBidirectional(
		event.VirtualOld.Spec.MountOptions,
		event.Virtual.Spec.MountOptions,
		event.HostOld.Spec.MountOptions,
		event.Host.Spec.MountOptions,
	)

	// update virtual object
	err = s.translateUpdateBackwards(ctx, event.Virtual, event.Host, vPvc)
	if err != nil {
		return ctrl.Result{}, err
	}

	// update virtual status
	event.Virtual.Status = event.Host.Status

	// update host object
	if event.Virtual.Annotations[constants.HostClusterPersistentVolumeAnnotation] == "" {
		// TODO: translate the storage secrets
		event.Host.Spec.StorageClassName = mappings.VirtualToHostName(ctx, event.Virtual.Spec.StorageClassName, "", mappings.StorageClasses())
	}

	// bi-directional sync of annotations and labels
	event.Virtual.Annotations, event.Host.Annotations = translate.AnnotationsBidirectionalUpdate(event, s.excludedAnnotations...)
	event.Virtual.Labels, event.Host.Labels = translate.LabelsBidirectionalUpdate(event)

	return ctrl.Result{}, nil
}

func (s *persistentVolumeSyncer) SyncToVirtual(ctx *synccontext.SyncContext, event *synccontext.SyncToVirtualEvent[*corev1.PersistentVolume]) (ctrl.Result, error) {
	// if host PV is being deleted, delete the virtual PV too
	if event.Host.GetDeletionTimestamp() != nil {
		return patcher.DeleteVirtualObject(ctx, event.VirtualOld, event.Host, "host persistent volume is being deleted")
	}

	sync, vPvc, err := s.shouldSync(ctx, event.Host)
	if err != nil {
		return ctrl.Result{}, err
	} else if translate.Default.IsManaged(ctx, event.Host) {
		ctx.Log.Infof("delete physical persistent volume %s, because it is not needed anymore", event.Host.Name)
		return patcher.DeleteHostObject(ctx, event.Host, event.VirtualOld, "it is not needed anymore")
	} else if sync {
		// create the persistent volume
		vObj := s.translateBackwards(event.Host, vPvc)
		err := pro.ApplyPatchesVirtualObject(ctx, nil, vObj, event.Host, ctx.Config.Sync.ToHost.PersistentVolumes.Patches, false)
		if err != nil {
			return ctrl.Result{}, err
		}

		if vPvc != nil {
			ctx.Log.Infof("create persistent volume %s, because it belongs to virtual pvc %s/%s and does not exist in virtual cluster", vObj.Name, vPvc.Namespace, vPvc.Name)
		}
		return patcher.CreateVirtualObject(ctx, event.Host, vObj, nil, true)
	}

	return ctrl.Result{}, nil
}

// rebindHostClaimRef propagates a ClaimRef that was changed on a virtual PV to another existing
// virtual PVC down to the host PV. Binding only happens on the host (the virtual PV binder is
// disabled), so without this the host PV keeps referencing the old host PVC and the virtual edit
// gets reverted. Only Released or Available host PVs are touched: for Bound PVs the host stays
// the source of truth. The host ClaimRef is written without UID / resourceVersion (pre-binding),
// because the virtual PVC UID does not match the host PVC UID; the host binder fills them in.
// Returns the virtual PVC the host PV was pre-bound to, or nil if nothing was changed.
func (s *persistentVolumeSyncer) rebindHostClaimRef(ctx *synccontext.SyncContext, vPv, pPv *corev1.PersistentVolume) (*corev1.PersistentVolumeClaim, error) {
	vRef := vPv.Spec.ClaimRef
	if vRef == nil || vRef.Name == "" || (vRef.Kind != "" && vRef.Kind != "PersistentVolumeClaim") {
		return nil, nil
	}
	if pPv.Status.Phase != corev1.VolumeReleased && pPv.Status.Phase != corev1.VolumeAvailable {
		return nil, nil
	}

	// the referenced claim must exist in the vCluster, otherwise the claimRef may just be a stale
	// copy of the host claimRef (host names) and must not be pushed down
	vPvc := &corev1.PersistentVolumeClaim{}
	err := s.virtualClient.Get(ctx, types.NamespacedName{Name: vRef.Name, Namespace: vRef.Namespace}, vPvc)
	if err != nil {
		if kerrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get virtual pvc %s/%s: %w", vRef.Namespace, vRef.Name, err)
	}

	hostPvc := mappings.VirtualToHost(ctx, vPvc.Name, vPvc.Namespace, mappings.PersistentVolumeClaims())
	if hostPvc.Name == "" {
		return nil, nil
	}

	// already pointing at the right host claim
	if pPv.Spec.ClaimRef != nil && pPv.Spec.ClaimRef.Name == hostPvc.Name && pPv.Spec.ClaimRef.Namespace == hostPvc.Namespace {
		return vPvc, nil
	}

	updated := pPv.DeepCopy()
	updated.Spec.ClaimRef = &corev1.ObjectReference{
		Kind:       "PersistentVolumeClaim",
		APIVersion: "v1",
		Name:       hostPvc.Name,
		Namespace:  hostPvc.Namespace,
	}
	ctx.Log.Infof("pre-bind host persistent volume %s to host pvc %s/%s, because claimRef of virtual persistent volume was changed to %s/%s", pPv.Name, hostPvc.Namespace, hostPvc.Name, vPvc.Namespace, vPvc.Name)
	err = ctx.PhysicalClient.Update(ctx.Context, updated)
	if err != nil {
		return nil, fmt.Errorf("pre-bind host ClaimRef: %w", err)
	}

	// carry over the new resourceVersion, otherwise the deferred patch conflicts
	updated.DeepCopyInto(pPv)
	return vPvc, nil
}

func (s *persistentVolumeSyncer) shouldSync(ctx *synccontext.SyncContext, pObj *corev1.PersistentVolume) (bool, *corev1.PersistentVolumeClaim, error) {
	// is there an assigned PVC?
	if pObj.Spec.ClaimRef == nil {
		if translate.Default.IsManaged(ctx, pObj) {
			return true, nil, nil
		}

		// If a virtual PV still exists, keep syncing (e.g. to update status to Available)
		exists, err := s.virtualPVExists(ctx, pObj)
		return exists, nil, err
	}

	vName := mappings.HostToVirtual(ctx, pObj.Spec.ClaimRef.Name, pObj.Spec.ClaimRef.Namespace, nil, mappings.PersistentVolumeClaims())
	if vName.Name == "" {
		return s.shouldSyncWithoutVirtualPVC(ctx, pObj)
	}

	vPvc := &corev1.PersistentVolumeClaim{}
	err := s.virtualClient.Get(ctx, vName, vPvc)
	if err != nil {
		if !kerrors.IsNotFound(err) {
			return false, nil, err
		}

		return s.shouldSyncWithoutVirtualPVC(ctx, pObj)
	}

	return true, vPvc, nil
}

// shouldSyncWithoutVirtualPVC decides for a host PV claimed by a host PVC of a virtual PVC that is gone.
//
// A dynamically provisioned PV with reclaim policy Delete is deleted on the host once its PVC is gone. Until then the
// host PV is kept in sync, as long as its virtual PV exists, while
//   - the virtual PV is being deleted (e.g. together with its PVC), or
//   - the host PV is released (Released, Failed) or being deleted.
//
// Otherwise the deletion of the host PV would never reach the virtual PV, which would be left behind: stuck
// Terminating with the kubernetes.io/pv-protection finalizer, or Released. The PersistentVolume binder of the virtual
// cluster is disabled, so nothing cleans it up there. Any other virtual PV is deleted by Sync, as before.
func (s *persistentVolumeSyncer) shouldSyncWithoutVirtualPVC(ctx *synccontext.SyncContext, pObj *corev1.PersistentVolume) (bool, *corev1.PersistentVolumeClaim, error) {
	if translate.Default.IsManaged(ctx, pObj) {
		return true, nil, nil
	}
	if !translate.Default.IsTargetedNamespace(ctx, pObj.Spec.ClaimRef.Namespace) {
		return false, nil, nil
	}
	if pObj.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		return true, nil, nil
	}

	vPV, err := s.getVirtualPV(ctx, pObj)
	if err != nil || vPV == nil {
		return false, nil, err
	}
	hostReleased := pObj.DeletionTimestamp != nil || pObj.Status.Phase == corev1.VolumeReleased || pObj.Status.Phase == corev1.VolumeFailed
	return vPV.DeletionTimestamp != nil || hostReleased, nil, nil
}

func (s *persistentVolumeSyncer) virtualPVExists(ctx *synccontext.SyncContext, pObj *corev1.PersistentVolume) (bool, error) {
	vPV, err := s.getVirtualPV(ctx, pObj)
	return vPV != nil, err
}

func (s *persistentVolumeSyncer) getVirtualPV(ctx *synccontext.SyncContext, pObj *corev1.PersistentVolume) (*corev1.PersistentVolume, error) {
	vPV := &corev1.PersistentVolume{}
	err := s.virtualClient.Get(ctx, types.NamespacedName{Name: pObj.Name}, vPV)
	if err == nil {
		return vPV, nil
	} else if !kerrors.IsNotFound(err) {
		return nil, err
	}

	return nil, nil
}

func (s *persistentVolumeSyncer) IsManaged(ctx *synccontext.SyncContext, pObj client.Object) (bool, error) {
	pPv, ok := pObj.(*corev1.PersistentVolume)
	if !ok {
		return false, nil
	}

	sync, _, err := s.shouldSync(ctx, pPv)
	if err != nil {
		return false, nil
	}

	return sync, nil
}
