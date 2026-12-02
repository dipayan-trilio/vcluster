package persistentvolumes

import (
	"github.com/loft-sh/vcluster/pkg/constants"
	"github.com/loft-sh/vcluster/pkg/mappings"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
)

func (s *persistentVolumeSyncer) translate(ctx *synccontext.SyncContext, vPv *corev1.PersistentVolume) (*corev1.PersistentVolume, error) {
	// translate the persistent volume
	pPV := translate.HostMetadata(vPv, s.VirtualToHost(ctx, types.NamespacedName{Name: vPv.GetName()}, vPv), s.excludedAnnotations...)
	pPV.Spec.ClaimRef = nil

	// TODO: translate the storage secrets
	if pPV.Spec.StorageClassName != "" {
		pPV.Spec.StorageClassName = translate.Default.HostNameCluster(vPv.Spec.StorageClassName)
	}
	return pPV, nil
}

func (s *persistentVolumeSyncer) translateBackwards(pPv *corev1.PersistentVolume, vPvc *corev1.PersistentVolumeClaim) *corev1.PersistentVolume {
	// build virtual persistent volume
	vObj := translate.CopyObjectWithName(pPv, types.NamespacedName{Name: pPv.Name}, false, s.excludedAnnotations...)
	if vPvc != nil {
		if vObj.Spec.ClaimRef == nil {
			vObj.Spec.ClaimRef = &corev1.ObjectReference{}
		}

		vObj.Spec.ClaimRef.ResourceVersion = vPvc.ResourceVersion
		vObj.Spec.ClaimRef.UID = vPvc.UID
		vObj.Spec.ClaimRef.Name = vPvc.Name
		vObj.Spec.ClaimRef.Namespace = vPvc.Namespace
		if vPvc.Spec.StorageClassName != nil {
			vObj.Spec.StorageClassName = *vPvc.Spec.StorageClassName
		}
	}
	if vObj.Annotations == nil {
		vObj.Annotations = map[string]string{}
	}
	vObj.Annotations[constants.HostClusterPersistentVolumeAnnotation] = pPv.Name
	return vObj
}

func (s *persistentVolumeSyncer) translateUpdateBackwards(ctx *synccontext.SyncContext, vPv *corev1.PersistentVolume, pPv *corev1.PersistentVolume, vPvc *corev1.PersistentVolumeClaim) error {
	// build virtual persistent volume
	translatedSpec := *pPv.Spec.DeepCopy()
	isStorageClassCreatedOnVirtual, isClaimRefCreatedOnVirtual, isClaimRefClearedOnVirtual := false, false, false
	if vPvc != nil && vPv.Spec.ClaimRef != nil {
		if translatedSpec.ClaimRef == nil {
			translatedSpec.ClaimRef = &corev1.ObjectReference{}
		}

		translatedSpec.ClaimRef.ResourceVersion = vPvc.ResourceVersion
		translatedSpec.ClaimRef.UID = vPvc.UID
		translatedSpec.ClaimRef.Name = vPvc.Name
		translatedSpec.ClaimRef.Namespace = vPvc.Namespace
		if vPvc.Spec.StorageClassName != nil {
			translatedSpec.StorageClassName = *vPvc.Spec.StorageClassName
		}
		// when the PVC gets deleted
	} else {
		// check if SC was created on virtual
		isStorageClassCreatedOnVirtual = vPv.Spec.StorageClassName != mappings.VirtualToHostName(ctx, vPv.Spec.StorageClassName, "", mappings.StorageClasses())

		// check if claim was created on virtual
		if vPv.Spec.ClaimRef != nil && translatedSpec.ClaimRef != nil {
			var claimRef types.NamespacedName
			if vPv.Spec.ClaimRef.Kind == "PersistentVolume" {
				claimRef = mappings.VirtualToHost(ctx, vPv.Spec.ClaimRef.Name, vPv.Spec.ClaimRef.Namespace, mappings.PersistentVolumes())
			} else {
				claimRef = mappings.VirtualToHost(ctx, vPv.Spec.ClaimRef.Name, vPv.Spec.ClaimRef.Namespace, mappings.PersistentVolumeClaims())
			}

			isClaimRefCreatedOnVirtual = claimRef.Name == translatedSpec.ClaimRef.Name && claimRef.Namespace == translatedSpec.ClaimRef.Namespace
		}

		// The virtual PVC is gone and the claimRef was cleared on the virtual PV, while the host PV still
		// references a host PVC of this vCluster (e.g. it is still terminating, or the host ClaimRef has not
		// been cleared yet). Never copy that host claimRef back: it carries host names that mean nothing
		// inside the vCluster and would undo the admin's release of the PV.
		isClaimRefClearedOnVirtual = vPvc == nil && vPv.Spec.ClaimRef == nil && translatedSpec.ClaimRef != nil &&
			translate.Default.IsTargetedNamespace(ctx, translatedSpec.ClaimRef.Namespace)
	}

	// check storage class. Do not copy the name, if it was created on virtual.
	if !translate.Default.IsManaged(ctx, pPv) {
		if !equality.Semantic.DeepEqual(vPv.Spec.StorageClassName, translatedSpec.StorageClassName) && !isStorageClassCreatedOnVirtual {
			vPv.Spec.StorageClassName = translatedSpec.StorageClassName
		}
	}

	// check claim ref. Do not copy, if it was created, cleared or pre-bound on virtual.
	if !equality.Semantic.DeepEqual(vPv.Spec.ClaimRef, translatedSpec.ClaimRef) && !isClaimRefCreatedOnVirtual && !isClaimRefClearedOnVirtual &&
		!isClaimRefPreBoundOnVirtual(ctx, vPv, pPv) {
		if pPv.Status.Phase != corev1.VolumeAvailable {
			vPv.Spec.ClaimRef = translatedSpec.ClaimRef
		}
	}

	return nil
}

// isClaimRefPreBoundOnVirtual reports whether the claimRef of the virtual PV was pointed at another PVC inside the
// vCluster (e.g. handing the volume over from one PVC to another), and the host PV hasn't followed yet. Copying the
// host claimRef back would undo that before the host can take it over: the host PV is moved to the new claim by
// rebindHostClaimRef once it is Released.
//
// A claimRef synced from the host always names the virtual PVC of the host claimRef, so one naming another PVC was
// written in the vCluster, if it is either
//   - without UID: a pre-bind, the PV is reserved for that claim, which may not exist yet, or
//   - with the UID of the existing virtual PVC it names.
//
// A claimRef with a UID that doesn't match is stale (the PVC was deleted or recreated) and the host wins.
func isClaimRefPreBoundOnVirtual(ctx *synccontext.SyncContext, vPv, pPv *corev1.PersistentVolume) bool {
	vRef := vPv.Spec.ClaimRef
	if vRef == nil || vRef.Name == "" || (vRef.Kind != "" && vRef.Kind != "PersistentVolumeClaim") {
		return false
	}

	if pRef := pPv.Spec.ClaimRef; pRef != nil {
		// a verbatim copy of the host claimRef (host names), not a claim of the vCluster
		if vRef.Name == pRef.Name && vRef.Namespace == pRef.Namespace {
			return false
		}
		hostPvc := mappings.VirtualToHost(ctx, vRef.Name, vRef.Namespace, mappings.PersistentVolumeClaims())
		if hostPvc.Name == pRef.Name && hostPvc.Namespace == pRef.Namespace {
			return false
		}
	}

	if vRef.UID == "" {
		return true
	}
	vPvc := &corev1.PersistentVolumeClaim{}
	if err := ctx.VirtualClient.Get(ctx, types.NamespacedName{Name: vRef.Name, Namespace: vRef.Namespace}, vPvc); err != nil {
		// keep the virtual claimRef if it can't be checked, overwriting it can't be undone
		return !kerrors.IsNotFound(err)
	}
	return vPvc.UID == vRef.UID
}
