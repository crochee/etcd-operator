package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// foreignError is how converging an object in the way of an EtcdCluster or
// of an EtcdMember reports one that is not its owner's: it is named like one
// the operator creates for the owner, but it either carries no label of the
// owner or names another controller as its owner, so the operator neither
// adopts nor overwrites it.
type foreignError struct {
	kind   string
	object string
	// owner is the controller owner reference of an object that carries the
	// label but is another controller's; nil when it carries no label.
	owner *metav1.OwnerReference
}

func (e *foreignError) Error() string {
	if e.owner != nil {
		return fmt.Sprintf("%s %s already exists and is owned by %s %s, not by this EtcdCluster; delete it or rename the EtcdCluster",
			e.kind, e.object, e.owner.Kind, e.owner.Name)
	}
	return fmt.Sprintf("%s %s already exists and was not created for this EtcdCluster; delete it or rename the EtcdCluster", e.kind, e.object)
}

// permanentError is a failure that no retry of the reconcile can fix: the API
// server refused a write for good, because the object is invalid or
// the operator is not allowed to write it, or the manifests cannot be built
// from the spec. Such a failure is a condition, not an error to retry.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// permanent wraps err in a permanentError when the API server refused it for
// good, and returns it as it is otherwise.
func permanent(err error) error {
	if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
		return &permanentError{err: err}
	}
	return err
}

// adoptObject is the gate every adoption goes through. A stored object is
// the owner's only when it carries the label, whose value is the owner's
// name, and names no controller but the owner as its owner: the label alone
// is no proof, since another controller's object may carry it, and taking
// such an object would take it away from its controller. What is not the
// owner's fails the adoption with a foreignError of the kind, and the operator
// leaves the object alone. What is the owner's is handed to adopt, which
// copies onto it the fields that must match desired.
func adoptObject[T client.Object](owner client.Object, label, kind string,
	adopt func(stored, desired T) error) func(stored, desired T) error {
	return func(stored, desired T) error {
		object := client.ObjectKeyFromObject(desired).String()
		if stored.GetLabels()[label] != owner.GetName() {
			return &foreignError{kind: kind, object: object}
		}
		if controller := metav1.GetControllerOf(stored); controller != nil && controller.UID != owner.GetUID() {
			return &foreignError{kind: kind, object: object, owner: controller}
		}
		return adopt(stored, desired)
	}
}

// selfCopier is an object type whose values can copy themselves, which
// converging an object of it needs to compare and to patch it.
type selfCopier[T any] interface{ DeepCopy() T }

// converge returns the object stored under the name of desired, made into
// what desired describes. Nothing stored means desired is created. Something
// stored is handed to adopt together with desired, and adopt copies onto it
// the fields that must match desired; an error from adopt ends the
// convergence with that object untouched. The labels and the controller owner
// reference of desired are put on it too. A stored object that comes out of
// all that unchanged is left alone.
//
// direct reads outside the cache of the manager: when the cached read does
// not see the object but creating it collides with one that exists, the
// collision is read through direct so that adoption and conflict checks run
// on the stored object rather than on a cache miss. direct nil means c.
func converge[T interface {
	client.Object
	selfCopier[T]
}](ctx context.Context, c client.Client, direct client.Reader, stored, desired T,
	adopt func(stored, desired T) error) (T, error) {
	key := client.ObjectKeyFromObject(desired)
	switch err := c.Get(ctx, key, stored); {
	case err == nil:
		return convergeStored(ctx, c, stored, desired, adopt)
	case apierrors.IsNotFound(err):
		return createDesired(ctx, c, direct, key, stored, desired, adopt)
	default:
		return stored, err
	}
}

// createDesired creates desired. A collision with an object the cache does
// not see is read through direct and converged like a stored object, so the
// ownership checks of adopt run on what is really stored.
func createDesired[T interface {
	client.Object
	selfCopier[T]
}](ctx context.Context, c client.Client, direct client.Reader, key client.ObjectKey,
	stored, desired T, adopt func(stored, desired T) error) (T, error) {
	switch err := c.Create(ctx, desired); {
	case err == nil:
		return desired, nil
	case apierrors.IsNotFound(err):
		// Nothing serves the kind: cert-manager is not installed.
		return desired, &permanentError{err: err}
	case apierrors.IsAlreadyExists(err):
		if direct == nil {
			direct = c
		}
		if err := direct.Get(ctx, key, stored); err != nil {
			return stored, err
		}
		return convergeStored(ctx, c, stored, desired, adopt)
	default:
		return desired, permanent(err)
	}
}

// convergeStored applies desired to the stored object through adopt and
// patches only when the result differs.
func convergeStored[T interface {
	client.Object
	selfCopier[T]
}](ctx context.Context, c client.Client, stored, desired T,
	adopt func(stored, desired T) error) (T, error) {
	base := stored.DeepCopy()
	if err := adopt(stored, desired); err != nil {
		return stored, err
	}
	stored.SetLabels(labels.Merge(stored.GetLabels(), desired.GetLabels()))
	if !sameController(stored, desired) {
		stored.SetOwnerReferences(desired.GetOwnerReferences())
	}
	if apiequality.Semantic.DeepEqual(base, stored) {
		return stored, nil
	}
	return stored, permanent(c.Patch(ctx, stored, client.MergeFrom(base)))
}

// ensureFinalizer adds finalizer to obj when it is not there yet, and reports
// whether it wrote. The patch carries the resourceVersion of obj, which is
// the object as the API server last returned it: a finalizer list is
// replaced whole, so a patch on an object that has changed since would drop
// the finalizers of others, and the API server refuses it with a conflict
// instead.
func ensureFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) (bool, error) {
	if slices.Contains(obj.GetFinalizers(), finalizer) {
		return false, nil
	}
	base := obj.DeepCopyObject().(client.Object)
	obj.SetFinalizers(append(slices.Clone(obj.GetFinalizers()), finalizer))
	return true, c.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// releaseFinalizer takes finalizer off obj when it is there, and reports
// whether it wrote. What the finalizer held is the garbage collector's once
// the reference is gone. The patch carries the resourceVersion of obj, as
// the one of ensureFinalizer does.
func releaseFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) (bool, error) {
	if !slices.Contains(obj.GetFinalizers(), finalizer) {
		return false, nil
	}
	base := obj.DeepCopyObject().(client.Object)
	obj.SetFinalizers(slices.DeleteFunc(slices.Clone(obj.GetFinalizers()), func(f string) bool { return f == finalizer }))
	return true, c.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// deleteForeground deletes obj with foreground propagation: its dependents
// go before it does. An object that is gone already is deleted.
func deleteForeground(ctx context.Context, c client.Client, obj client.Object) error {
	err := c.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationForeground))
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting %T %s with foreground propagation: %w", obj, obj.GetName(), err)
	}
	return nil
}

// sameController reports whether the controller owner of obj is the
// controller owner of desired.
func sameController(obj, desired client.Object) bool {
	owner, wanted := metav1.GetControllerOf(obj), metav1.GetControllerOf(desired)
	return owner != nil && wanted != nil && owner.UID == wanted.UID
}

// overlaySpec is the adoption of an object whose spec the API server
// completes with defaults of its own, a Service with its ClusterIP and a
// claim with its volume mode: the spec of desired is laid over the one
// stored, and what the API server filled in stays. Replacing the spec instead
// would differ from stored by exactly those defaults on every pass, and patch
// them away and back without end.
func overlaySpec[T any, S any](spec func(T) *S) func(stored, desired T) error {
	return func(stored, desired T) error {
		encoded, err := json.Marshal(spec(desired))
		if err != nil {
			return &permanentError{err: err}
		}
		// Decoding into the stored spec keeps every field the encoded one
		// leaves out: a map gains keys, a slice is replaced whole.
		if err := json.Unmarshal(encoded, spec(stored)); err != nil {
			return &permanentError{err: err}
		}
		return nil
	}
}

// replaceField is the adoption of an object the operator owns the whole of a
// field of, a spec or the data of a ConfigMap: the field of desired replaces
// the one stored, and nothing else moves.
func replaceField[T any, F any](field func(T) *F) func(stored, desired T) error {
	return func(stored, desired T) error {
		*field(stored) = *field(desired)
		return nil
	}
}

// configMapData, issuerSpec, certificateSpec, serviceSpec and claimSpec hand
// an adoption a field of the object: the rest of the object is
// the operator's meta, or cert-manager's status.
func configMapData(configMap *corev1.ConfigMap) *map[string]string      { return &configMap.Data }
func issuerSpec(issuer *certmanagerv1.Issuer) *certmanagerv1.IssuerSpec { return &issuer.Spec }
func certificateSpec(certificate *certmanagerv1.Certificate) *certmanagerv1.CertificateSpec {
	return &certificate.Spec
}
func serviceSpec(service *corev1.Service) *corev1.ServiceSpec { return &service.Spec }
func claimSpec(claim *corev1.PersistentVolumeClaim) *corev1.PersistentVolumeClaimSpec {
	return &claim.Spec
}
