package sharding

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// Predicate is the event filter of the sources of a controller that
// reconciles what this replica owns: an event passes when the replica owns
// the shard key keyOf gives the object the event carries, which is the key
// of the request the source maps the object to wherever that differs from
// Key. An update is judged by the object as it is now. Nothing passes before
// the ring was computed the first time: it would hold this replica alone,
// and every object would look like this replica's.
func (s *Sharding) Predicate(keyOf func(client.Object) string) predicate.Predicate {
	owns := func(object client.Object) bool { return s.Owns(keyOf(object)) }
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return owns(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return owns(e.ObjectNew) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return owns(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return owns(e.Object) },
	}
}
