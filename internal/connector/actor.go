package connector

import "context"

// Actor is who sent a push: the token's subject and the device. Connectors
// hand it to the database for the push's transaction so triggers can
// record who changed what. It labels writes; it never decides access.
type Actor struct {
	// Subject is the token's sub claim.
	Subject string
	// Device is the device id, from the signed device claim or the
	// Since-Device header, cleaned. Empty when neither was sent.
	Device string
	// DeviceSource says where Device came from: "token", "header" or "".
	DeviceSource string
}

type actorKey struct{}

// WithActor returns a context carrying the actor of a push.
func WithActor(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, actorKey{}, a)
}

// ActorFrom returns the actor a context carries.
func ActorFrom(ctx context.Context) (Actor, bool) {
	a, ok := ctx.Value(actorKey{}).(Actor)
	return a, ok
}
