package mongodb

import (
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ReadClientOptions completes the options of the client pulls read on.
func ReadClientOptions(opts *options.ClientOptions) *options.ClientOptions { return opts }
