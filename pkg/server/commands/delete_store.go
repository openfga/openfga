package commands

import (
	"context"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/logger"
	serverErrors "github.com/openfga/openfga/pkg/server/errors"
	"github.com/openfga/openfga/pkg/storage"
)

type DeleteStoreCommand struct {
	storesBackend storage.StoresBackend
	logger        logger.Logger
}

type DeleteStoreCmdOption func(*DeleteStoreCommand)

func WithDeleteStoreCmdLogger(l logger.Logger) DeleteStoreCmdOption {
	return func(c *DeleteStoreCommand) {
		c.logger = l
	}
}

func NewDeleteStoreCommand(
	storesBackend storage.StoresBackend,
	opts ...DeleteStoreCmdOption,
) *DeleteStoreCommand {
	cmd := &DeleteStoreCommand{
		storesBackend: storesBackend,
		logger:        logger.NewNoopLogger(),
	}
	for _, opt := range opts {
		opt(cmd)
	}
	return cmd
}

func (s *DeleteStoreCommand) Execute(ctx context.Context, req *openfgav1.DeleteStoreRequest) (*openfgav1.DeleteStoreResponse, error) {
	// Don't look the store up first: GetStore may be served by a replica that doesn't have it yet.
	if err := s.storesBackend.DeleteStore(ctx, req.GetStoreId()); err != nil {
		return nil, serverErrors.HandleError("Error deleting store", err)
	}
	return &openfgav1.DeleteStoreResponse{}, nil
}
