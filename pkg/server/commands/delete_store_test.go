package commands

import (
	"context"
	"errors"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/internal/mocks"
)

func TestDeleteStore(t *testing.T) {
	// The mock fails the test on any call other than DeleteStore. GetStore in particular may be
	// served by a replica that has not received the store yet.
	t.Run("delete_succeeds_without_reading_the_store", func(t *testing.T) {
		storeID := ulid.Make().String()
		mockController := gomock.NewController(t)
		defer mockController.Finish()
		mockDatastore := mocks.NewMockOpenFGADatastore(mockController)
		mockDatastore.EXPECT().DeleteStore(gomock.Any(), storeID).Times(1).Return(nil)

		resp, err := NewDeleteStoreCommand(mockDatastore).Execute(context.Background(), &openfgav1.DeleteStoreRequest{
			StoreId: storeID,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
	})

	t.Run("delete_fails_if_datastore_returns_error_when_deleting", func(t *testing.T) {
		storeID := ulid.Make().String()
		mockController := gomock.NewController(t)
		defer mockController.Finish()
		mockDatastore := mocks.NewMockOpenFGADatastore(mockController)
		mockDatastore.EXPECT().DeleteStore(gomock.Any(), storeID).Times(1).Return(errors.New("internal"))

		resp, err := NewDeleteStoreCommand(mockDatastore).Execute(context.Background(), &openfgav1.DeleteStoreRequest{
			StoreId: storeID,
		})
		require.Error(t, err)
		require.Nil(t, resp)
	})
}
