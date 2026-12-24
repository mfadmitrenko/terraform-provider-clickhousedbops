package dbops

import (
	"sync"

	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/clickhouseclient"
)

type impl struct {
	clickhouseClient clickhouseclient.ClickhouseClient

	// userRolesLocks holds one *sync.Mutex per user name, see lockUserRoles.
	userRolesLocks sync.Map

	// Cached result of IsReplicatedStorage, which is asked once per planned resource.
	replicatedStorageMu sync.Mutex
	replicatedStorage   *bool
}

func NewClient(clickhouseClient clickhouseclient.ClickhouseClient) (Client, error) {
	return &impl{
		clickhouseClient: clickhouseClient,
	}, nil
}
