package dbops

import (
	"sync"

	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/clickhouseclient"
)

type impl struct {
	clickhouseClient clickhouseclient.ClickhouseClient

	// userRolesLocks holds one *sync.Mutex per user name, see lockUserRoles.
	userRolesLocks sync.Map
}

func NewClient(clickhouseClient clickhouseclient.ClickhouseClient) (Client, error) {
	return &impl{
		clickhouseClient: clickhouseClient,
	}, nil
}
