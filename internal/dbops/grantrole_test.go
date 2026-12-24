package dbops

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/clickhouseclient"
)

// fakeClickhouse emulates how ClickHouse stores the default roles of a single user.
type fakeClickhouse struct {
	mu       sync.Mutex
	noUser   bool
	all      bool
	defaults []string
	alters   []string
}

const testUser = "user1"

var (
	alterRe     = regexp.MustCompile("DEFAULT ROLE (.*?)( ON CLUSTER .*)?;$")
	grantedRole = regexp.MustCompile("`granted_role_name` = '([^']+)'")
)

func (f *fakeClickhouse) Exec(_ context.Context, qry string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if !strings.HasPrefix(qry, "ALTER USER") {
		return nil
	}

	f.alters = append(f.alters, qry)
	f.all = false
	f.defaults = nil
	if clause := alterRe.FindStringSubmatch(qry)[1]; clause != "NONE" {
		for _, r := range strings.Split(clause, ", ") {
			f.defaults = append(f.defaults, strings.Trim(r, "`"))
		}
	}
	return nil
}

func (f *fakeClickhouse) Select(_ context.Context, qry string, callback func(clickhouseclient.Row) error) error {
	row := clickhouseclient.Row{}

	if strings.Contains(qry, "role_grants") {
		user := testUser
		row.Set("granted_role_name", grantedRole.FindStringSubmatch(qry)[1])
		row.Set("user_name", &user)
		row.Set("role_name", (*string)(nil))
		row.Set("with_admin_option", uint8(0))
		return callback(row)
	}

	f.mu.Lock()
	if f.noUser {
		f.mu.Unlock()
		return nil
	}
	var all uint8
	if f.all {
		all = 1
	}
	list, err := json.Marshal(append([]string{}, f.defaults...))
	f.mu.Unlock()
	if err != nil {
		return err
	}

	// Widen the window between reading and writing the default roles.
	time.Sleep(5 * time.Millisecond)

	row.Set("default_roles_all", all)
	row.Set("default_roles_list", string(list))
	// Two shards returning the same data.
	if err := callback(row); err != nil {
		return err
	}
	return callback(row)
}

func Test_DefaultRoles(t *testing.T) {
	user := testUser
	grant := func(c Client) error {
		_, err := c.GrantRole(context.Background(), GrantRole{RoleName: "new", GranteeUserName: &user}, nil)
		return err
	}
	revoke := func(c Client) error {
		return c.RevokeGrantRole(context.Background(), "new", &user, nil, nil)
	}

	tests := []struct {
		name         string
		ch           *fakeClickhouse
		run          func(c Client) error
		wantAll      bool
		wantDefaults []string
		wantAlters   int
		wantErr      bool
	}{
		{
			name:    "grant keeps DEFAULT ROLE ALL",
			ch:      &fakeClickhouse{all: true},
			run:     grant,
			wantAll: true,
		},
		{
			name:         "grant appends to explicit list",
			ch:           &fakeClickhouse{defaults: []string{"a", "b"}},
			run:          grant,
			wantDefaults: []string{"a", "b", "new"},
			wantAlters:   1,
		},
		{
			name:         "grant keeps role names with special characters",
			ch:           &fakeClickhouse{defaults: []string{"a,b", "it's"}},
			run:          grant,
			wantDefaults: []string{"a,b", "it's", "new"},
			wantAlters:   1,
		},
		{
			name:         "grant activates role when there are no default roles",
			ch:           &fakeClickhouse{},
			run:          grant,
			wantDefaults: []string{"new"},
			wantAlters:   1,
		},
		{
			name:         "grant does nothing when role is already default",
			ch:           &fakeClickhouse{defaults: []string{"a", "new"}},
			run:          grant,
			wantDefaults: []string{"a", "new"},
		},
		{
			name:    "grant fails without touching default roles when they can't be read",
			ch:      &fakeClickhouse{noUser: true},
			run:     grant,
			wantErr: true,
		},
		{
			name:    "revoke keeps DEFAULT ROLE ALL",
			ch:      &fakeClickhouse{all: true},
			run:     revoke,
			wantAll: true,
		},
		{
			name:         "revoke removes role from explicit list",
			ch:           &fakeClickhouse{defaults: []string{"a", "new", "b"}},
			run:          revoke,
			wantDefaults: []string{"a", "b"},
			wantAlters:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewClient(tt.ch)
			if err != nil {
				t.Fatal(err)
			}
			if err := tt.run(c); (err != nil) != tt.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.ch.all != tt.wantAll {
				t.Errorf("all = %v, want %v", tt.ch.all, tt.wantAll)
			}
			if !slices.Equal(tt.ch.defaults, tt.wantDefaults) {
				t.Errorf("defaults = %v, want %v", tt.ch.defaults, tt.wantDefaults)
			}
			if len(tt.ch.alters) != tt.wantAlters {
				t.Errorf("got ALTER queries %v, want %d", tt.ch.alters, tt.wantAlters)
			}
		})
	}
}

func Test_DefaultRoles_concurrentGrants(t *testing.T) {
	const n = 10
	user := testUser
	ch := &fakeClickhouse{defaults: []string{"existing"}}
	c, err := NewClient(ch)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.GrantRole(context.Background(), GrantRole{RoleName: fmt.Sprintf("role%d", i), GranteeUserName: &user}, nil); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	if len(ch.defaults) != n+1 {
		t.Errorf("expected %d default roles, got %v", n+1, ch.defaults)
	}
}
